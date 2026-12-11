//! Search the installed regions of a dataset as one ranked answer.
use std::path::Path;
use std::sync::Arc;

use query_server::{Continent, Index, MultiIndex};

use crate::constants::{DATASET_FULL_SEARCH_DIR, DATASET_SEARCH_DIR, META_FILE};
use crate::dataset::{self, BuildOnDevice, CorePlaceSearch, Engine, FullPlaceSearch, Origin, PlaceSearch, Stamps};
use crate::index::entities::BBox;
use crate::profile::{Profile, RequestError, SearchRequest, Viewbox};
use crate::query::exec::Answer;
use crate::query::{results_json, Found, QueryStats, SameName};

pub struct MultiSearch<T = PlaceSearch> {
    regions: Vec<(Option<&'static Continent>, T)>,
}

impl MultiSearch {
    /// Open the current snapshot of the loaded regions. A flat layout uses the index directory
    /// itself; regional layouts have a separate index per region, under the override when set.
    pub fn open(index: &MultiIndex, index_dir: Option<&Path>, options: &BuildOnDevice) -> Result<(Self, Origin), String> {
        Self::open_with(index, index_dir, |geo, stamps, dataset, output| PlaceSearch::open(geo, stamps, dataset, output, options))
    }

    pub fn open_with(
        index: &MultiIndex,
        index_dir: Option<&Path>,
        open: impl Fn(Arc<Index>, &Stamps, &Path, &Path) -> Result<(PlaceSearch, Origin), String>,
    ) -> Result<(Self, Origin), String> {
        Self::open_regions(index, index_dir, DATASET_SEARCH_DIR, open)
    }

    pub fn require_supported(&self, req: &SearchRequest) -> Result<(), RequestError> {
        dataset::require_supported(req)?;
        req.require_limit()
    }

    pub fn search(&self, req: &SearchRequest) -> Result<(Vec<Found<'_>>, QueryStats), RequestError> {
        self.require_supported(req)?;
        let regions: Vec<_> = self
            .regions
            .iter()
            .enumerate()
            .filter_map(|(region, (boundary, search))| matches_region(*boundary, req.viewbox).then_some((region, search)))
            .collect();
        match regions.as_slice() {
            [] => return Ok((Vec::new(), QueryStats::default())),
            [(_, search)] => return search.search(req),
            _ => {}
        }

        let mut candidates = Vec::new();
        let mut stats = QueryStats::default();
        for (region, search) in regions {
            // A hit suppressed by a neighbour in one region can survive the merged dedupe
            // when that neighbour is itself suppressed by a better hit from another region.
            let (hits, work) = search.candidates(req);
            stats += work;
            candidates.extend(hits.into_iter().map(|hit| (region, hit)));
        }
        candidates.sort_by(|(_, a), (_, b)| b.hit.score.total_cmp(&a.hit.score));
        let mut kept = SameName::default();
        let results = candidates
            .into_iter()
            .filter(|(_, hit)| kept.keep(&hit.name, hit.point))
            .take(req.limit)
            .map(|(region, hit)| self.regions[region].1.describe_candidate(hit, &mut stats))
            .collect();
        Ok((results, stats))
    }
}

impl<T> MultiSearch<T> {
    /// Each region's search over its index: in `index_dir` (a region's under its name there in a
    /// regional layout), else in the dir `default` names inside the region's dataset dir.
    fn open_regions(
        index: &MultiIndex,
        index_dir: Option<&Path>,
        default: &str,
        open: impl Fn(Arc<Index>, &Stamps, &Path, &Path) -> Result<(T, Origin), String>,
    ) -> Result<(Self, Origin), String> {
        let root = Path::new(&index.root_dir);
        let mut regions = Vec::new();
        let mut origin = Origin::Current;
        for slot in &index.continents {
            let Some(geo) = slot.index.load_full() else { continue };
            let dataset = match slot.continent {
                Some(_) => root.join(slot.name),
                None => root.to_path_buf(),
            };
            let output = match (index_dir, slot.continent) {
                (Some(dir), Some(_)) => dir.join(slot.name),
                (Some(dir), None) => dir.to_path_buf(),
                (None, _) => dataset.join(default),
            };
            let (search, opened) = geo
                .search_stamps
                .as_ref()
                .map_err(Clone::clone)
                .and_then(|stamps| open(geo.clone(), stamps, &dataset, &output))
                .map_err(|e| if slot.continent.is_some() { format!("{}: {e}", slot.name) } else { e })?;
            if opened == Origin::Built {
                origin = Origin::Built;
            }
            regions.push((slot.continent, search));
        }
        if regions.is_empty() {
            return Err("Dataset not loaded".to_string());
        }
        Ok((Self { regions }, origin))
    }
}

impl MultiSearch<FullPlaceSearch> {
    /// The full profile's search over the index in `index_dir`, else in each region's
    /// DATASET_FULL_SEARCH_DIR, where the everything selection downloads it. It is never built here.
    pub fn open_full(index: &MultiIndex, index_dir: Option<&Path>) -> Result<Self, String> {
        let open = |geo, stamps: &Stamps, dataset: &Path, output: &Path| {
            if !output.join(META_FILE).try_exists().map_err(|e| format!("{}: {e}", output.display()))? {
                return Err(format!("{} holds no full place search index; the everything selection downloads one", output.display()));
            }
            FullPlaceSearch::open(geo, stamps, dataset, output)
        };
        Self::open_regions(index, index_dir, DATASET_FULL_SEARCH_DIR, open).map(|(search, _)| search)
    }
}

/// A dataset's place search in the profile it was opened in: Immich's, or the full one over the
/// index the everything selection downloads beside the host files it reads.
pub enum ProfileSearch {
    Immich(ImmichSearch),
    Full(MultiSearch<FullPlaceSearch>),
}

impl ProfileSearch {
    /// Immich's as ImmichSearch::open opens it, or the full one as MultiSearch::open_full does.
    pub fn open(index: &MultiIndex, index_dir: Option<&Path>, profile: Profile, options: &BuildOnDevice) -> Result<(Self, Origin), String> {
        match profile {
            Profile::Immich => ImmichSearch::open(index, index_dir, options).map(|(search, origin)| (Self::Immich(search), origin)),
            Profile::Full => MultiSearch::open_full(index, index_dir).map(|search| (Self::Full(search), Origin::Current)),
        }
    }

    pub fn profile(&self) -> Profile {
        match self {
            Self::Immich(_) => Profile::Immich,
            Self::Full(_) => Profile::Full,
        }
    }

    /// The results as a JSON array, best first: Immich's eight fields, or the full profile's
    /// answer (PlaceMatch::to_text).
    pub fn search_json(&self, req: &SearchRequest) -> Result<String, String> {
        match self {
            Self::Immich(search) => search.search_json(req),
            Self::Full(search) => {
                req.require_limit().map_err(|e| e.to_string())?;
                let answer = search.search_ranked(req)?;
                Ok(crate::query::output::results_text(&answer.results, Profile::Full))
            }
        }
    }
}

/// A region's search by the core search engine, whose answers carry their ranking.
pub trait RankedSearch {
    fn answer(&self, req: &SearchRequest) -> Result<Answer<'_>, String>;
}

impl RankedSearch for FullPlaceSearch {
    fn answer(&self, req: &SearchRequest) -> Result<Answer<'_>, String> {
        self.search(req)
    }
}

impl RankedSearch for CorePlaceSearch {
    fn answer(&self, req: &SearchRequest) -> Result<Answer<'_>, String> {
        self.search(req)
    }
}

impl<T: RankedSearch> MultiSearch<T> {
    pub fn search_ranked(&self, req: &SearchRequest) -> Result<Answer<'_>, String> {
        use crate::query::output::{compare_matches, dedupe_and_limit};

        let mut regions = self.regions.iter().filter(|(boundary, _)| matches_region(*boundary, req.viewbox));
        let empty = Answer { results: Vec::new(), plan: Default::default(), rounds: 0, searches: 0, settled: false };
        let Some((_, first)) = regions.next() else { return Ok(empty) };
        let Some(second) = regions.next() else { return first.answer(req) };

        let per_region = SearchRequest {
            dedupe: false,
            limit: req.fetch_limit().min(req.policy().max_limit),
            ..req.clone()
        };
        let mut answer = first.answer(&per_region)?;
        for (_, region) in std::iter::once(second).chain(regions) {
            let next = region.answer(&per_region)?;
            if answer.results.is_empty() && !next.results.is_empty() {
                answer.plan = next.plan;
            }
            answer.results.extend(next.results);
            answer.rounds += next.rounds;
            answer.searches += next.searches;
        }
        answer.results.sort_by(|a, b| compare_matches(req.profile, a, b));
        dedupe_and_limit(req, &mut answer.results);
        Ok(answer)
    }
}

/// One region's Immich search, on the engine its dataset ships (Engine::of).
pub enum RegionSearch {
    V2(PlaceSearch),
    V3(CorePlaceSearch),
}

impl RegionSearch {
    /// The region's search over the index in `index` for `geo`, the dataset in `dir` loaded from
    /// files stamped `loaded`: the one there when it was built from these files, else one built there.
    pub fn open(
        geo: Arc<Index>,
        loaded: &Stamps,
        dir: &Path,
        index: &Path,
        on_device: &BuildOnDevice,
    ) -> Result<(Self, Origin), String> {
        match Engine::of(dir)? {
            Engine::V2 => PlaceSearch::open(geo, loaded, dir, index, on_device).map(|(s, o)| (Self::V2(s), o)),
            Engine::V3 => CorePlaceSearch::open(geo, loaded, dir, index, on_device).map(|(s, o)| (Self::V3(s), o)),
        }
    }
}

/// Immich's place search over the installed regions, all on the engine their selection ships.
pub enum ImmichSearch {
    V2(MultiSearch<PlaceSearch>),
    V3(MultiSearch<CorePlaceSearch>),
}

impl ImmichSearch {
    /// Open the current snapshot of the loaded regions, as MultiSearch::open does, each on its engine.
    pub fn open(index: &MultiIndex, index_dir: Option<&Path>, options: &BuildOnDevice) -> Result<(Self, Origin), String> {
        Self::open_with(index, index_dir, |geo, stamps, dataset, output| RegionSearch::open(geo, stamps, dataset, output, options))
    }

    /// Fails for regions of different engines: their answers have no ranking in common.
    pub fn open_with(
        index: &MultiIndex,
        index_dir: Option<&Path>,
        open: impl Fn(Arc<Index>, &Stamps, &Path, &Path) -> Result<(RegionSearch, Origin), String>,
    ) -> Result<(Self, Origin), String> {
        let (opened, origin) = MultiSearch::open_regions(index, index_dir, DATASET_SEARCH_DIR, open)?;
        let (mut v2, mut v3) = (Vec::new(), Vec::new());
        for (boundary, search) in opened.regions {
            match search {
                RegionSearch::V2(search) => v2.push((boundary, search)),
                RegionSearch::V3(search) => v3.push((boundary, search)),
            }
        }
        let search = match (v2.is_empty(), v3.is_empty()) {
            (false, true) => Self::V2(MultiSearch { regions: v2 }),
            (true, false) => Self::V3(MultiSearch { regions: v3 }),
            _ => return Err("The installed regions ship different place search engines".to_string()),
        };
        Ok((search, origin))
    }

    pub fn engine(&self) -> Engine {
        match self {
            Self::V2(_) => Engine::V2,
            Self::V3(_) => Engine::V3,
        }
    }

    /// Fails for a request the engine can't honour: the format 3 index answers the query and the
    /// limit alone, the core every option of the immich profile.
    pub fn require_supported(&self, req: &SearchRequest) -> Result<(), RequestError> {
        match self {
            Self::V2(search) => search.require_supported(req),
            Self::V3(_) if req.profile != Profile::Immich => Err(RequestError::ProfileNotBuilt(req.profile)),
            Self::V3(_) => req.require_limit(),
        }
    }

    /// The results as Immich reads them: a JSON array of its eight fields, best first.
    pub fn search_json(&self, req: &SearchRequest) -> Result<String, String> {
        self.require_supported(req).map_err(|e| e.to_string())?;
        match self {
            Self::V2(search) => search.search(req).map(|(found, _)| results_json(&found)).map_err(|e| e.to_string()),
            Self::V3(search) => {
                let answer = search.search_ranked(req)?;
                let results: Vec<String> = answer.results.iter().map(|r| r.to_json(Profile::Immich).to_string()).collect();
                Ok(format!("[{}]", results.join(",")))
            }
        }
    }

    /// The line `place-search query` prints for the search, timed from `started`.
    pub fn debug_json(&self, req: &SearchRequest, started: std::time::Instant) -> Result<serde_json::Value, String> {
        self.require_supported(req).map_err(|e| e.to_string())?;
        let us = |started: std::time::Instant| started.elapsed().as_secs_f64() * 1e6;
        match self {
            Self::V2(search) => {
                let (found, stats) = search.search(req).map_err(|e| e.to_string())?;
                Ok(crate::query::debug_line(&req.q, us(started), &found, &stats))
            }
            Self::V3(search) => {
                let answer = search.search_ranked(req)?;
                Ok(crate::query::output::debug_line(req, &answer, us(started)))
            }
        }
    }
}

fn matches_region(region: Option<&Continent>, viewbox: Option<Viewbox>) -> bool {
    let (Some(region), Some(Viewbox::Bounded(BBox { min_lat, min_lon, max_lat, max_lon }))) = (region, viewbox) else { return true };
    let ((south, west), (north, east)) = region.bounds();
    south <= max_lat && north >= min_lat && west <= max_lon && east >= min_lon
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::{new_request, Geo, TempDir};
    use query_server::{DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE, DEFAULT_STREET_CELL_LEVEL};

    fn load(dir: &Path) -> MultiIndex {
        MultiIndex::load(dir.to_str().unwrap(), DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE).unwrap()
    }

    /// Testland around (10.5, 20.5) and its places, written into `dir`.
    fn testland(dir: &Path, places: &[(&str, f32)]) {
        let mut geo = Geo::default();
        let country = geo.boundary("Testland", 2, [10.0, 20.0, 11.0, 21.0]);
        geo.country(country, *b"tl");
        for &(name, lat) in places {
            geo.place(name, 1, lat, 20.5);
        }
        geo.write(dir);
    }

    /// Writes the chain files into the dataset in `dir`, as the builder ships them beside a
    /// selection of the immich-profile core.
    fn ship_chains(dir: &Path) {
        use crate::constants::{CHAIN_DICTIONARY, CORE_CHAIN_FILES};
        let scratch = TempDir::new("ship-chains");
        let (poi, out) = (scratch.0.join("poi"), scratch.0.join("out"));
        std::fs::create_dir_all(poi.join("all")).unwrap();
        let geo = Index::load(dir.to_str().unwrap(), DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE).unwrap();
        crate::build::chain_export::export(geo, &poi, &out, None, &["all"], true, 1).unwrap();
        for file in CORE_CHAIN_FILES.into_iter().chain([CHAIN_DICTIONARY]) {
            std::fs::copy(out.join("all").join(file), dir.join(file)).unwrap();
        }
    }

    /// Each file of the dataset in `dir` with its size and sha256, as its generation stamp verifies them.
    fn stamp_of(dir: &Path) -> geocoder_client::verify::VerifiedFiles {
        use sha2::{Digest, Sha256};
        let files = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.is_file());
        files
            .map(|p| {
                let bytes = std::fs::read(&p).unwrap();
                let sha256 = Sha256::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect();
                let file = geocoder_client::verify::VerifiedFile { sha256, size: bytes.len() as u64 };
                (p.file_name().unwrap().to_string_lossy().into_owned(), file)
            })
            .collect()
    }

    #[test]
    fn a_stamped_dataset_builds_its_index_only_outside_itself() {
        for core in [false, true] {
            let dir = TempDir::new("stamped");
            let (set, elsewhere) = (dir.0.join("set"), dir.0.join("elsewhere"));
            testland(&set, &[("Testville", 10.5)]);
            if core {
                ship_chains(&set);
            }
            let files = stamp_of(&set);
            let stamped = BuildOnDevice { verified: Some(&files), ..BuildOnDevice::default() };
            std::fs::create_dir_all(&elsewhere).unwrap();
            std::os::unix::fs::symlink(&set, elsewhere.join("link")).unwrap();
            let index = load(&set);

            // Its own search/ (the default), a dir in it, and one reached through a symlink: an
            // immutable generation is never written, so only an index it holds opens.
            for inside in [None, Some(set.join("search")), Some(set.join("a").join("b")), Some(elsewhere.join("link").join("search"))] {
                let err = ImmichSearch::open(&index, inside.as_deref(), &stamped).err().expect("inside the stamped dataset");
                assert!(err.contains("missing search index"), "core {core} {inside:?}: {err}");
                assert_eq!(std::fs::read_dir(&set).unwrap().filter(|e| e.as_ref().unwrap().path().is_dir()).count(), 0, "core {core} {inside:?}");
            }
            let outside = elsewhere.join("index");
            let (search, origin) = ImmichSearch::open(&index, Some(&outside), &stamped).unwrap();
            assert_eq!((search.engine(), origin), (if core { Engine::V3 } else { Engine::V2 }, Origin::Built));
            assert!(search.search_json(&new_request("Testville", 1)).unwrap().contains("Testville"));
            drop(search);
            let (_, again) = ImmichSearch::open(&load(&set), Some(&outside), &stamped).unwrap();
            assert_eq!(again, Origin::Current, "core {core}");
            assert_eq!(std::fs::read_dir(&set).unwrap().filter(|e| e.as_ref().unwrap().path().is_dir()).count(), 0, "core {core}");
        }
    }

    fn countries(q: &str, codes: &str) -> SearchRequest {
        SearchRequest { countries: crate::request_params::countries(codes).unwrap(), ..new_request(q, 5) }
    }

    #[test]
    fn a_dataset_with_the_chain_files_searches_with_the_core_and_one_without_them_with_v2() {
        let dir = TempDir::new("engine-of-dataset");
        let (v2, v3) = (dir.0.join("v2"), dir.0.join("v3"));
        for set in [&v2, &v3] {
            testland(set, &[("Testville", 10.5)]);
        }
        ship_chains(&v3);

        let (old, origin) = ImmichSearch::open(&load(&v2), None, &BuildOnDevice::default()).unwrap();
        assert_eq!((old.engine(), origin), (Engine::V2, Origin::Built));
        assert_eq!(old.search_json(&countries("Testville", "tl")).unwrap_err(), "Option not supported: countries");
        let (core, origin) = ImmichSearch::open(&load(&v3), None, &BuildOnDevice::default()).unwrap();
        assert_eq!((core.engine(), origin), (Engine::V3, Origin::Built));
        assert!(v3.join(DATASET_SEARCH_DIR).join(crate::constants::CORE_FILES[0]).is_file());
        assert!(!v3.join(DATASET_SEARCH_DIR).join(crate::constants::BOUNDARY_FILE).exists());

        let found: serde_json::Value = serde_json::from_str(&core.search_json(&countries("Testville", "tl")).unwrap()).unwrap();
        assert!(old.search_json(&new_request("Testville", 5)).unwrap().contains("Testville"));
        assert_eq!(found.as_array().unwrap().len(), 1);
        assert_eq!(found[0].as_object().unwrap().len(), 8);
        assert_eq!((&found[0]["name"], &found[0]["country"]), (&"Testville".into(), &"Testland".into()));
        assert_eq!(core.search_json(&countries("Testville", "de")).unwrap(), "[]");
        let (_, again) = ImmichSearch::open(&load(&v3), None, &BuildOnDevice::default()).unwrap();
        assert_eq!(again, Origin::Current);
    }

    fn index_files(set: &Path) -> std::collections::BTreeSet<String> {
        let entries = std::fs::read_dir(set.join(DATASET_SEARCH_DIR)).unwrap();
        entries.map(|e| e.unwrap().file_name().into_string().unwrap()).collect()
    }

    #[test]
    fn a_dataset_switched_to_the_other_engine_keeps_only_that_engines_index() {
        use crate::constants::{CHAIN_DICTIONARY, CORE_CHAIN_FILES, CORE_FILES, DEVICE_CORE_FILES, META_FILE};
        use std::path::PathBuf;
        let dir = TempDir::new("engine-switch");
        let (switched, v2, v3, pack) = (dir.0.join("switched"), dir.0.join("v2"), dir.0.join("v3"), dir.0.join("pack"));
        for set in [&switched, &v2, &v3] {
            testland(set, &[("Testville", 10.5)]);
        }
        let open = |set: &Path| ImmichSearch::open(&load(set), None, &BuildOnDevice::default()).unwrap();
        ship_chains(&v3);
        assert_eq!((open(&v2).0.engine(), open(&v3).0.engine()), (Engine::V2, Engine::V3));
        let opens = |want: (Engine, Origin), like: &Path| {
            let (search, origin) = open(&switched);
            assert_eq!((search.engine(), origin), want);
            assert_eq!(index_files(&switched), index_files(like));
            assert!(search.search_json(&new_request("Testville", 1)).unwrap().contains("Testville"));
        };
        let chains: Vec<PathBuf> = CORE_CHAIN_FILES.into_iter().chain([CHAIN_DICTIONARY]).map(PathBuf::from).collect();
        let core: Vec<PathBuf> =
            CORE_FILES.iter().copied().chain(DEVICE_CORE_FILES).chain([META_FILE]).map(|f| Path::new(DATASET_SEARCH_DIR).join(f)).collect();
        let copy = |files: &[PathBuf], from: &Path, to: &Path| {
            for file in files {
                std::fs::create_dir_all(to.join(file).parent().unwrap()).unwrap();
                std::fs::copy(from.join(file), to.join(file)).unwrap();
            }
        };
        let drop_chains = || chains.iter().for_each(|file| std::fs::remove_file(switched.join(file)).unwrap());

        ship_chains(&switched);
        opens((Engine::V3, Origin::Built), &v3);
        // As a selection of the core ships them: the chain files and the core built from them.
        copy(&chains, &switched, &pack);
        copy(&core, &switched, &pack);
        drop_chains();
        opens((Engine::V2, Origin::Built), &v2);
        copy(&chains, &pack, &switched);
        copy(&core, &pack, &switched);
        opens((Engine::V3, Origin::Current), &v3);
        drop_chains();
        opens((Engine::V2, Origin::Built), &v2);
        copy(&chains, &pack, &switched);
        opens((Engine::V3, Origin::Built), &v3);
    }

    #[test]
    fn a_patched_dataset_of_the_core_rebuilds_it_and_files_replaced_after_the_load_are_refused() {
        let dir = TempDir::new("core-after-patch");
        testland(&dir.0, &[("Oldtown", 10.5)]);
        ship_chains(&dir.0);
        let index = load(&dir.0);
        ImmichSearch::open(&index, None, &BuildOnDevice::default()).unwrap();

        testland(&dir.0, &[("Newtown", 10.5)]);
        ship_chains(&dir.0);
        let err = ImmichSearch::open(&index, None, &BuildOnDevice::default()).err().expect("the files changed");
        assert!(err.contains("changed since it was loaded"), "{err}");
        let (patched, origin) = ImmichSearch::open(&load(&dir.0), None, &BuildOnDevice::default()).unwrap();
        assert_eq!((patched.engine(), origin), (Engine::V3, Origin::Built));
        assert!(patched.search_json(&new_request("Newtown", 1)).unwrap().contains("Newtown"));
        assert_eq!(patched.search_json(&new_request("Oldtown", 1)).unwrap(), "[]");
    }

    #[test]
    fn continents_of_the_core_merge_by_ranking_and_continents_of_two_engines_are_refused() {
        let dir = TempDir::new("core-continents");
        for (name, lat) in [("europe", 10.2), ("asia", 10.8)] {
            testland(&dir.0.join(name), &[("Testville", lat)]);
            ship_chains(&dir.0.join(name));
        }
        let (search, _) = ImmichSearch::open(&load(&dir.0), None, &BuildOnDevice::default()).unwrap();
        assert_eq!(search.engine(), Engine::V3);
        let found: serde_json::Value = serde_json::from_str(&search.search_json(&new_request("Testville", 5)).unwrap()).unwrap();
        let mut lats: Vec<f64> = found.as_array().unwrap().iter().map(|r| r["latitude"].as_f64().unwrap()).collect();
        lats.sort_by(f64::total_cmp);
        assert_eq!(lats.iter().map(|v| (v * 10.0).round() as i32).collect::<Vec<_>>(), [102, 108]);
        assert_eq!(search.search_json(&new_request("Testville", 1)).unwrap().matches("Testville").count(), 1);

        std::fs::remove_file(dir.0.join("asia").join(crate::constants::CHAIN_DICTIONARY)).unwrap();
        let err = ImmichSearch::open(&load(&dir.0), None, &BuildOnDevice::default()).err().expect("two engines");
        assert_eq!(err, "The installed regions ship different place search engines");
    }

    #[test]
    fn continent_search_ranks_then_deduplicates_the_union() {
        let dir = TempDir::new("continent-union");
        let europe = dir.0.join("europe");
        let asia = dir.0.join("asia");
        let mut east = Geo::default();
        east.place("Testville", 1, 39.0, 45.0);
        east.place("Testville", 4, 38.8, 45.0);
        let country = east.boundary("Eastland", 2, [38.0, 44.0, 40.0, 46.0]);
        east.country(country, *b"de");
        east.boundary("Eaststate", 4, [38.2, 44.2, 39.8, 45.8]);
        east.boundary("Eastcounty", 6, [38.4, 44.4, 38.9, 45.6]);
        east.write(&asia);
        let mut west = Geo::default();
        west.place("Testville", 0, 39.2, 45.0);
        let country = west.boundary("Westland", 2, [38.0, 44.0, 40.0, 46.0]);
        west.country(country, *b"us");
        west.boundary("Weststate", 4, [38.2, 44.2, 39.8, 45.8]);
        west.boundary("Westcounty", 6, [38.4, 44.4, 39.6, 45.6]);
        west.write(&europe);

        let index = load(&dir.0);
        let (search, origin) = MultiSearch::open(&index, None, &BuildOnDevice::default()).unwrap();
        assert_eq!(origin, Origin::Built);
        let (found, _) = search.search(&new_request("Testville", 2)).unwrap();
        assert_eq!(found.iter().map(|r| r.lat).collect::<Vec<_>>(), [39.2, 38.8]);

        for (result, (region, query, admin)) in found.iter().zip([
            ("europe", "Testville", ["Westland", "US", "Weststate", "Westcounty"]),
            ("asia", "Testville, Eastcounty", ["Eastland", "DE", "Eaststate", "Eastcounty"]),
        ]) {
            let (_, local) = search.regions.iter().find(|(c, _)| c.is_some_and(|c| c.name == region)).unwrap();
            let (local, _) = local.search(&new_request(query, 1)).unwrap();
            let local = &local[0];
            assert_eq!(result.hit.entity, local.hit.entity, "{region}");
            let got = result.to_json();
            assert_eq!(got, local.to_json(), "{region}");
            for (field, want) in ["country", "country_code", "admin1name", "admin2name"].into_iter().zip(admin) {
                assert_eq!(got[field], want, "{region} {field}");
            }
        }
    }

    #[test]
    fn full_search_filters_regions_and_deduplicates_ranked_results() {
        use crate::profile::{MatchMode, Profile};

        let dir = TempDir::new("full-continent-union");
        let output = dir.0.join("full-index");
        for (region, lat, lon) in [("europe", 50., 14.), ("asia", 35., 90.)] {
            let set = dir.0.join(region);
            let mut geo = Geo::default();
            geo.place("Testville", 1, lat, lon);
            geo.write(&set);
            let (geo, stamps) = dataset::load(&set, || {
                Index::load(set.to_str().unwrap(), DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE)
            }).unwrap();
            dataset::open_core(&geo, &stamps, &set, &output.join(region), Profile::Full, &Default::default()).unwrap();
        }

        let search = MultiSearch::open_full(&load(&dir.0), Some(&output)).unwrap();
        let mut req = SearchRequest::new("Testville", Profile::Full);
        req.mode = MatchMode::Nominatim;
        assert_eq!(search.search_ranked(&req).unwrap().results.len(), 1);
        req.dedupe = false;
        assert_eq!(search.search_ranked(&req).unwrap().results.len(), 2);
        req.viewbox = Some(Viewbox::Bounded(BBox { min_lat: 30., max_lat: 40., min_lon: 85., max_lon: 95. }));
        let results = search.search_ranked(&req).unwrap().results;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].result.point, (35., 90.));
        req.viewbox = Some(Viewbox::Bounded(BBox { min_lat: -80., max_lat: -70., min_lon: -50., max_lon: -40. }));
        assert!(search.search_ranked(&req).unwrap().results.is_empty());
    }

    #[test]
    fn full_search_opens_the_index_in_the_datasets_full_search_dir_by_default() {
        use crate::profile::{MatchMode, Profile};

        let dir = TempDir::new("full-search-dir");
        let mut geo = Geo::default();
        geo.place("Testville", 1, 50., 14.);
        geo.write(&dir.0);
        let (built, stamps) = dataset::load(&dir.0, || {
            Index::load(dir.0.to_str().unwrap(), DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE)
        })
        .unwrap();
        let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Testville", Profile::Full) };
        let missing = MultiSearch::open_full(&load(&dir.0), None).err().unwrap();
        assert!(missing.ends_with("full-search holds no full place search index; the everything selection downloads one"), "{missing}");
        dataset::open_core(&built, &stamps, &dir.0, &dir.0.join(DATASET_FULL_SEARCH_DIR), Profile::Full, &Default::default()).unwrap();

        let search = MultiSearch::open_full(&load(&dir.0), None).unwrap();

        assert_eq!(search.search_ranked(&req).unwrap().results.len(), 1);
        assert!(!dir.0.join(DATASET_SEARCH_DIR).exists());
    }

    #[test]
    fn a_profile_search_answers_in_the_profile_it_was_opened_in() {
        use crate::profile::{MatchMode, Profile};

        let dir = TempDir::new("profile-search");
        testland(&dir.0, &[("Testville", 10.2)]);
        let (built, stamps) = dataset::load(&dir.0, || {
            Index::load(dir.0.to_str().unwrap(), DEFAULT_STREET_CELL_LEVEL, DEFAULT_ADMIN_CELL_LEVEL, DEFAULT_SEARCH_DISTANCE)
        })
        .unwrap();
        dataset::open_core(&built, &stamps, &dir.0, &dir.0.join(DATASET_FULL_SEARCH_DIR), Profile::Full, &Default::default()).unwrap();
        let index = load(&dir.0);

        let (full, origin) = ProfileSearch::open(&index, None, Profile::Full, &BuildOnDevice::default()).unwrap();
        let (immich, _) = ProfileSearch::open(&index, None, Profile::Immich, &BuildOnDevice::default()).unwrap();

        assert_eq!((full.profile(), immich.profile(), origin), (Profile::Full, Profile::Immich, Origin::Current));
        let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Testville", Profile::Full) };
        let answer: serde_json::Value = serde_json::from_str(&full.search_json(&req).unwrap()).unwrap();
        let MultiSearch { regions } = match &full { ProfileSearch::Full(search) => search, _ => unreachable!() };
        let want: Vec<serde_json::Value> = regions[0].1.search(&req).unwrap().results.iter().map(|r| r.to_json(Profile::Full)).collect();
        assert_eq!(answer, serde_json::Value::Array(want));
        assert_eq!(answer.as_array().unwrap().len(), 1);
        let req = SearchRequest { limit: 51, ..req };
        assert!(full.search_json(&req).unwrap_err().contains("51"));
        let immich_answer: Vec<serde_json::Value> = serde_json::from_str(&immich.search_json(&new_request("Testville", 1)).unwrap()).unwrap();
        assert_eq!(immich_answer[0]["name"], "Testville");
        assert!(dir.0.join(DATASET_SEARCH_DIR).exists());
    }

    #[test]
    fn full_search_prefers_larger_bounds_when_regional_rankings_tie() {
        use crate::profile::{MatchMode, Profile};

        let dir = TempDir::new("full-continent-bbox-tie");
        let output = dir.0.join("full-index");
        let small = [35., 90., 36., 91.];
        let large = [50., 14., 52., 16.];
        for (region, bounds) in [("asia", small), ("europe", large)] {
            let set = dir.0.join(region);
            let mut geo = Geo::default();
            geo.boundary("Testville", 8, bounds);
            geo.write(&set);
            let (geo, stamps) = dataset::load(&set, || {
                Index::load(
                    set.to_str().unwrap(),
                    DEFAULT_STREET_CELL_LEVEL,
                    DEFAULT_ADMIN_CELL_LEVEL,
                    DEFAULT_SEARCH_DISTANCE,
                )
            })
            .unwrap();
            dataset::open_core(&geo, &stamps, &set, &output.join(region), Profile::Full, &Default::default()).unwrap();
        }

        let search = MultiSearch::open_full(&load(&dir.0), Some(&output)).unwrap();
        let req = SearchRequest {
            mode: MatchMode::Nominatim,
            dedupe: false,
            ..SearchRequest::new("Testville", Profile::Full)
        };
        let answer = search.search_ranked(&req).unwrap();
        let [a, b] = answer.results.as_slice() else { panic!("expected one result per region") };
        assert_eq!(a.result.ranking, b.result.ranking);
        assert_eq!(a.result.bbox.unwrap().min_lon, f64::from(large[1]));
        assert_eq!(b.result.bbox.unwrap().min_lon, f64::from(small[1]));
    }

    #[test]
    fn a_merged_search_looks_up_display_context_only_for_its_results() {
        let dir = TempDir::new("continent-context");
        let limit = 2;
        for (name, lat, lon) in [("europe", 50.0, 14.0), ("asia", 35.0, 90.0)] {
            let mut geo = Geo::default();
            for offset in 0..=limit {
                geo.place("Testville", 1, lat + offset as f32, lon);
            }
            geo.write(&dir.0.join(name));
        }

        let index = load(&dir.0);
        let (search, _) = MultiSearch::open(&index, None, &BuildOnDevice::default()).unwrap();
        let req = new_request("Testville", limit);
        for (_, region) in &search.regions {
            assert!(region.candidates(&req).0.len() > limit);
        }

        let (found, stats) = search.search(&req).unwrap();
        assert_eq!(found.len(), limit);
        assert_eq!(stats.reverse_lookups, found.len());
    }

    #[test]
    fn a_flat_search_open_preserves_the_error_text() {
        let dir = TempDir::new("flat-search-open-error");
        Geo::default().write(&dir.0);
        let index = load(&dir.0);

        let reason = "No room for sort runs";
        let error = MultiSearch::open_with(&index, None, |_, _, _, _| Err(reason.to_string())).err().unwrap();

        assert_eq!(error, reason);
    }

    #[test]
    fn bounded_viewboxes_select_overlapping_region_bounds() {
        let europe = query_server::continents().iter().find(|c| c.name == "europe").unwrap();
        let america = query_server::continents().iter().find(|c| c.name == "north-america").unwrap();
        let bbox = BBox { min_lat: 30.2, min_lon: -97.8, max_lat: 30.4, max_lon: -97.6 };
        assert!(!matches_region(Some(europe), Some(Viewbox::Bounded(bbox))));
        assert!(matches_region(Some(america), Some(Viewbox::Bounded(bbox))));
        assert!(matches_region(Some(europe), Some(Viewbox::Preferred(bbox))));
        assert!(matches_region(None, Some(Viewbox::Bounded(bbox))));
    }

    #[cfg(unix)]
    #[test]
    fn a_region_replaced_during_install_can_reverse_but_refuses_search_until_reinstalled() {
        use query_server::arc_fixture::after_next_index_mapping;
        use query_server::place_files::NODES_FILE;

        let dir = TempDir::new("continent-install-race");
        let index = load(&dir.0);
        let europe = dir.0.join("europe");
        let (lat, lon) = (52.5, 13.4);
        let mut geo = Geo::default();
        geo.place("Testville", 1, lat, lon);
        let country = geo.boundary("Testland", 2, [52.0, 13.0, 53.0, 14.0]);
        geo.country(country, *b"tl");
        geo.write(&europe);
        let nodes = europe.join(NODES_FILE);
        let patch = dir.0.join("patch");
        let mut patched = Geo::default();
        patched.place("Testville", 0, lat, lon);
        patched.write(&patch);
        let replacement = patch.join(NODES_FILE);
        after_next_index_mapping(move || std::fs::rename(replacement, nodes).unwrap());

        index.install_region("europe").unwrap();

        let slot = index.continents.iter().find(|slot| slot.name == "europe").unwrap();
        let loaded = slot.index.load_full().expect("Europe was installed");
        assert!(index.query_json(f64::from(lat), f64::from(lon)).contains("Testland"));
        let reason = format!("The dataset in {} changed while it was loading", europe.display());
        assert_eq!(loaded.search_stamps.as_ref().unwrap_err(), &reason);
        let err = MultiSearch::open(&index, None, &BuildOnDevice::default()).err().expect("search refused the changed files");
        assert_eq!(err, format!("europe: {reason}"));

        index.install_region("europe").unwrap();
        let (search, origin) = MultiSearch::open(&index, None, &BuildOnDevice::default()).unwrap();
        assert_eq!(origin, Origin::Built);
        let (found, _) = search.search(&new_request("Testville", 1)).unwrap();
        assert_eq!((&*found[0].name, &*found[0].typ), ("Testville", "city"));
    }

    #[test]
    fn reopening_search_uses_the_reinstalled_continents_snapshot() {
        let dir = TempDir::new("continent-reinstall");
        let europe = dir.0.join("europe");
        let mut geo = Geo::default();
        geo.place("Oldtown", 1, 52.5, 13.4);
        geo.write(&europe);
        let index = load(&dir.0);
        let (old, _) = MultiSearch::open(&index, None, &BuildOnDevice::default()).unwrap();

        let mut geo = Geo::default();
        geo.place("Newtown", 1, 52.5, 13.4);
        geo.write(&europe);
        assert!(MultiSearch::open(&index, None, &BuildOnDevice::default()).is_err());
        index.install_region("europe").unwrap();
        let (new, origin) = MultiSearch::open(&index, None, &BuildOnDevice::default()).unwrap();
        assert_eq!(origin, Origin::Built);
        assert_eq!(new.search(&new_request("Newtown", 1)).unwrap().0[0].name, "Newtown");
        assert_eq!(old.search(&new_request("Oldtown", 1)).unwrap().0[0].name, "Oldtown");
    }
}
