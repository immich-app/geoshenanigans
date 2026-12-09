use crate::constants::TRANSPORT_VERSION;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};

#[derive(Debug)]
pub enum DownloadError {
    Http(String),
    Io(String),
    HashMismatch {
        path: String,
        expected: String,
        got: String,
    },
    NotInManifest(String),
    Decompress(String),
    UnknownRegion(String),
    /// The selection names a value on `axis` (mode, quality, poi_tier, water or
    /// names) that the build has no component for; `offered` lists those it
    /// has.
    NotOffered {
        axis: &'static str,
        value: String,
        offered: Vec<String>,
    },
    /// A constraint of the build rules the selection out: its id and why.
    RuledOut {
        constraint: String,
        message: String,
    },
    /// The manifest names a component (as a parent or a variant) that it
    /// doesn't define.
    MissingComponent(String),
    /// A component of the manifest puts its files in a `dir` that is not
    /// one plain name: the component and the dir.
    BadDir {
        component: String,
        dir: String,
    },
    /// A transport unit that can't be taken or failed to decode into its
    /// files: the unit's path and why.
    Transport(String),
    /// A file whose bytes run past, or end short of, the size its manifest
    /// entry gives: why.
    Size(String),
    /// A file that failed to go into place, whose temporary file can't be
    /// removed either: why. Its bytes stay on the disk, beside those of each
    /// try again.
    Leftover(String),
}

impl std::fmt::Display for DownloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DownloadError::Http(s) => write!(f, "HTTP error: {}", s),
            DownloadError::Io(s) => write!(f, "I/O error: {}", s),
            DownloadError::HashMismatch {
                path,
                expected,
                got,
            } => {
                write!(
                    f,
                    "sha256 mismatch on {}: expected {}, got {}",
                    path, expected, got
                )
            }
            DownloadError::NotInManifest(p) => write!(f, "file not in manifest: {}", p),
            DownloadError::Decompress(s) => write!(f, "zstd decompress: {}", s),
            DownloadError::UnknownRegion(r) => write!(f, "unknown region: {}", r),
            DownloadError::NotOffered {
                axis,
                value,
                offered,
            } => {
                let offered = if offered.is_empty() {
                    "(none)".to_string()
                } else {
                    offered.join(", ")
                };
                write!(
                    f,
                    "this build has no {axis} \"{value}\"; it offers {axis}: {offered}"
                )
            }
            DownloadError::RuledOut {
                constraint,
                message,
            } => {
                write!(
                    f,
                    "this build's constraint {constraint} rules the selection out: {message}"
                )
            }
            DownloadError::MissingComponent(id) => {
                write!(
                    f,
                    "the manifest names component \"{id}\" but does not define it"
                )
            }
            DownloadError::BadDir { component, dir } => {
                write!(f, "the manifest's component \"{component}\" puts its files in \"{dir}\", which is no dir of the region's")
            }
            DownloadError::Transport(s) => write!(f, "transport unit {}", s),
            DownloadError::Size(s) => write!(f, "wrong size: {}", s),
            DownloadError::Leftover(s) => write!(f, "temporary file left: {}", s),
        }
    }
}

impl std::error::Error for DownloadError {}

// --- configurations.json shape (subset we care about) ------------------------

#[derive(Deserialize, Debug, Clone)]
pub struct Configurations {
    pub build: BuildMeta,
    /// The rules a selection keeps: one they rule out can't be downloaded.
    #[serde(default)]
    pub constraints: Vec<Constraint>,
    pub components: BTreeMap<String, Component>,
    pub files: BTreeMap<String, FileEntry>,
    /// The build's transport units, by path.
    #[serde(default)]
    pub units: BTreeMap<String, UnitEntry>,
}

#[derive(Default, Deserialize, Debug, Clone)]
pub struct BuildMeta {
    pub date: String,
    pub version: Option<u32>,
    pub patch_version: Option<u32>,
    pub previous: Option<String>,
}

/// A selection with every value `when` names must have every value
/// `requires` names.
#[derive(Deserialize, Debug, Clone)]
pub struct Constraint {
    pub id: String,
    #[serde(default)]
    pub when: BTreeMap<String, String>,
    #[serde(default)]
    pub requires: BTreeMap<String, String>,
    pub message: String,
}

impl Constraint {
    /// Whether `sel` has every value `when` names but not every value
    /// `requires` names.
    pub fn rules_out(&self, sel: &RegionSelection) -> bool {
        sel.matches(&self.when) && !sel.matches(&self.requires)
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct Component {
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub replaces: Vec<String>,
    #[serde(default, rename = "extends")]
    pub extends: Option<String>,
    /// Files the builder writes only when the data has them (TIGER
    /// sidecars, postcode centroids). Absent from the manifest = skip.
    #[serde(default)]
    pub optional_files: Vec<String>,
    /// Components of which the selection takes one more: the first whose
    /// `when` it matches.
    #[serde(default)]
    pub variants: Vec<Variant>,
    /// The sub-dir of the region dir its files go in (`water`), by their
    /// names; none, the region dir itself.
    #[serde(default)]
    pub dir: Option<String>,
}

/// A component a selection takes when it has every axis value `when` names
/// (an empty `when`: any selection).
#[derive(Deserialize, Debug, Clone)]
pub struct Variant {
    #[serde(default)]
    pub when: BTreeMap<String, String>,
    pub component: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FileEntry {
    /// The bytes of the file's .zst; none for a file a transport unit holds.
    #[serde(default)]
    pub size_zst: Option<u64>,
    pub size_raw: u64,
    pub sha256: String,
    /// The transport unit holding the file, its only published form.
    #[serde(default)]
    pub unit: Option<String>,
}

/// A transport unit (query_server::transport): the download-only form of
/// the files it holds, all in one dir.
#[derive(Deserialize, Debug, Clone)]
pub struct UnitEntry {
    pub transport_version: u32,
    /// Peak space for temporary decode tables, bounded by the publisher.
    pub decode_scratch: Option<u64>,
    /// Its bytes on the wire.
    pub size: u64,
    /// The paths of its files.
    pub files: Vec<String>,
}

/// The axes a selection takes one component of, `<axis>.<value>`.
pub const COMPONENT_AXES: [&str; 5] = ["mode", "quality", "poi_tier", "water", "names"];

impl Configurations {
    /// The values of `axis` the build has a component for, in order.
    pub fn offered(&self, axis: &str) -> Vec<String> {
        let prefix = format!("{axis}.");
        self.components
            .keys()
            .filter_map(|id| id.strip_prefix(&prefix))
            .map(str::to_string)
            .collect()
    }
}

/// Fails, naming the value and those the build offers, unless the build has
/// a component for each of `sel`'s mode, quality, poi_tier, water and names. The
/// region isn't checked: the manifest's files table holds it.
pub fn check_selection(cfg: &Configurations, sel: &RegionSelection) -> Result<(), DownloadError> {
    for axis in COMPONENT_AXES {
        let value = sel.axis(axis).unwrap_or_default();
        if !cfg.components.contains_key(&format!("{axis}.{value}")) {
            return Err(DownloadError::NotOffered {
                axis,
                value: value.to_string(),
                offered: cfg.offered(axis),
            });
        }
    }
    Ok(())
}

/// Per-region selection passed in by the configuration endpoint. The
/// mode/quality/poi_tier/water/names strings have to match component IDs in
/// configurations.components (e.g. "simplified", "major").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionSelection {
    pub region: String,
    pub mode: String,
    pub quality: String,
    pub poi_tier: String,
    pub water: String,
    pub names: String,
}

impl RegionSelection {
    /// The selection's value on an axis of configurations.axes.
    pub fn axis(&self, name: &str) -> Option<&str> {
        match name {
            "region" => Some(&self.region),
            "mode" => Some(&self.mode),
            "quality" => Some(&self.quality),
            "poi_tier" => Some(&self.poi_tier),
            "water" => Some(&self.water),
            "names" => Some(&self.names),
            _ => None,
        }
    }

    pub(crate) fn matches(&self, when: &BTreeMap<String, String>) -> bool {
        when.iter()
            .all(|(axis, value)| self.axis(axis) == Some(value.as_str()))
    }
}

/// Resolved file set for a single region after walking components (and
/// the variant of each the selection matches) + applying `replaces`. Each
/// path is relative to the build root (e.g.
/// "europe/full/admin_cells.bin"); look up sizes/hashes in
/// configurations.files.
pub struct ResolvedFiles {
    /// Every path to fetch, sorted and deduped.
    pub paths: Vec<String>,
    /// Paths that may legitimately be missing from the manifest.
    pub optional: HashSet<String>,
    /// Where each path a component with a `dir` lists goes in the region dir:
    /// its name, under the `dir` of the first such component listing it
    /// (`water/arc_index.bin`).
    pub dest: BTreeMap<String, String>,
}

impl ResolvedFiles {
    /// Where the file at `path`, one of `paths`, goes in the region dir: as
    /// `dest` places it, else in the region dir itself by its name.
    pub fn dest<'a>(&'a self, path: &'a str) -> &'a str {
        self.dest
            .get(path)
            .map_or_else(|| basename(path), String::as_str)
    }
}

/// `path` with the selection's values in place of its placeholders.
fn substitute(path: &str, sel: &RegionSelection) -> String {
    path.replace("{region}", &sel.region)
        .replace("{mode}", &sel.mode)
        .replace("{quality}", &sel.quality)
        .replace("{poi_tier}", &sel.poi_tier)
        .replace("{water}", &sel.water)
        .replace("{names}", &sel.names)
}

/// The component `id`'s `dir`, none for one without: an error unless it is
/// one plain name (no separator, none starting with a dot, as `.`, `..` and
/// the downloader's own names in the region dir do: FETCH_DIR, DOWNLOAD_LOCK),
/// a dir in the region dir.
fn dir_of_component<'a>(id: &str, c: &'a Component) -> Result<Option<&'a str>, DownloadError> {
    let Some(dir) = c.dir.as_deref() else {
        return Ok(None);
    };
    let plain = !dir.is_empty() && !dir.starts_with('.') && !dir.contains(['/', '\\']);
    if !plain {
        return Err(DownloadError::BadDir {
            component: id.to_string(),
            dir: dir.to_string(),
        });
    }
    Ok(Some(dir))
}

/// Where a file of `name` of the component `id` goes in a region dir:
/// under the component's `dir`, else in the region dir itself.
fn placed(id: &str, c: &Component, name: &str) -> Result<String, DownloadError> {
    Ok(dir_of_component(id, c)?.map_or_else(|| name.to_string(), |dir| format!("{dir}/{name}")))
}

/// Whether `path` is one the component file template `template` gives, each
/// `{placeholder}` in it standing for any run of characters but `/`.
fn of_template(template: &str, path: &str) -> bool {
    let Some(open) = template.find('{') else {
        return template == path;
    };
    let Some(close) = template[open..].find('}').map(|i| open + i) else {
        return template == path;
    };
    let Some(rest) = path.strip_prefix(&template[..open]) else {
        return false;
    };
    let run = rest.find('/').unwrap_or(rest.len());
    (0..=run)
        .filter(|&i| rest.is_char_boundary(i))
        .any(|i| of_template(&template[close + 1..], &rest[i..]))
}

/// The places in a region dir of the build's files, by name: each file's in
/// the sub-dir of each component listing it that has a `dir`
/// (`water/water_meta.json`), in the region dir itself for each that has none
/// and for a file no component lists (a place search index's). With those,
/// the places of the files the components with a `dir` list for `sel`, in
/// the manifest or not.
pub fn build_names(
    cfg: &Configurations,
    sel: &RegionSelection,
) -> Result<BTreeSet<String>, DownloadError> {
    let mut names = BTreeSet::new();
    for path in cfg.files.keys() {
        let name = basename(path);
        let mut listed = false;
        for (id, c) in &cfg.components {
            let lists = |t: &String| {
                (basename(t).contains('{') || basename(t) == name) && of_template(t, path)
            };
            if c.files.iter().chain(&c.optional_files).any(lists) {
                listed = true;
                names.insert(placed(id, c, name)?);
            }
        }
        if !listed {
            names.insert(name.to_string());
        }
    }
    for (id, c) in cfg.components.iter().filter(|(_, c)| c.dir.is_some()) {
        for f in c.files.iter().chain(&c.optional_files) {
            names.insert(placed(id, c, basename(&substitute(f, sel)))?);
        }
    }
    Ok(names)
}

/// The sub-dirs of a region dir the build's components put files in; an
/// error naming one whose `dir` is not one plain name, whether a selection
/// takes it or not.
pub fn sub_dirs(cfg: &Configurations) -> Result<BTreeSet<&str>, DownloadError> {
    let mut dirs = BTreeSet::new();
    for (id, c) in &cfg.components {
        dirs.extend(dir_of_component(id, c)?);
    }
    Ok(dirs)
}

/// The files of `sel`, or an error when it names a value the build has no
/// component for or the manifest names a component it lacks: skipping one
/// would leave a set that can never load.
pub fn resolve_files(
    cfg: &Configurations,
    sel: &RegionSelection,
) -> Result<ResolvedFiles, DownloadError> {
    check_selection(cfg, sel)?;
    let mut files = Vec::new();
    let mut optional = HashSet::new();
    let mut replaced = HashSet::new();
    let mut dest = BTreeMap::new();

    #[allow(clippy::too_many_arguments)]
    fn visit(
        cfg: &Configurations,
        sel: &RegionSelection,
        id: &str,
        seen: &mut HashSet<String>,
        files: &mut Vec<String>,
        optional: &mut HashSet<String>,
        replaced: &mut HashSet<String>,
        dest: &mut BTreeMap<String, String>,
    ) -> Result<(), DownloadError> {
        if !seen.insert(id.to_string()) {
            return Ok(());
        }
        let c = cfg
            .components
            .get(id)
            .ok_or_else(|| DownloadError::MissingComponent(id.to_string()))?;
        if let Some(parent) = c.extends.as_deref() {
            visit(cfg, sel, parent, seen, files, optional, replaced, dest)?;
        }
        for (f, is_optional) in c
            .files
            .iter()
            .map(|f| (f, false))
            .chain(c.optional_files.iter().map(|f| (f, true)))
        {
            let path = substitute(f, sel);
            if let Some(dir) = dir_of_component(id, c)? {
                dest.entry(path.clone())
                    .or_insert_with(|| format!("{dir}/{}", basename(&path)));
            }
            if is_optional {
                optional.insert(path.clone());
            }
            files.push(path);
        }
        for r in &c.replaces {
            replaced.insert(substitute(r, sel));
        }
        if let Some(v) = c.variants.iter().find(|v| sel.matches(&v.when)) {
            visit(
                cfg,
                sel,
                &v.component,
                seen,
                files,
                optional,
                replaced,
                dest,
            )?;
        }
        Ok(())
    }

    for axis in COMPONENT_AXES {
        let id = format!("{axis}.{}", sel.axis(axis).unwrap_or_default());
        visit(
            cfg,
            sel,
            &id,
            &mut HashSet::new(),
            &mut files,
            &mut optional,
            &mut replaced,
            &mut dest,
        )?;
    }

    let paths: Vec<String> = files
        .into_iter()
        .filter(|f| !replaced.contains(f))
        .collect::<BTreeSet<_>>() // dedup + stable order
        .into_iter()
        .collect();
    optional.retain(|p| paths.contains(p));
    dest.retain(|p, _| paths.binary_search(p).is_ok());
    Ok(ResolvedFiles {
        paths,
        optional,
        dest,
    })
}

pub fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// A file a download puts in place: its path in the build, where it goes
/// in the region dir and its manifest entry.
#[derive(Clone, Copy)]
pub struct Placed<'a> {
    pub path: &'a str,
    pub dest: &'a str,
    pub entry: &'a FileEntry,
}

/// One object a region's download fetches.
pub enum Fetch<'a> {
    /// A file, through its own .zst of `size` bytes.
    File { file: Placed<'a>, size: u64 },
    /// A transport unit of `size` bytes, for its files, which all go in the
    /// sub-dir `dir` of the region dir (none: the region dir itself).
    Unit {
        path: &'a str,
        size: u64,
        decode_scratch: Option<u64>,
        dir: Option<&'a str>,
        files: Vec<Placed<'a>>,
    },
}

/// The sub-dir of the region dir a file whose destination is `dest` goes
/// in; none for the region dir itself.
pub fn dir_of(dest: &str) -> Option<&str> {
    dest.rsplit_once('/').map(|(dir, _)| dir)
}

impl<'a> Fetch<'a> {
    pub fn path(&self) -> &'a str {
        match self {
            Fetch::File { file, .. } => file.path,
            Fetch::Unit { path, .. } => path,
        }
    }

    /// The files it puts in place.
    pub fn files(&self) -> Vec<Placed<'a>> {
        match self {
            Fetch::File { file, .. } => vec![*file],
            Fetch::Unit { files, .. } => files.clone(),
        }
    }

    pub fn size(&self) -> u64 {
        match self {
            Fetch::File { size, .. } | Fetch::Unit { size, .. } => *size,
        }
    }
}

/// What a download of `paths` (of `resolved`) fetches, in path order: each
/// file's .zst, or its transport unit, once for all the files it holds. A
/// unit must be of this build's transport version, the selection must take
/// all of its files (decoding it writes every one), and they must all go in
/// one dir, which it decodes into.
pub fn fetches<'a>(
    cfg: &'a Configurations,
    resolved: &'a ResolvedFiles,
    paths: &[&'a String],
) -> Result<Vec<Fetch<'a>>, DownloadError> {
    let taken: HashSet<&str> = paths.iter().map(|p| p.as_str()).collect();
    let mut units = HashSet::new();
    let mut out = Vec::new();
    for path in paths {
        let entry = cfg
            .files
            .get(*path)
            .ok_or_else(|| DownloadError::NotInManifest((*path).clone()))?;
        let Some(u) = entry.unit.as_deref() else {
            let size = entry
                .size_zst
                .ok_or_else(|| DownloadError::NotInManifest(format!("{}.zst", path)))?;
            out.push(Fetch::File {
                file: Placed {
                    path: path.as_str(),
                    dest: resolved.dest(path),
                    entry,
                },
                size,
            });
            continue;
        };
        if !units.insert(u) {
            continue;
        }
        let unit = cfg.units.get(u).ok_or_else(|| {
            DownloadError::Transport(format!("{}: not in the manifest's units", u))
        })?;
        if unit.transport_version != TRANSPORT_VERSION {
            return Err(DownloadError::Transport(format!(
                "{}: a unit of transport version {}: this build reads version {} only",
                u, unit.transport_version, TRANSPORT_VERSION
            )));
        }
        if !unit.files.iter().any(|f| f == *path) {
            return Err(DownloadError::Transport(format!(
                "{}: doesn't hold {}, which names it",
                u, path
            )));
        }
        let mut files = Vec::with_capacity(unit.files.len());
        for f in &unit.files {
            if !taken.contains(f.as_str()) {
                return Err(DownloadError::Transport(format!(
                    "{}: holds {}, which the selection doesn't take",
                    u, f
                )));
            }
            let entry = cfg
                .files
                .get(f)
                .ok_or_else(|| DownloadError::NotInManifest(f.clone()))?;
            files.push(Placed {
                path: f.as_str(),
                dest: resolved.dest(f),
                entry,
            });
        }
        let dir = dir_of(resolved.dest(path));
        if files.iter().any(|f| dir_of(f.dest) != dir) {
            return Err(DownloadError::Transport(format!(
                "{}: its files go in more than one dir",
                u
            )));
        }
        if unit.decode_scratch.is_none() && unit.files.iter().any(|f| basename(f) == "place_nodes.bin") {
            return Err(DownloadError::Transport(format!("{u}: missing decode scratch bound")));
        }
        out.push(Fetch::Unit {
            path: u,
            size: unit.size,
            decode_scratch: unit.decode_scratch,
            dir,
            files,
        });
    }
    Ok(out)
}

/// The manifest's search_index: the dir of a selection's index (its axes'
/// values in braces), its files, and the selections whose index it
/// publishes there.
#[derive(Deserialize, Debug, Clone)]
pub struct SearchIndex {
    pub dir: String,
    pub files: Vec<String>,
    #[serde(default)]
    pub optional_files: Vec<String>,
    #[serde(default)]
    pub shipped: Vec<BTreeMap<String, String>>,
}

impl SearchIndex {
    pub fn shipped_dir(&self, selection: &RegionSelection) -> Option<String> {
        self.shipped
            .iter()
            .any(|axes| selection.matches(axes))
            .then(|| substitute(&self.dir, selection))
    }
}

/// Installer paths always stay below the caller's private generation directory.
pub fn relative(path: &str) -> bool {
    path.split('/').all(|part| {
        !part.is_empty() && !part.starts_with('.') && !part.contains(['\\', '\0', '\n', '\r'])
    })
}

#[derive(Deserialize, Debug)]
pub struct Manifest {
    #[serde(flatten)]
    pub device: crate::selection::SearchBudgets,
    #[serde(default)]
    pub patch_raw_sizes: BTreeMap<String, u64>,
    #[serde(default)]
    pub patch_scratch_sizes: BTreeMap<String, u64>,
    #[serde(flatten)]
    pub config: Configurations,
    pub search_index: Option<SearchIndex>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct File {
    pub source: String,
    pub sha256: String,
    pub size: u64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Object {
    pub path: String,
    pub bytes: u64,
    pub files: Vec<String>,
    pub unit: bool,
    #[serde(default, rename = "decodeScratch", skip_serializing_if = "Option::is_none")]
    pub decode_scratch: Option<u64>,
}

#[derive(Serialize, Deserialize, Debug, Default)]
pub struct SelectionFiles {
    /// Keyed by destination relative to the generation.
    pub files: BTreeMap<String, File>,
    pub objects: Vec<Object>,
}

impl Manifest {
    /// Planner inputs for a device build of this selection; absent on older mirrors.
    pub fn search_budget(&self, selection: &RegionSelection) -> Option<crate::selection::SearchBudget> {
        self.device.for_selection(selection)
    }

    pub fn resolve(
        &self,
        sel: &RegionSelection,
        include_search: bool,
    ) -> Result<SelectionFiles, String> {
        let cfg = &self.config;
        if let Some(c) = cfg.constraints.iter().find(|c| c.rules_out(sel)) {
            return Err(format!("{}: {}", c.id, c.message));
        }
        let mut resolved = resolve_files(cfg, sel).map_err(|e| e.to_string())?;
        if include_search {
            if let Some((spec, dir)) = self
                .search_index
                .as_ref()
                .and_then(|s| Some((s, s.shipped_dir(sel)?)))
                // A nightly whose search build failed still advertises the selection.
                .filter(|(s, dir)| {
                    s.files
                        .iter()
                        .chain(&s.optional_files)
                        .any(|name| cfg.files.contains_key(&format!("{dir}/{name}")))
                })
            {
                for name in spec.files.iter().chain(&spec.optional_files) {
                    let path = format!("{dir}/{name}");
                    if spec.optional_files.contains(name) {
                        resolved.optional.insert(path.clone());
                    }
                    resolved.dest.insert(
                        path.clone(),
                        format!("{}/{name}", crate::constants::SEARCH_DIR),
                    );
                    resolved.paths.push(path);
                }
            }
        }
        let mut result = SelectionFiles::default();
        let mut paths = Vec::new();
        for path in &resolved.paths {
            if !relative(path)
                || !path.starts_with(&format!("{}/", sel.region))
                || path.split('/').count() < 3
            {
                return Err(format!("invalid dataset path {path}"));
            }
            let Some(entry) = cfg.files.get(path) else {
                if resolved.optional.contains(path) {
                    continue;
                }
                return Err(format!("missing file {path}"));
            };
            let dest = resolved.dest(path);
            if !relative(dest) || !crate::verify::valid_hash(&entry.sha256) {
                return Err(format!("invalid manifest entry {path}"));
            }
            let file = File {
                source: path.clone(),
                size: entry.size_raw,
                sha256: entry.sha256.clone(),
            };
            if result.files.insert(dest.into(), file).is_some() {
                return Err(format!("duplicate destination {dest}"));
            }
            paths.push(path);
        }
        for object in fetches(cfg, &resolved, &paths).map_err(|e| e.to_string())? {
            let unit = matches!(object, Fetch::Unit { .. });
            let path = if unit {
                object.path().to_owned()
            } else {
                format!("{}.zst", object.path())
            };
            let files: Vec<_> = object
                .files()
                .into_iter()
                .map(|f| f.path.to_owned())
                .collect();
            if !relative(&path) || files.iter().any(|f| dir_of(f) != dir_of(&path)) {
                return Err(format!("invalid transport path {path}"));
            }
            result.objects.push(Object {
                path,
                bytes: object.size(),
                decode_scratch: match &object {
                    Fetch::Unit { decode_scratch, .. } => *decode_scratch,
                    Fetch::File { .. } => None,
                },
                files,
                unit,
            });
        }
        Ok(result)
    }
}
