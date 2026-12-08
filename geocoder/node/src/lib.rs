//! Node native bindings for the geocoder query engine, for embedding
//! reverse geocoding and place search in-process (no sidecar, no HTTP).
//! The indexes stay memory-mapped: loading costs a few MiB of RSS, lookups
//! fault pages from the OS cache on the calling thread. A dataset's
//! transport units decode into its files through `createTransportDecoder`,
//! fed as they download.

mod constants;
mod json;
mod types;
mod worker;

use crate::json::{parse, value, Input};
use geocoder_client::{location, patch, plan, resolve, selection, stage, verify};
use napi::bindgen_prelude::*;
use napi::Env;
use napi_derive::napi;
use place_search::dataset::{self, BuildOnDevice, Origin};
use place_search::multi::ProfileSearch;
use place_search::profile::{Profile, SearchRequest};
use place_search::request_params::{self, LanguageInput};
use query_server::transport::{self, ChunkReader, Expected};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::Condvar;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock};
use std::thread::JoinHandle;

type DecodeThread = JoinHandle<std::result::Result<Vec<String>, String>>;

#[cfg_attr(feature = "native-core", napi(namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi)]
pub struct Geocoder {
    data: Mutex<Option<Arc<Loaded>>>,
    closed: Arc<(Mutex<bool>, Condvar)>,
}

struct Loaded {
    index: query_server::MultiIndex,
    search: RwLock<Option<Arc<ProfileSearch>>>,
    info: Value,
    // Dropped after both engines. Every admitted call holds Loaded until it settles.
    _drained: Drained,
}

struct Drained(Arc<(Mutex<bool>, Condvar)>);
impl Drop for Drained {
    fn drop(&mut self) {
        let (closed, changed) = &*self.0;
        *closed.lock().unwrap() = true;
        changed.notify_all();
    }
}

fn reason(e: impl ToString) -> Error {
    Error::from_reason(e.to_string())
}

fn background<'a, T: ToNapiValue + Send + 'static>(env: &'a Env, work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<Object<'a>> {
    let (deferred, promise) = env.create_deferred()?;
    worker::dispatch(work, move |result| match result {
        Ok(value) => deferred.resolve(move |_| Ok(value)),
        Err(error) => deferred.reject(error),
    });
    Ok(promise)
}

impl Geocoder {
    fn data(&self) -> Result<Arc<Loaded>> {
        self.data.lock().unwrap().clone().ok_or_else(|| reason("geocoder is closed"))
    }
}

#[cfg_attr(feature = "native-core", napi(namespace = "geocoder", ts_return_type = "Promise<Geocoder>"))]
#[cfg_attr(not(feature = "native-core"), napi(ts_return_type = "Promise<Geocoder>"))]
pub fn open(env: &Env, dir: String) -> Result<Object<'_>> {
    background(env, move || Geocoder::load(dir))
}

pub struct QueryTask {
    inner: Arc<Loaded>,
    lat: f64,
    lng: f64,
}

impl Task for QueryTask {
    type Output = String;
    type JsValue = String;

    fn compute(&mut self) -> Result<Self::Output> {
        Ok(self.inner.index.query_json(self.lat, self.lng))
    }

    fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(output)
    }
}

pub struct TypedQueryTask(QueryTask);
impl<'task> napi::ScopedTask<'task> for TypedQueryTask {
    type Output = Value;
    type JsValue = Unknown<'task>;
    fn compute(&mut self) -> Result<Value> {
        serde_json::from_str(&Task::compute(&mut self.0)?).map_err(reason)
    }
    fn resolve(&mut self, env: &'task Env, value: Value) -> Result<Self::JsValue> {
        env.to_js_value(&value)
    }
}

pub struct SearchTask {
    search: Arc<ProfileSearch>,
    request: SearchRequest,
    // Release the mapped search before the last admitted call wakes close.
    _data: Arc<Loaded>,
}

impl Task for SearchTask {
    type Output = String;
    type JsValue = String;

    fn compute(&mut self) -> Result<Self::Output> {
        self.search.search_json(&self.request).map_err(Error::from_reason)
    }

    fn resolve(&mut self, _env: Env, output: Self::JsValue) -> Result<Self::JsValue> {
        Ok(output)
    }
}

#[derive(Default)]
#[cfg_attr(feature = "native-core", napi(object, namespace = "geocoder", object_to_js = false))]
#[cfg_attr(not(feature = "native-core"), napi(object, object_to_js = false))]
pub struct PlaceSearchOptions {
    #[napi(ts_type = "'never' | 'ifStale'")]
    pub build: Option<String>,
    /// Override the default `search` directory beside each region's dataset files. An
    /// override for a continental layout holds subdirectories named by region.
    /// A build uses the reserved `.scratch` directory inside its index directory.
    pub index_dir: Option<String>,
    /// Maximum sort memory of a build on this device in MiB (default 16). The v2 builder
    /// reduces the budget under a tight process memory limit.
    #[napi(ts_type = "number")]
    pub build_memory_mb: Option<Input>,
    /// Build threads, one by default.
    pub threads: Option<f64>,
    /// The search profile: 'immich' (the default), or 'full' over the full index the everything
    /// selection downloads into the dataset's `full-search` dir (or `indexDir`), never built here.
    #[napi(ts_type = "'immich' | 'full'")]
    pub profile: Option<String>,
    /// Open (and build) at background priority: the open's own thread, and the build threads it
    /// starts, run at nice 19 on Linux (background QoS on macOS), so a build on this device
    /// yields the CPU to lookups.
    pub background: Option<bool>,
}

#[derive(Default)]
#[cfg_attr(feature = "native-core", napi(object, namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi(object))]
pub struct SearchPlacesOptions {
    pub lang: Option<String>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub zoom: Option<f64>,
    /// A box in minLon, minLat, maxLon, maxLat order.
    #[napi(ts_type = "[number, number, number, number]")]
    pub bbox: Option<Vec<f64>>,
    /// Comma-separated ISO alpha-2 country codes.
    pub countrycodes: Option<String>,
    /// Comma-separated layer names.
    pub layer: Option<String>,
}

impl SearchPlacesOptions {
    fn into_request(self, query: String, limit: Option<u32>, profile: Profile) -> Result<SearchRequest> {
        let mut req = SearchRequest::new(query, profile);
        if let Some(limit) = limit {
            req.limit = limit as usize;
        }
        req.langs =
            request_params::languages(self.lang.as_deref().unwrap_or_default(), LanguageInput::Explicit).map_err(Error::from_reason)?;
        req.bias = request_params::bias(self.lat, self.lon, self.zoom, None).map_err(Error::from_reason)?;
        req.viewbox = self
            .bbox
            .as_deref()
            .map(request_params::bbox)
            .transpose()
            .map_err(Error::from_reason)?;
        req.countries = request_params::countries(self.countrycodes.as_deref().unwrap_or_default()).map_err(Error::from_reason)?;
        req.layers = request_params::layers(self.layer.as_deref().unwrap_or_default()).map_err(|e| Error::from_reason(e.to_string()))?;
        Ok(req)
    }
}

#[cfg_attr(feature = "native-core", napi(namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi)]
impl Geocoder {
    /// Load an index directory and its optional `water/` layer. Index data is memory-mapped;
    /// opening a water layer also reads its metadata, validates its cell index and checks that
    /// its cut arcs cover its arc slots. A memory limit counts the mapped pages lookups touch
    /// and their page tables: under one of 32 MiB the planet's datasets answered (2026-11), but
    /// `full` with the `all-exact` water tier, whose page tables outgrew it part way through
    /// 12,265 lookups; `full` with `all` stayed within it.
    #[napi(factory)]
    pub fn load(dir: String) -> Result<Geocoder> {
        let (idx, _) = dataset::load(Path::new(&dir), || {
            query_server::MultiIndex::load(
                &dir,
                query_server::DEFAULT_STREET_CELL_LEVEL,
                query_server::DEFAULT_ADMIN_CELL_LEVEL,
                query_server::DEFAULT_SEARCH_DISTANCE,
            )
        })
        .map_err(Error::from_reason)?;
        if idx.loaded_count() == 0 {
            return Err(reason("dataset has no loaded regions"));
        }
        let mut info = match verify::optional_stamp(Path::new(&dir)).map_err(reason)? {
            Some(generation) => json!(generation.stamp),
            None => {
                json!({"buildDate":null,"buildVersion":null,"patchVersion":null,"preset":null,"selection":null})
            }
        };
        let mut regions = Vec::new();
        let mut has_water = false;
        let mut engines = std::collections::BTreeSet::new();
        for slot in &idx.continents {
            if let Some(region) = slot.index.load_full() {
                has_water |= region.water.is_some();
                let path = if slot.continent.is_some() {
                    Path::new(&dir).join(slot.name)
                } else {
                    PathBuf::from(&dir)
                };
                regions.push(
                    if slot.continent.is_none() {
                        info["selection"]["region"].as_str().unwrap_or(slot.name)
                    } else {
                        slot.name
                    }
                    .to_owned(),
                );
                engines.insert(match dataset::Engine::of(&path).map_err(reason)? {
                    dataset::Engine::V2 => "v2",
                    dataset::Engine::V3 => "v3",
                });
            }
        }
        info["regions"] = json!(regions);
        info["searchEngine"] = json!(if engines.len() == 1 { *engines.first().unwrap() } else { "mixed" });
        info["hasWater"] = json!(has_water);
        let closed = Arc::new((Mutex::new(false), Condvar::new()));
        let data = Loaded {
            index: idx,
            search: RwLock::default(),
            info,
            _drained: Drained(closed.clone()),
        };
        Ok(Geocoder {
            data: Mutex::new(Some(Arc::new(data))),
            closed,
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn close<'e>(&self, env: &'e Env) -> Result<Object<'e>> {
        let last = self.data.lock().unwrap().take();
        let closed = self.closed.clone();
        background(env, move || {
            drop(last);
            drop(closed.1.wait_while(closed.0.lock().unwrap(), |done| !*done).unwrap());
            Ok(())
        })
    }
    #[napi(ts_return_type = "DatasetInfo")]
    pub fn info(&self) -> Result<Value> {
        Ok(self.data()?.info.clone())
    }
    #[napi(ts_return_type = "DataCredit[]")]
    pub fn credits(&self) -> Result<Value> {
        Ok(json!(self.data()?.index.credits()))
    }

    #[napi(ts_return_type = "Promise<ReverseAnswer>")]
    pub fn reverse(&self, lat: f64, lng: f64) -> Result<AsyncTask<TypedQueryTask>> {
        Ok(AsyncTask::new(TypedQueryTask(QueryTask {
            inner: self.data()?,
            lat,
            lng,
        })))
    }

    /// Lookup on the libuv worker pool — cold-cache page faults never
    /// block the event loop. Resolves to the address JSON, `{}` for a point off the globe.
    /// `address.landmark` names the smallest POI outline of a landmark class holding the point,
    /// else the nearest named landmark point of the major or notable tier within 25 m.
    /// The optional `water` and `island` fields name polygons containing the point.
    /// Each has a name, class and type, with `landmark: true` when the location
    /// line names it (geocoder/README.md).
    #[napi(ts_return_type = "Promise<string>")]
    pub fn reverse_geocode(&self, lat: f64, lng: f64) -> Result<AsyncTask<QueryTask>> {
        Ok(AsyncTask::new(QueryTask {
            inner: self.data()?,
            lat,
            lng,
        }))
    }

    /// Opens place search for this dataset: the index in `indexDir` when it was built from these
    /// files (the one a pack ships, or one built here before), else builds it there on this
    /// device first, on a thread of its own (seconds to minutes, its sort within
    /// `buildMemoryMb`). A stamped dataset (an installed generation, `.generation.json`) is never
    /// written: its own `search` dir, or an `indexDir` inside it, opens only an index it holds,
    /// and a build goes to an `indexDir` outside it, hashing none of its files (the stamp's
    /// sha256s stand for them). An open that builds none ('never', or a stamped dataset's own
    /// dir) rejects at once with "search index is being built" while a build (in this process or
    /// another) holds the index dir, rather than wait for it. A dataset holding the chain files (a
    /// mode beside every POI, whose selection builds the immich-profile core) searches with that
    /// core, any other with the format 3 index, which
    /// answers no option of `searchPlaces`. The 'full' profile opens the full index the
    /// everything selection downloads, in its `full-search` dir unless `indexDir` names another,
    /// and builds none. After a patch, load the patched dataset and open place search on that
    /// geocoder: this one rejects files replaced since it loaded them. Resolves to "built" if any
    /// region needed a build, or "current" if all were reused.
    #[napi(ts_return_type = "Promise<'current' | 'built'>")]
    pub fn open_place_search<'env>(&self, env: &'env Env, options: Option<PlaceSearchOptions>) -> Result<Object<'env>> {
        let PlaceSearchOptions {
            index_dir,
            build_memory_mb,
            threads,
            profile,
            build,
            background,
        } = options.unwrap_or_default();
        let profile = match profile {
            Some(profile) => profile.parse::<Profile>().map_err(|e| Error::from_reason(e.to_string()))?,
            None => Profile::Immich,
        };
        let never_build = match build.as_deref().unwrap_or("ifStale") {
            "never" => true,
            "ifStale" => false,
            _ => return Err(reason("unknown build policy")),
        };
        let mut on_device = BuildOnDevice {
            never_build,
            portable: true,
            ..Default::default()
        };
        if let Some(threads) = threads {
            if !(1.0..=f64::from(u32::MAX)).contains(&threads) || threads.fract() != 0.0 {
                return Err(Error::from_reason("Invalid threads"));
            }
            on_device.threads = threads as usize;
        }
        if let Some(mem_mb) = build_memory_mb {
            on_device.mem_mb = usize::try_from(parse::<u64>(mem_mb)?).map_err(reason)?;
        }
        let data = self.data()?;
        let index_dir = index_dir.map(PathBuf::from);
        let (deferred, promise) = env.create_deferred()?;
        let admitted = data.clone();
        worker::dispatch(
            move || {
                // The dispatch thread is the open's own, and build threads inherit its priority.
                if background == Some(true) {
                    worker::background_priority()?;
                }
                let (search, origin) = ProfileSearch::open(&data.index, index_dir.as_deref(), profile, &on_device).map_err(reason)?;
                *data.search.write().unwrap() = Some(Arc::new(search));
                Ok(if origin == Origin::Current { "current" } else { "built" })
            },
            move |opened| {
                deferred.resolve(move |_| {
                    drop(admitted);
                    opened
                })
            },
        );
        Ok(promise)
    }

    /// Place search on the libuv worker pool, once `openPlaceSearch` resolved. Resolves to a JSON
    /// array of { name, latitude, longitude, admin1name, admin2name, country, country_code, type },
    /// best first, at most `limit` of them (1 to 50, 20 without one; another limit rejects). In
    /// the full profile each result is Nominatim's jsonv2 answer and its kind, 10 without a limit.
    #[napi(ts_return_type = "Promise<string>")]
    pub fn search_places(&self, query: String, limit: Option<u32>, options: Option<SearchPlacesOptions>) -> Result<AsyncTask<SearchTask>> {
        let data = self.data()?;
        let search = data
            .search
            .read()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::from_reason("Place search is not open"))?;
        let request = options.unwrap_or_default().into_request(query, limit, search.profile())?;
        Ok(AsyncTask::new(SearchTask {
            search,
            request,
            _data: data,
        }))
    }
}

/// A file a transport unit is to decode to: its name in the dataset dir and its sha256, as the
/// build's configurations.json gives them (`files[path].sha256` of each path the unit's `files`
/// list).
#[cfg_attr(feature = "native-core", napi(object, namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi(object))]
pub struct TransportFile {
    pub name: String,
    pub sha256: String,
}

/// How many chunks a decoder holds before a write waits for it.
const QUEUED_CHUNKS: usize = 8;

/// A transport unit's decode into a dataset dir, fed the unit (the .tt.zst as published) chunk
/// by chunk as it downloads: `write` each chunk, awaiting each before the next, then `finish`.
/// It decodes on a thread of its own, holding a few chunks, the zstd window and one chunk of the
/// unit's columns, and writes the files in a dir of its own in the dataset dir; once the whole
/// unit decoded and every file is of its sha256, it moves them all into place and `finish`
/// resolves. On unix a decoder takes the dir's install lock before it starts and again before it
/// moves its files in, each time first finishing what decoders killed in the dir left, so that
/// decoders move their files in one at a time and one killed part way is finished before any
/// later one moves its files in; meanwhile it decodes as others do. Finishing one killed while it
/// moved its files in puts back each file it replaced, but a file it moved in that replaced none
/// stays, complete and of its sha256: the dir then holds some of that unit's files without the
/// rest, until the unit is decoded into it again or those files are removed. A unit that fails
/// (cut short, refused, a file of another sha256, one that can't go in place, a killed decoder's
/// dir that can't be finished and would put a file back over one of its files) leaves the dir as
/// it was once those were finished; a download that broke off should still `finish`, which then
/// rejects.
/// Decoders of one unit into a dir at once on one machine each put complete files in place, the
/// later's standing. On a file system without locks decoders take none, and finish nothing; a
/// dir that several machines share (NFS, SMB) is to be decoded into from one at a time
/// (transport::decode_into_dir).
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi)]
pub struct TransportDecoder {
    /// The channel to the decode, here between writes; a write holds it until it settles.
    sender: Arc<Mutex<Option<SyncSender<Vec<u8>>>>>,
    finished: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    decode: Mutex<Option<DecodeThread>>,
    /// Why the decode stopped, set before its channel closes.
    failed: Arc<OnceLock<String>>,
}

/// Starts the decode of a transport unit into `dir`, an existing dir, which must decode to
/// `files`: each by its name and sha256, in any order.
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi)]
pub fn create_transport_decoder(dir: String, files: Vec<TransportFile>) -> Result<TransportDecoder> {
    let dir = PathBuf::from(dir);
    if !dir.is_dir() {
        return Err(Error::from_reason(format!("{} is no directory", dir.display())));
    }
    let expect: Vec<Expected> = files
        .into_iter()
        .map(|f| Expected {
            name: f.name,
            sha256: f.sha256.to_ascii_lowercase(),
            size: None,
        })
        .collect();
    let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(QUEUED_CHUNKS);
    let failed = Arc::new(OnceLock::new());
    let failure = failed.clone();
    let cancelled = Arc::new(AtomicBool::new(false));
    let stopping = cancelled.clone();
    let decode = worker::start(move || {
        let mut unit = CancelReader {
            reader: ChunkReader::new(rx),
            cancelled: stopping,
        };
        let decoded = worker::guarded(|| {
            transport::decode_into_dir(&mut unit, &dir, Some(&expect))
                .map(|(_, members)| members.into_iter().map(|m| m.name).collect())
                .map_err(reason)
        })
        .map_err(|e| e.reason.clone());
        if let Err(e) = &decoded {
            let _ = failure.set(e.clone());
        }
        // The channel closes only now, so a write it fails tells why.
        drop(unit);
        decoded
    })?;
    Ok(TransportDecoder {
        sender: Arc::new(Mutex::new(Some(tx))),
        finished: Arc::default(),
        cancelled,
        decode: Mutex::new(Some(decode)),
        failed,
    })
}

struct CancelReader {
    reader: ChunkReader<Vec<u8>>,
    cancelled: Arc<AtomicBool>,
}
impl std::io::Read for CancelReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.reader.read(buf)?;
        if self.cancelled.load(Ordering::Acquire) {
            return Err(std::io::Error::other("decode cancelled"));
        }
        Ok(n)
    }
}
impl Drop for TransportDecoder {
    fn drop(&mut self) {
        if !self.finished.load(Ordering::Acquire) {
            self.cancelled.store(true, Ordering::Release);
        }
    }
}
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi)]
impl TransportDecoder {
    #[napi(ts_return_type = "Promise<void>")]
    pub fn write<'a>(&self, env: &'a Env, chunk: Buffer) -> Result<Object<'a>> {
        // napi4 callers that reject synchronously must never create an unsettled deferred.
        let mut sender = self.ready_sender()?;
        let (deferred, promise) = env.create_deferred()?;
        let tx = sender.take().unwrap();
        drop(sender);
        let slot = self.sender.clone();
        let failed = self.failed.clone();
        let finished = self.finished.clone();
        let complete = move |tx, sent: Result<bool>| {
            deferred.resolve(move |_| {
                if !finished.load(Ordering::Acquire) {
                    *slot.lock().unwrap() = Some(tx);
                }
                if sent? {
                    Ok(())
                } else {
                    Err(reason(failed.get().map_or("decode stopped", String::as_str)))
                }
            })
        };
        match tx.try_send(chunk.to_vec()) {
            Ok(()) => complete(tx, Ok(true)),
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => complete(tx, Ok(false)),
            Err(std::sync::mpsc::TrySendError::Full(chunk)) => {
                let writer = tx.clone();
                worker::dispatch(move || Ok(writer.send(chunk).is_ok()), move |sent| complete(tx, sent));
            }
        }
        Ok(promise)
    }

    #[napi(ts_return_type = "Promise<string[]>")]
    pub fn finish<'a>(&self, env: &'a Env) -> Result<Object<'a>> {
        drop(self.ready_sender()?.take());
        self.finished.store(true, Ordering::Release);
        let decode = self.decode.lock().unwrap().take().unwrap();
        background(env, move || decode.join().map_err(|_| reason("decoder panicked"))?.map_err(reason))
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn cancel<'a>(&self, env: &'a Env) -> Result<Object<'a>> {
        if self.finished.swap(true, Ordering::AcqRel) {
            return Err(reason("the decoder is finished"));
        }
        self.cancelled.store(true, Ordering::Release);
        drop(self.sender.lock().unwrap().take());
        let decode = self.decode.lock().unwrap().take().unwrap();
        background(env, move || {
            let _ = decode.join().map_err(|_| reason("decoder panicked"))?;
            Ok(())
        })
    }

    fn ready_sender(&self) -> Result<MutexGuard<'_, Option<SyncSender<Vec<u8>>>>> {
        if self.finished.load(Ordering::SeqCst) {
            return Err(Error::from_reason("The decoder is finished"));
        }
        let sender = self.sender.lock().unwrap();
        if sender.is_none() {
            return Err(reason("A write is still running: await each write before the next"));
        }
        Ok(sender)
    }
}

#[cfg_attr(
    feature = "native-core",
    napi(
        namespace = "geocoder",
        ts_args_type = "manifest: Manifest, selection: Selection, shippedSearch: boolean",
        ts_return_type = "SelectionFiles"
    )
)]
#[cfg_attr(
    not(feature = "native-core"),
    napi(
        ts_args_type = "manifest: Manifest, selection: Selection, shippedSearch: boolean",
        ts_return_type = "SelectionFiles"
    )
)]
pub fn resolve_files(manifest: Input, selection: Input, shipped_search: bool) -> Result<Value> {
    value(
        parse::<resolve::Manifest>(manifest)?
            .resolve(&parse(selection)?, shipped_search)
            .map_err(reason)?,
    )
}

#[cfg_attr(feature = "native-core", napi(namespace = "geocoder", ts_args_type = "manifest: Manifest, preset: string, overrides: Partial<Selection>, audience: 'immich' | 'host'", ts_return_type = "Selection"))]
#[cfg_attr(not(feature = "native-core"), napi(ts_args_type = "manifest: Manifest, preset: string, overrides: Partial<Selection>, audience: 'immich' | 'host'", ts_return_type = "Selection"))]
pub fn resolve_selection(manifest: Input, preset: String, overrides: Input, audience: Input) -> Result<Value> {
    let catalog: selection::Catalog = parse(manifest)?;
    value(catalog.resolve(&preset, &parse(overrides)?, parse(audience)?).map_err(reason)?)
}

/// Planner inputs for the effective selection, or null for a legacy or incomplete catalog.
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder", ts_args_type = "manifest: Manifest, selection: Selection", ts_return_type = "{ searchBytes: number; searchScratch: number } | null"))]
#[cfg_attr(not(feature = "native-core"), napi(ts_args_type = "manifest: Manifest, selection: Selection", ts_return_type = "{ searchBytes: number; searchScratch: number } | null"))]
pub fn search_budget(manifest: Input, selection: Input) -> Result<Value> {
    value(parse::<selection::SearchBudgets>(manifest)?.for_selection(&parse(selection)?))
}

/// Compare the preset and all effective axes. Offline, compare the preset and the explicit overrides.
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder", ts_args_type = "stamp: Stamp, manifest: Manifest | null, preset: string, overrides: Partial<Selection>"))]
#[cfg_attr(not(feature = "native-core"), napi(ts_args_type = "stamp: Stamp, manifest: Manifest | null, preset: string, overrides: Partial<Selection>"))]
pub fn stamp_matches(stamp: Input, manifest: Input, preset: String, overrides: Input) -> Result<bool> {
    let catalog: Option<selection::Catalog> = parse(manifest)?;
    Ok(selection::stamp_matches(&parse(stamp)?, catalog.as_ref(), &preset, &parse(overrides)?))
}

/// Dataset byte counts (including computed totals) are JavaScript numbers in the inclusive
/// integer range from zero through 2^53.
#[cfg_attr(
    feature = "native-core",
    napi(namespace = "geocoder", ts_args_type = "request: PlanRequest", ts_return_type = "UpdatePlan")
)]
#[cfg_attr(
    not(feature = "native-core"),
    napi(ts_args_type = "request: PlanRequest", ts_return_type = "UpdatePlan")
)]
pub fn plan_update(input: Input) -> Result<Value> {
    value(plan::plan(&parse(input)?).map_err(reason)?)
}

/// Run from the nightly dataset job under the dataset locks. Re-hashes the serving generation
/// at background priority. Mark the serving name bad and install the full target with a new
/// name when the result is fresh with reason "integrity". A rejected audit is retryable.
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder", ts_args_type = "serving: string, request: PlanRequest", ts_return_type = "Promise<UpdatePlan>"))]
#[cfg_attr(not(feature = "native-core"), napi(ts_args_type = "serving: string, request: PlanRequest", ts_return_type = "Promise<UpdatePlan>"))]
pub fn plan_daily_update(env: &Env, serving: String, request: Input) -> Result<Object<'_>> {
    background(env, move || {
        worker::background_priority()?;
        value(plan::daily(&parse(request)?, Path::new(&serving)).map_err(reason)?)
    })
}

#[cfg_attr(
    feature = "native-core",
    napi(namespace = "geocoder", ts_args_type = "answer: ReverseAnswer", ts_return_type = "LocationLine")
)]
#[cfg_attr(
    not(feature = "native-core"),
    napi(ts_args_type = "answer: ReverseAnswer", ts_return_type = "LocationLine")
)]
pub fn immich_line(answer: Input) -> Result<Value> {
    value(location::immich_line(&answer.normalized()?).map_err(reason)?)
}

#[cfg_attr(feature = "native-core", napi(object, namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi(object))]
pub struct PatchOptions {
    pub threads: bool,
    pub scratch: String,
}

/// Run once per child with an absent or empty output directory. Capture stderr for codec diagnostics.
/// After reaping a killed child, sweep sibling .geocoder-patch-output-* directories and
/// scratch/geocoder-patch-* under the dataset writer lock.
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi)]
pub fn apply_patch(old_dir: String, patch_file: String, out_dir: String, options: PatchOptions) -> Result<()> {
    patch::apply(
        Path::new(&old_dir),
        Path::new(&patch_file),
        Path::new(&out_dir),
        options.threads,
        Path::new(&options.scratch),
    )
    .map_err(reason)
}

#[cfg_attr(
    feature = "native-core",
    napi(
        namespace = "geocoder",
        ts_args_type = "source: string, staging: string, files: SelectionFiles",
        ts_return_type = "Promise<void>"
    )
)]
#[cfg_attr(
    not(feature = "native-core"),
    napi(
        ts_args_type = "source: string, staging: string, files: SelectionFiles",
        ts_return_type = "Promise<void>"
    )
)]
pub fn assemble(env: &Env, source: String, target: String, files: Input) -> Result<Object<'_>> {
    background(env, move || {
        stage::assemble(Path::new(&source), Path::new(&target), &parse(files)?).map_err(reason)
    })
}
#[cfg_attr(feature = "native-core", napi(namespace = "geocoder", ts_return_type = "Promise<void>"))]
#[cfg_attr(not(feature = "native-core"), napi(ts_return_type = "Promise<void>"))]
pub fn prepare_patch_base(env: &Env, generation: String, target: String) -> Result<Object<'_>> {
    background(env, move || {
        stage::patch_base(Path::new(&generation), Path::new(&target)).map_err(reason)
    })
}
#[cfg_attr(
    feature = "native-core",
    napi(
        namespace = "geocoder",
        ts_args_type = "dir: string, files: SelectionFiles",
        ts_return_type = "Promise<Record<string, string>>"
    )
)]
#[cfg_attr(
    not(feature = "native-core"),
    napi(
        ts_args_type = "dir: string, files: SelectionFiles",
        ts_return_type = "Promise<Record<string, string>>"
    )
)]
pub fn verify_files(env: &Env, dir: String, files: Input) -> Result<Object<'_>> {
    background(env, move || value(verify::verify(Path::new(&dir), &parse(files)?).map_err(reason)?))
}

#[cfg_attr(feature = "native-core", napi(object, namespace = "geocoder"))]
#[cfg_attr(not(feature = "native-core"), napi(object))]
pub struct SmokePoints {
    pub land_lat: f64,
    pub land_lon: f64,
    pub ocean_lat: f64,
    pub ocean_lon: f64,
    pub query: String,
}
fn smoke(dir: &Path, files: &verify::VerifiedFiles, points: &SmokePoints) -> Result<()> {
    let valid = |lat, lon| (-90.0..=90.0).contains(&lat) && (-180.0..=180.0).contains(&lon);
    if !valid(points.land_lat, points.land_lon) || !valid(points.ocean_lat, points.ocean_lon) || points.query.trim().is_empty() {
        return Err(reason("invalid smoke points or search query"));
    }
    let geo = Geocoder::load(dir.to_str().ok_or_else(|| reason("invalid dataset path"))?.into())?;
    let index = &geo.data()?.index;
    let lookup = |lat, lon| serde_json::from_str::<Value>(&index.query_json(lat, lon)).map_err(reason);
    if !lookup(points.land_lat, points.land_lon)?["address"]["country"].is_string()
        || !lookup(points.ocean_lat, points.ocean_lon)?["address"]["country"].is_null()
    {
        return Err(reason("land or ocean reverse smoke lookup failed"));
    }
    let (search, _) = ProfileSearch::open(
        index,
        None,
        Profile::Immich,
        &BuildOnDevice {
            verified: Some(files),
            never_build: true,
            ..Default::default()
        },
    )
    .map_err(reason)?;
    let result = search
        .search_json(&SearchRequest::new(points.query.clone(), Profile::Immich))
        .map_err(reason)?;
    if serde_json::from_str::<Vec<Value>>(&result).map_err(reason)?.is_empty() {
        return Err(reason("empty search smoke lookup"));
    }
    Ok(())
}

/// Hold the database dataset lock and root directory flock through publication.
/// Use a unique name for each publication and reuse it only to retry that publication.
/// A mismatched non-current destination is replaced during recovery. Supply the names
/// retained for lagging workers until cleanup has confirmed their release.
#[allow(clippy::too_many_arguments)] // Env supplies the JS promise and is absent from the public signature.
#[cfg_attr(
    feature = "native-core",
    napi(
        namespace = "geocoder",
        ts_args_type = "root: string, staging: string, name: string, stamp: Stamp, manifest: Manifest, shippedSearch: boolean, smoke: SmokePoints, retainedNames: string[]",
        ts_return_type = "Promise<void>"
    )
)]
#[cfg_attr(
    not(feature = "native-core"),
    napi(
        ts_args_type = "root: string, staging: string, name: string, stamp: Stamp, manifest: Manifest, shippedSearch: boolean, smoke: SmokePoints, retainedNames: string[]",
        ts_return_type = "Promise<void>"
    )
)]
pub fn publish(
    env: &Env,
    root: String,
    staging: String,
    name: String,
    stamp: Input,
    manifest: Input,
    shipped_search: bool,
    points: SmokePoints,
    retained_names: Vec<String>,
) -> Result<Object<'_>> {
    background(env, move || {
        verify::publish(
            Path::new(&root),
            Path::new(&staging),
            &name,
            &parse(stamp)?,
            &parse(manifest)?,
            shipped_search,
            &retained_names,
            |dir, files| smoke(dir, files, &points).map_err(std::io::Error::other),
        )
        .map_err(reason)
    })
}
