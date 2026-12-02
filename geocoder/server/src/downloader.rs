// Region downloader: resolves the file list for a configuration via
// configurations.json, fetches each file from Tigris as published (its .zst,
// or the transport unit that holds it, once for all its files), decompresses
// or decodes it, verifies each file's sha256 against the manifest, and
// writes atomically.
//
// Used by the on-demand download path: when a request lands on a
// continent we don't have, the request handler triggers this and
// awaits completion before serving the geocode result.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use query_server::{lower_hex, take_download_lock, LockFor, BUILD_STAMP, DOWNLOAD_LOCK, FILE_LEDGER};
use query_server::transport::{self, ChunkReader, Expected, TRANSPORT_VERSION};
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub enum DownloadError {
    Http(String),
    Io(String),
    HashMismatch { path: String, expected: String, got: String },
    NotInManifest(String),
    Decompress(String),
    UnknownRegion(String),
    /// The selection names a value on `axis` (mode, quality, poi_tier, water or
    /// names) that the build has no component for; `offered` lists those it
    /// has.
    NotOffered { axis: &'static str, value: String, offered: Vec<String> },
    /// A constraint of the build rules the selection out: its id and why.
    RuledOut { constraint: String, message: String },
    /// The manifest names a component (as a parent or a variant) that it
    /// doesn't define.
    MissingComponent(String),
    /// A component of the manifest puts its files in a `dir` that is not
    /// one plain name: the component and the dir.
    BadDir { component: String, dir: String },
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
            DownloadError::HashMismatch { path, expected, got } => {
                write!(f, "sha256 mismatch on {}: expected {}, got {}", path, expected, got)
            }
            DownloadError::NotInManifest(p) => write!(f, "file not in manifest: {}", p),
            DownloadError::Decompress(s) => write!(f, "zstd decompress: {}", s),
            DownloadError::UnknownRegion(r) => write!(f, "unknown region: {}", r),
            DownloadError::NotOffered { axis, value, offered } => {
                let offered = if offered.is_empty() { "(none)".to_string() } else { offered.join(", ") };
                write!(f, "this build has no {axis} \"{value}\"; it offers {axis}: {offered}")
            }
            DownloadError::RuledOut { constraint, message } => {
                write!(f, "this build's constraint {constraint} rules the selection out: {message}")
            }
            DownloadError::MissingComponent(id) => {
                write!(f, "the manifest names component \"{id}\" but does not define it")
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

#[derive(Deserialize, Debug, Clone)]
pub struct BuildMeta {
    pub date: String,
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
        let has = |values: &BTreeMap<String, String>| values.iter().all(|(axis, value)| sel.axis(axis) == Some(value.as_str()));
        has(&self.when) && !has(&self.requires)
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

#[derive(Deserialize, Debug, Clone)]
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
        self.components.keys().filter_map(|id| id.strip_prefix(&prefix)).map(str::to_string).collect()
    }
}

/// Fails, naming the value and those the build offers, unless the build has
/// a component for each of `sel`'s mode, quality, poi_tier, water and names. The
/// region isn't checked: the manifest's files table holds it.
pub fn check_selection(cfg: &Configurations, sel: &RegionSelection) -> Result<(), DownloadError> {
    for axis in COMPONENT_AXES {
        let value = sel.axis(axis).unwrap_or_default();
        if !cfg.components.contains_key(&format!("{axis}.{value}")) {
            return Err(DownloadError::NotOffered { axis, value: value.to_string(), offered: cfg.offered(axis) });
        }
    }
    Ok(())
}

/// Per-region selection passed in by the configuration endpoint. The
/// mode/quality/poi_tier/water/names strings have to match component IDs in
/// configurations.components (e.g. "simplified", "major").
#[derive(Debug, Clone, PartialEq, Eq)]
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

    fn matches(&self, when: &BTreeMap<String, String>) -> bool {
        when.iter().all(|(axis, value)| self.axis(axis) == Some(value.as_str()))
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
        self.dest.get(path).map_or_else(|| basename(path), String::as_str)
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
    let Some(dir) = c.dir.as_deref() else { return Ok(None) };
    let plain = !dir.is_empty() && !dir.starts_with('.') && !dir.contains(['/', '\\']);
    if !plain {
        return Err(DownloadError::BadDir { component: id.to_string(), dir: dir.to_string() });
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
    let Some(open) = template.find('{') else { return template == path };
    let Some(close) = template[open..].find('}').map(|i| open + i) else { return template == path };
    let Some(rest) = path.strip_prefix(&template[..open]) else { return false };
    let run = rest.find('/').unwrap_or(rest.len());
    (0..=run).filter(|&i| rest.is_char_boundary(i)).any(|i| of_template(&template[close + 1..], &rest[i..]))
}

/// The places in a region dir of the build's files, by name: each file's in
/// the sub-dir of each component listing it that has a `dir`
/// (`water/water_meta.json`), in the region dir itself for each that has none
/// and for a file no component lists (a place search index's). With those,
/// the places of the files the components with a `dir` list for `sel`, in
/// the manifest or not.
fn build_names(cfg: &Configurations, sel: &RegionSelection) -> Result<BTreeSet<String>, DownloadError> {
    let mut names = BTreeSet::new();
    for path in cfg.files.keys() {
        let name = basename(path);
        let mut listed = false;
        for (id, c) in &cfg.components {
            let lists = |t: &String| (basename(t).contains('{') || basename(t) == name) && of_template(t, path);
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
fn sub_dirs(cfg: &Configurations) -> Result<BTreeSet<&str>, DownloadError> {
    let mut dirs = BTreeSet::new();
    for (id, c) in &cfg.components {
        dirs.extend(dir_of_component(id, c)?);
    }
    Ok(dirs)
}

/// The files of `sel`, or an error when it names a value the build has no
/// component for or the manifest names a component it lacks: skipping one
/// would leave a set that can never load.
pub fn resolve_files(cfg: &Configurations, sel: &RegionSelection) -> Result<ResolvedFiles, DownloadError> {
    check_selection(cfg, sel)?;
    let mut files = Vec::new();
    let mut optional = HashSet::new();
    let mut replaced = HashSet::new();
    let mut dest = BTreeMap::new();

    #[allow(clippy::too_many_arguments)]
    fn visit(
        cfg: &Configurations, sel: &RegionSelection, id: &str,
        seen: &mut HashSet<String>, files: &mut Vec<String>,
        optional: &mut HashSet<String>, replaced: &mut HashSet<String>,
        dest: &mut BTreeMap<String, String>,
    ) -> Result<(), DownloadError> {
        if !seen.insert(id.to_string()) { return Ok(()); }
        let c = cfg.components.get(id).ok_or_else(|| DownloadError::MissingComponent(id.to_string()))?;
        if let Some(parent) = c.extends.as_deref() {
            visit(cfg, sel, parent, seen, files, optional, replaced, dest)?;
        }
        for (f, is_optional) in c.files.iter().map(|f| (f, false)).chain(c.optional_files.iter().map(|f| (f, true))) {
            let path = substitute(f, sel);
            if let Some(dir) = dir_of_component(id, c)? {
                dest.entry(path.clone()).or_insert_with(|| format!("{dir}/{}", basename(&path)));
            }
            if is_optional {
                optional.insert(path.clone());
            }
            files.push(path);
        }
        for r in &c.replaces { replaced.insert(substitute(r, sel)); }
        if let Some(v) = c.variants.iter().find(|v| sel.matches(&v.when)) {
            visit(cfg, sel, &v.component, seen, files, optional, replaced, dest)?;
        }
        Ok(())
    }

    for axis in COMPONENT_AXES {
        let id = format!("{axis}.{}", sel.axis(axis).unwrap_or_default());
        visit(cfg, sel, &id, &mut HashSet::new(), &mut files, &mut optional, &mut replaced, &mut dest)?;
    }

    let paths: Vec<String> = files.into_iter()
        .filter(|f| !replaced.contains(f))
        .collect::<BTreeSet<_>>() // dedup + stable order
        .into_iter()
        .collect();
    optional.retain(|p| paths.contains(p));
    dest.retain(|p, _| paths.binary_search(p).is_ok());
    Ok(ResolvedFiles { paths, optional, dest })
}

// --- Download a single file -------------------------------------------------

/// Feeds the body of `resp` to a blocking decoder through `tx`, chunk by
/// chunk; stops early when the decoder has gone (its error tells why). The
/// body's read error, if any.
async fn send_body(resp: reqwest::Response, tx: &std::sync::mpsc::SyncSender<bytes::Bytes>, url: &str) -> Option<DownloadError> {
    use futures_util::StreamExt;
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(b) => {
                if tx.send(b).is_err() {
                    return None; // writer died — its error surfaces below
                }
            }
            Err(e) => return Some(DownloadError::Http(format!("{}: read body: {}", url, e))),
        }
    }
    None
}

pub async fn get(client: &reqwest::Client, url: &str) -> Result<reqwest::Response, DownloadError> {
    let resp = client.get(url).send().await
        .map_err(|e| DownloadError::Http(format!("{}: {}", url, e)))?;
    if !resp.status().is_success() {
        return Err(DownloadError::Http(format!("{}: HTTP {}", url, resp.status())));
    }
    Ok(resp)
}

/// The error of a client that can't be built (a host without CA
/// certificates, whose loading builds it), naming why down its sources.
pub fn client_error(e: reqwest::Error) -> DownloadError {
    let mut why = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(s) = source {
        why += &format!(": {s}");
        source = s.source();
    }
    DownloadError::Http(format!("building the client: {why}"))
}

/// Fetch `{base_url}/builds/{date}/{path}.zst`, a file published as its own
/// .zst, decompress, verify its size against `expected.size_raw` (no byte
/// past it is written) and its sha256 against `expected.sha256`, write
/// atomically to `dest`: as `tmp`, a file beside it which no other download
/// writes (a region download's, in the FETCH_DIR beside it; the portal
/// sync's, a name of its own), renamed over it once its bytes are checked.
/// A download that fails removes it; one whose file can't go into place and
/// can't remove it either fails with Leftover.
pub async fn download_file(
    client: &reqwest::Client,
    base_url: &str,
    date: &str,
    path: &str,
    expected: &FileEntry,
    dest: &Path,
    tmp: &Path,
) -> Result<(), DownloadError> {
    let url = format!("{}/builds/{}/{}.zst", base_url.trim_end_matches('/'), date, path);
    let resp = get(client, &url).await?;
    // Stream: HTTP chunks → zstd streaming decoder → sha256 + tmp file.
    // The old path buffered the whole compressed body AND the whole
    // decompressed output in RAM (multi-GiB peaks on planet addr_* files),
    // which OOMs a memory-constrained deployment. Peak RAM is now a few
    // network chunks plus the zstd window, regardless of file size.
    // Decode + hash + write run on a blocking thread fed through a
    // bounded channel so the async executor never blocks on disk I/O.
    let tmp = tmp.to_path_buf();

    let (tx, rx) = std::sync::mpsc::sync_channel::<bytes::Bytes>(8);
    let tmp_for_writer = tmp.clone();
    let path_owned = path.to_string();
    let size = expected.size_raw;
    let writer = tokio::task::spawn_blocking(move || {
        decode_hash_write(rx, &tmp_for_writer, &path_owned, size)
    });

    let stream_err = send_body(resp, &tx, &url).await;
    drop(tx);
    let writer_result = writer.await
        .map_err(|e| DownloadError::Io(format!("writer task: {}", e)));
    let got = match (stream_err, writer_result) {
        (Some(e), _) | (None, Err(e)) | (None, Ok(Err(e))) => {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        (None, Ok(Ok(hash))) => hash,
    };

    if got != expected.sha256 {
        let _ = std::fs::remove_file(&tmp);
        return Err(DownloadError::HashMismatch {
            path: path.to_string(),
            expected: expected.sha256.clone(),
            got,
        });
    }

    if let Err(e) = tokio::fs::rename(&tmp, dest).await {
        // The file that didn't go into place goes: a try again writes a
        // temporary file of its own.
        let failed = format!("rename {}→{}: {}", tmp.display(), dest.display(), e);
        return Err(match tokio::fs::remove_file(&tmp).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                DownloadError::Leftover(format!("{failed}, and remove {}: {e}", tmp.display()))
            }
            _ => DownloadError::Io(failed),
        });
    }
    Ok(())
}

/// The dir in the region dir, and in each of its sub-dirs, that a fetch of
/// a file there writes it in by its name (download_file), until it is
/// renamed into place: the downloader's own, which holds FETCH_MARK from
/// when it is made (make_fetch_dir). A download that changes the dir
/// removes it with all it holds once it has made the ledger and removed the
/// stamp, before its first fetch, and again once its last fetch is in; what
/// else is at its place fails the download before it changes anything
/// (own_fetch_dir). Beside its file, on the file system of the dir its file
/// goes in.
const FETCH_DIR: &str = ".fetching";

/// The file a download puts in each FETCH_DIR as it makes it, before a fetch
/// writes there, holding FETCH_MARK_TEXT: a fetch dir whose mark holds that
/// is the downloader's, and so is an empty one, or one holding nothing but
/// its mark with the start of that in it (made by a download killed before
/// its mark was all in).
const FETCH_MARK: &str = ".downloader";

/// What a download writes in the FETCH_MARK of each FETCH_DIR it makes.
const FETCH_MARK_TEXT: &str = "the geocoder downloader's fetch dir: a download removes it with all it holds\n";

/// Makes the FETCH_DIR `path`, its FETCH_MARK in it, where it isn't there;
/// one there was made by an earlier fetch of the download, which removed
/// those there before its first fetch.
async fn make_fetch_dir(path: &Path) -> Result<(), DownloadError> {
    match tokio::fs::create_dir(path).await {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(DownloadError::Io(format!("mkdir {}: {}", path.display(), e))),
        Ok(()) => {
            let mark = path.join(FETCH_MARK);
            tokio::fs::write(&mark, FETCH_MARK_TEXT).await
                .map_err(|e| DownloadError::Io(format!("write {}: {}", mark.display(), e)))
        }
    }
}

/// Fails, naming `path`, a FETCH_DIR's place, where what is there is none of
/// the downloader's to remove with all it holds: a file or a link, or a dir
/// holding files but no FETCH_MARK of the downloader's text (an operator's
/// notes, say, beside a file of their own by the mark's name). A dir whose
/// mark holds FETCH_MARK_TEXT is the downloader's, and so is one holding
/// nothing, or nothing but its mark with the start of that text in it (a
/// download killed as it wrote the mark, before any fetch), or none. The
/// mark is read to a byte past the text, not whole.
async fn own_fetch_dir(path: &Path) -> Result<(), DownloadError> {
    if fetch_dir_is_ours(path).await? {
        return Ok(());
    }
    Err(DownloadError::Io(format!("{} is none of the downloader's, whose fetch dir holds a {} of the downloader's own text, or nothing: a download removes nothing there", path.display(), FETCH_MARK)))
}

/// Whether what is at `path`, a FETCH_DIR's place, is the downloader's to
/// remove with all it holds (own_fetch_dir), or nothing; an error where that
/// can't be told, as a stat or a read fails.
async fn fetch_dir_is_ours(path: &Path) -> Result<bool, DownloadError> {
    use tokio::io::AsyncReadExt;
    let io = |what: &str, at: &Path, e: std::io::Error| DownloadError::Io(format!("{} {}: {}", what, at.display(), e));
    let mark = path.join(FETCH_MARK);
    let ours = match tokio::fs::symlink_metadata(path).await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => return Err(io("stat", path, e)),
        Ok(m) if !m.is_dir() => false,
        Ok(_) => match tokio::fs::symlink_metadata(&mark).await {
            Ok(m) if m.is_file() => {
                let mut text = Vec::new();
                let file = tokio::fs::File::open(&mark).await.map_err(|e| io("open", &mark, e))?;
                file.take(FETCH_MARK_TEXT.len() as u64 + 1).read_to_end(&mut text).await.map_err(|e| io("read", &mark, e))?;
                text == FETCH_MARK_TEXT.as_bytes()
                    || (FETCH_MARK_TEXT.as_bytes().starts_with(&text) && !holds_more_than(path, 1).await.map_err(|e| io("read", path, e))?)
            }
            Ok(_) => false,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => !holds_more_than(path, 0).await.map_err(|e| io("read", path, e))?,
            Err(e) => return Err(io("stat", &mark, e)),
        },
    };
    Ok(ours)
}

/// Whether the dir `path` holds more than `n` entries, reading no further.
async fn holds_more_than(path: &Path, n: usize) -> std::io::Result<bool> {
    let mut entries = tokio::fs::read_dir(path).await?;
    for _ in 0..=n {
        if entries.next_entry().await?.is_none() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Removes the fetch dir at `path` (FETCH_DIR, one own_fetch_dir took for
/// the downloader's), where anything is there, with all it holds: its
/// FETCH_MARK last, then the dir, so that a kill part way leaves the mark
/// beside what is left, a dir own_fetch_dir takes for the downloader's again.
/// A link goes, not what it points at.
async fn clear(path: &Path) -> Result<(), DownloadError> {
    let io = |at: &Path, e: std::io::Error| DownloadError::Io(format!("remove {}: {}", at.display(), e));
    let remove = |at: std::path::PathBuf| async move {
        let gone = match tokio::fs::symlink_metadata(&at).await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => Err(e),
            Ok(m) if m.is_dir() => tokio::fs::remove_dir_all(&at).await,
            Ok(_) => tokio::fs::remove_file(&at).await,
        };
        gone.map_err(|e| io(&at, e))
    };
    match tokio::fs::symlink_metadata(path).await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(io(path, e)),
        Ok(m) if !m.is_dir() => return remove(path.to_path_buf()).await,
        Ok(_) => {}
    }
    let mut entries = tokio::fs::read_dir(path).await.map_err(|e| io(path, e))?;
    let mut held = Vec::new();
    while let Some(e) = entries.next_entry().await.map_err(|e| io(path, e))? {
        if e.file_name() != FETCH_MARK {
            held.push(e.path());
        }
    }
    held.push(path.join(FETCH_MARK));
    #[cfg(test)]
    let mut removed = 0;
    for at in held {
        remove(at).await?;
        #[cfg(test)]
        {
            removed += 1;
            if STOP_ONCE_CLEARED.get() == Some(removed) {
                STOP_ONCE_CLEARED.set(None);
                return Err(DownloadError::Io(format!("stopped once {removed} of what {} holds went", path.display())));
            }
        }
    }
    tokio::fs::remove_dir(path).await.map_err(|e| io(path, e))
}

/// Blocking half of the streaming download: consume compressed chunks
/// from `rx`, zstd-decode them, write the decompressed bytes to `tmp`, a
/// file it makes new there (writing nothing through a link at the name),
/// and hash them incrementally. Returns the sha256 hex of the
/// decompressed content. RAM use is bounded by the channel depth plus
/// the zstd window regardless of file size, and the disk's by `size`, the
/// file's bytes: a byte past it fails the decode before it is written, and
/// a file that ends short of it fails at its end.
fn decode_hash_write(
    rx: std::sync::mpsc::Receiver<bytes::Bytes>,
    tmp: &Path,
    label: &str,
    size: u64,
) -> Result<String, DownloadError> {
    use std::io::Write;
    struct HashWriter {
        file: std::io::BufWriter<std::fs::File>,
        hasher: Sha256,
        written: u64,
        size: u64,
        past: bool,
    }
    impl std::io::Write for HashWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if buf.len() as u64 > self.size - self.written {
                self.past = true;
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "past the file's size"));
            }
            self.hasher.update(buf);
            self.file.write_all(buf)?;
            self.written += buf.len() as u64;
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.file.flush()
        }
    }
    // A file of its own: what is at the temp name (a killed fetch's file, or
    // a link, which goes without its file) is removed, not opened.
    match std::fs::remove_file(tmp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(DownloadError::Io(format!("remove {}: {}", tmp.display(), e)));
        }
        _ => {}
    }
    let file = std::fs::File::options().write(true).create_new(true).open(tmp)
        .map_err(|e| DownloadError::Io(format!("create {}: {}", tmp.display(), e)))?;
    let hw = HashWriter { file: std::io::BufWriter::new(file), hasher: Sha256::new(), written: 0, size, past: false };
    let mut dec = zstd::stream::write::Decoder::new(hw)
        .map_err(|e| DownloadError::Decompress(format!("{}: {}", label, e)))?;
    let failed = |dec: &zstd::stream::write::Decoder<'_, HashWriter>, e: std::io::Error| {
        if dec.get_ref().past {
            DownloadError::Size(format!("{label} runs past its {size} bytes"))
        } else {
            DownloadError::Decompress(format!("{}: {}", label, e))
        }
    };
    while let Ok(chunk) = rx.recv() {
        if let Err(e) = dec.write_all(&chunk) {
            return Err(failed(&dec, e));
        }
    }
    if let Err(e) = dec.flush() {
        return Err(failed(&dec, e));
    }
    let mut hw = dec.into_inner();
    hw.flush()
        .map_err(|e| DownloadError::Io(format!("flush {}: {}", tmp.display(), e)))?;
    if hw.written != size {
        return Err(DownloadError::Size(format!("{label} is {} bytes, its manifest gives {size}", hw.written)));
    }
    Ok(lower_hex(&hw.hasher.finalize()))
}

// --- Download a transport unit -----------------------------------------------

/// Fetch the transport unit `{base_url}/builds/{date}/{unit}` and decode it
/// into `dir` as it streams in (transport::decode_into_dir, on a blocking
/// thread fed through a bounded channel): its files are written and hashed
/// as they come, must be `files` with their sizes and sha256, and are
/// renamed into place together once all are; on an error none is. RAM use
/// is the channel, the zstd window and one chunk of the unit's columns.
pub async fn download_unit(
    client: &reqwest::Client,
    base_url: &str,
    date: &str,
    unit: &str,
    files: &[(&str, &FileEntry)],
    dir: &Path,
) -> Result<(), DownloadError> {
    let url = format!("{}/builds/{}/{}", base_url.trim_end_matches('/'), date, unit);
    let resp = get(client, &url).await?;
    let expect: Vec<Expected> = files.iter()
        .map(|(path, e)| Expected { name: basename(path).to_string(), sha256: e.sha256.clone(), size: Some(e.size_raw) })
        .collect();
    let (tx, rx) = std::sync::mpsc::sync_channel::<bytes::Bytes>(8);
    let dir = dir.to_path_buf();
    let decoder = tokio::task::spawn_blocking(move || {
        transport::decode_into_dir(ChunkReader::new(rx), &dir, Some(&expect)).map(|_| ())
    });
    let stream_err = send_body(resp, &tx, &url).await;
    drop(tx);
    let decoded = decoder.await
        .map_err(|e| DownloadError::Io(format!("decoder task: {}", e)))?;
    if let Some(e) = stream_err {
        return Err(e);
    }
    decoded.map_err(|e| DownloadError::Transport(format!("{}: {}", unit, e)))
}

pub fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

// --- Region download ---------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct DownloadProgress {
    pub files_done: usize,
    pub files_total: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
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
    Unit { path: &'a str, size: u64, dir: Option<&'a str>, files: Vec<Placed<'a>> },
}

/// The sub-dir of the region dir a file whose destination is `dest` goes
/// in; none for the region dir itself.
fn dir_of(dest: &str) -> Option<&str> {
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
pub fn fetches<'a>(cfg: &'a Configurations, resolved: &'a ResolvedFiles, paths: &[&'a String]) -> Result<Vec<Fetch<'a>>, DownloadError> {
    let taken: HashSet<&str> = paths.iter().map(|p| p.as_str()).collect();
    let mut units = HashSet::new();
    let mut out = Vec::new();
    for path in paths {
        let entry = cfg.files.get(*path)
            .ok_or_else(|| DownloadError::NotInManifest((*path).clone()))?;
        let Some(u) = entry.unit.as_deref() else {
            let size = entry.size_zst.ok_or_else(|| DownloadError::NotInManifest(format!("{}.zst", path)))?;
            out.push(Fetch::File { file: Placed { path: path.as_str(), dest: resolved.dest(path), entry }, size });
            continue;
        };
        if !units.insert(u) {
            continue;
        }
        let unit = cfg.units.get(u)
            .ok_or_else(|| DownloadError::Transport(format!("{}: not in the manifest's units", u)))?;
        if unit.transport_version != TRANSPORT_VERSION {
            return Err(DownloadError::Transport(format!(
                "{}: a unit of transport version {}: this build reads version {} only",
                u, unit.transport_version, TRANSPORT_VERSION
            )));
        }
        if !unit.files.iter().any(|f| f == *path) {
            return Err(DownloadError::Transport(format!("{}: doesn't hold {}, which names it", u, path)));
        }
        let mut files = Vec::with_capacity(unit.files.len());
        for f in &unit.files {
            if !taken.contains(f.as_str()) {
                return Err(DownloadError::Transport(format!("{}: holds {}, which the selection doesn't take", u, f)));
            }
            let entry = cfg.files.get(f).ok_or_else(|| DownloadError::NotInManifest(f.clone()))?;
            files.push(Placed { path: f.as_str(), dest: resolved.dest(f), entry });
        }
        let dir = dir_of(resolved.dest(path));
        if files.iter().any(|f| dir_of(f.dest) != dir) {
            return Err(DownloadError::Transport(format!("{}: its files go in more than one dir", u)));
        }
        out.push(Fetch::Unit { path: u, size: unit.size, dir, files });
    }
    Ok(out)
}

/// Whether there is anything at `path`.
async fn there(path: &Path) -> Result<bool, DownloadError> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(DownloadError::Io(format!("stat {}: {}", path.display(), e))),
    }
}

/// Whether `file` is in the region dir `dir` at its size.
async fn on_disk(dir: &Path, file: &Placed<'_>) -> bool {
    matches!(tokio::fs::metadata(dir.join(file.dest)).await, Ok(m) if m.len() == file.entry.size_raw)
}

/// What each file in a region dir holds, as the dir's ledger (FILE_LEDGER)
/// tells it: by name (its place in the region dir, `water/<name>` for one
/// in its water dir), the sha256 of its bytes, or none where they are
/// unknown. A name it has no line for is unknown too.
struct Ledger {
    path: std::path::PathBuf,
    held: BTreeMap<String, Option<String>>,
    /// What the next note writes before its lines where a kill cut the last
    /// line short (no newline after it): a newline ending that line, and an
    /// unknown line for its file where the cut left all of its name.
    mend: String,
}

impl Ledger {
    /// The ledger in `dir`, empty when there is none. A line without a space
    /// is one a kill cut short before the space after its name, which a later
    /// note ended: it may hold a part of a name only, so it names no file,
    /// and makes the one of that exact name unknown where an earlier line
    /// names it.
    async fn read(dir: &Path) -> Result<Ledger, DownloadError> {
        let path = dir.join(FILE_LEDGER);
        let text = match tokio::fs::read(&path).await {
            Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(DownloadError::Io(format!("read {}: {}", path.display(), e))),
        };
        let (lines, cut) = text.rsplit_once('\n').unwrap_or(("", text.as_str()));
        fn unknown_if_named(held: &mut BTreeMap<String, Option<String>>, name: &str) {
            if let Some(sha256) = held.get_mut(name) {
                *sha256 = None;
            }
        }
        let mut held = BTreeMap::new();
        for line in lines.split('\n').filter(|l| !l.is_empty()) {
            match line.split_once(' ') {
                Some((name, sha256)) => {
                    held.insert(name.to_string(), (sha256 != "-").then(|| sha256.to_string()));
                }
                None => unknown_if_named(&mut held, line),
            }
        }
        // A line cut short says nothing of its file's bytes, whatever it
        // holds; cut before the space after its name, it is one as above.
        let mend = match cut.split_once(' ') {
            _ if cut.is_empty() => String::new(),
            Some((name, _)) => {
                held.insert(name.to_string(), None);
                format!("\n{} -\n", name)
            }
            None => {
                unknown_if_named(&mut held, cut);
                "\n".to_string()
            }
        };
        Ok(Ledger { path, held, mend })
    }

    /// Whether it says `file` holds the bytes of its entry.
    fn holds(&self, file: &Placed<'_>) -> bool {
        matches!(self.held.get(file.dest), Some(Some(sha256)) if *sha256 == file.entry.sha256)
    }

    /// Adds a line for each of `files`: its sha256 once it is `in_place`,
    /// else unknown. One write: a kill cuts short at most its last line. A
    /// line cut short before goes on a line of its own, and an unknown line
    /// for its name after it where the cut left all of the name.
    async fn note(&mut self, files: &[Placed<'_>], in_place: bool) -> Result<(), DownloadError> {
        use tokio::io::AsyncWriteExt;
        let mut lines = self.mend.clone();
        for f in files {
            lines.push_str(&format!("{} {}\n", f.dest, if in_place { f.entry.sha256.as_str() } else { "-" }));
        }
        let err = |e: std::io::Error| DownloadError::Io(format!("write {}: {}", self.path.display(), e));
        let mut f = tokio::fs::OpenOptions::new().create(true).append(true).open(&self.path).await.map_err(err)?;
        f.write_all(lines.as_bytes()).await.map_err(err)?;
        f.flush().await.map_err(err)?;
        self.mend.clear();
        for f in files {
            self.held.insert(f.dest.to_string(), in_place.then(|| f.entry.sha256.clone()));
        }
        Ok(())
    }

    /// Makes its file where it isn't there, empty; one that is there stays
    /// as it is. A dir holding it but no stamp is one a server leaves
    /// unloaded (a download that did not finish), and one holding neither
    /// one it loads (laid out by hand).
    async fn make(&self) -> Result<(), DownloadError> {
        tokio::fs::OpenOptions::new().create(true).append(true).open(&self.path).await
            .map(drop)
            .map_err(|e| DownloadError::Io(format!("write {}: {}", self.path.display(), e)))
    }

    /// Rewrites it with only the last line of each name.
    async fn compact(&self) -> Result<(), DownloadError> {
        let lines: String = self.held.iter().map(|(name, sha256)| format!("{} {}\n", name, sha256.as_deref().unwrap_or("-"))).collect();
        write_whole(&self.path, lines.as_bytes()).await
    }
}

/// Takes the download lock of the region dir `dir` for a download
/// (DOWNLOAD_LOCK, exclusive), waiting while another download holds it, or
/// a server loads the dir: downloads into the dir go one at a time, those of
/// other processes too, as they share the dir's temp names, ledger and
/// stamp. None on a file system without locks.
async fn download_lock(dir: &Path) -> Result<Option<std::fs::File>, DownloadError> {
    let at = dir.join(DOWNLOAD_LOCK);
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || take_download_lock(&dir, LockFor::Download))
        .await
        .map_err(|e| DownloadError::Io(format!("lock task: {}", e)))?
        .map_err(|e| DownloadError::Io(format!("lock {}: {}", at.display(), e)))
}

/// Finishes what decodes into the region dir `dir` killed part way left
/// (transport::finish_leftovers_in): the dir of each, holding the files its
/// unit's files replaced, which go back unless all of the unit's were in.
/// Run before a download reads the dir: finished later, by the download's
/// first decode, such a dir would put back a file once the download had
/// listed the files to remove, or over one the download fetched. One that
/// can't be finished, and would put back a file, fails the download.
async fn finish_leftovers(dir: &Path) -> Result<(), DownloadError> {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || transport::finish_leftovers_in(&dir))
        .await
        .map_err(|e| DownloadError::Io(format!("leftovers task: {}", e)))?
        .map_err(|e| DownloadError::Io(e.to_string()))
}

/// Writes `bytes` to `path` as one: under a temp name beside it, then
/// renamed over it.
async fn write_whole(path: &Path, bytes: &[u8]) -> Result<(), DownloadError> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    tokio::fs::write(&tmp, bytes).await
        .map_err(|e| DownloadError::Io(format!("write {}: {}", Path::new(&tmp).display(), e)))?;
    tokio::fs::rename(&tmp, path).await
        .map_err(|e| DownloadError::Io(format!("rename {}→{}: {}", Path::new(&tmp).display(), path.display(), e)))
}

#[cfg(test)]
thread_local! {
    /// Set by a test: the fetch, by its path, at which the next download on
    /// this thread stops once its files are in place, before the ledger
    /// names them, as one killed there would.
    static STOP_ONCE_FETCHED: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
    /// Set by a test: the next download on this thread stops once it removed
    /// the files its selection doesn't take, before its first fetch.
    static STOP_ONCE_REMOVED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Set by a test: the next removal of a fetch dir on this thread stops
    /// once that many of the entries it holds went, as a kill there would.
    static STOP_ONCE_CLEARED: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Resolve and download every file for a single region. A fetch (a file's
/// .zst, or a transport unit for all its files) is skipped only when each of
/// its files is on disk at its size and the dir's ledger (FILE_LEDGER) says
/// it holds the bytes of the manifest's sha256 for its path; size alone
/// trusts no file, as one of the size another selection or build left, or a
/// fetch a kill cut short, may hold other bytes. Before a fetch can replace a
/// file the ledger marks it unknown, and once the fetch is in place (its
/// bytes checked against the manifest's sha256) names its sha256. A file the
/// selection doesn't take (an earlier selection's or build's, which
/// Index::load would read beside this one's) is removed before the first
/// fetch: each the ledger names, and each at a place a file of the build has
/// in any selection, the ledger naming it or not (a dir laid out by hand, or
/// whose ledger was lost); a file at another place stays. Their lines go when
/// the ledger is rewritten. A file goes in the region dir by its name, or in
/// the sub-dir its component's `dir` names (`water/`), where the ledger and
/// the removal name it by its place (`water/admin_polygons.bin`); a sub-dir
/// that is a link or a file fails the download before it writes anything,
/// which writes nothing through a link. A file's fetch writes it in the
/// FETCH_DIR of the dir it goes in, the downloader's own, marked so as it is
/// made (FETCH_MARK), and renames it into place: a file at the name of one of
/// the build's with .tmp after it is none of a download's, and stays. The
/// dir's stamp (BUILD_STAMP) says it holds a complete selection of the build,
/// from the bucket and of the selection it names (stamp_text), and none of
/// those files: a download that fetches or removes anything fails where a
/// fetch dir's place holds what isn't the downloader's (a file, a link, or a
/// dir holding files but not the mark),
/// before it makes the ledger or removes the stamp; else it makes the ledger
/// where the dir has none, then removes the stamp, before it writes anything
/// else (a server leaves a dir holding the ledger but no stamp unloaded, and
/// loads one holding neither), then removes the fetch dirs with what killed
/// fetches left in them, and puts the stamp in once the last fetch is in and
/// the fetch dirs are gone, the ledger rewritten with a line a file of the
/// selection; one that has nothing to fetch or remove in a dir stamped so,
/// with its build, bucket and selection, writes nothing, and one stamped
/// otherwise or not at all removes the fetch dirs of the downloader's there
/// (a killed download's) and stamps it. Downloads into the dir go one at a
/// time, across processes too, and a server loads the dir only while none runs
/// (DOWNLOAD_LOCK). Before it reads the dir a download finishes what a decode
/// killed part way left there and in each sub-dir a component's `dir` names
/// (finish_leftovers), or fails, writing nothing. A unit's files land
/// together, so a download needs the largest unit's files' size free beside
/// the region. It is to run to its end (ensure_loaded runs it in a task of
/// its own): dropped part way, it lets go of the lock while a decode or a
/// file's writer it started goes on writing the dir on a thread of its own.
///
/// `progress` fires after each file or unit completes with the running
/// total; the caller logs it.
pub async fn download_region(
    client: &reqwest::Client,
    base_url: &str,
    cfg: &Configurations,
    sel: &RegionSelection,
    root: &Path,
    progress: impl Fn(DownloadProgress) + Send + Sync,
) -> Result<(), DownloadError> {
    if let Some(c) = cfg.constraints.iter().find(|c| c.rules_out(sel)) {
        return Err(DownloadError::RuledOut { constraint: c.id.clone(), message: c.message.clone() });
    }
    let resolved = resolve_files(cfg, sel)?;
    if resolved.paths.is_empty() {
        return Err(DownloadError::UnknownRegion(sel.region.clone()));
    }
    let sub_dirs = sub_dirs(cfg)?;
    let paths: Vec<&String> = resolved.paths.iter()
        .filter(|p| cfg.files.contains_key(*p) || !resolved.optional.contains(*p))
        .collect();
    let fetches = fetches(cfg, &resolved, &paths)?;

    let bytes_total: u64 = fetches.iter().map(Fetch::size).sum();
    let mut bytes_done: u64 = 0;
    let files_total = paths.len();
    let mut files_done = 0;

    progress(DownloadProgress {
        files_total,
        bytes_total,
        ..Default::default()
    });

    // Files land FLAT under <root>/<region>/, but those of a component with
    // a `dir`, which land flat in that sub-dir (<root>/<region>/water/):
    // Index::load (via install_region) reads a flat dir and its water dir,
    // not the manifest's nested {region}/{mode}/... layout. A later path
    // overwrites an earlier one of its destination: no two .bin files of a
    // template selection share one (its tests check it), and the
    // strings_layout.json each dir holds are alike.
    let region_dir = root.join(&sel.region);
    tokio::fs::create_dir_all(&region_dir).await
        .map_err(|e| DownloadError::Io(format!("mkdir {}: {}", region_dir.display(), e)))?;
    // Held until the download returns.
    let _lock = download_lock(&region_dir).await?;
    // A sub-dir is a dir of the region dir's own, or not there yet: through
    // a link (to another dataset's dir, which the lock doesn't guard) or onto
    // a file nothing is finished, removed or fetched.
    for sub in &sub_dirs {
        let path = region_dir.join(sub);
        match tokio::fs::symlink_metadata(&path).await {
            Ok(m) if m.is_dir() => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => {
                return Err(DownloadError::Io(format!("{} is a link or a file, not a dir: a download writes nothing through it", path.display())));
            }
            Err(e) => return Err(DownloadError::Io(format!("stat {}: {}", path.display(), e))),
        }
    }
    // The only change to the dir's files before the ledger is made and the
    // stamp removed: the leftovers are those of decodes a download ran once
    // it had done both, in a dir that holds the ledger and no stamp since,
    // which no server loads. Units decode into the sub-dirs too.
    finish_leftovers(&region_dir).await?;
    for sub in &sub_dirs {
        if there(&region_dir.join(sub)).await? {
            finish_leftovers(&region_dir.join(sub)).await?;
        }
    }

    let stamp = region_dir.join(BUILD_STAMP);
    let fetch_dirs: Vec<std::path::PathBuf> = std::iter::once(region_dir.join(FETCH_DIR))
        .chain(sub_dirs.iter().map(|sub| region_dir.join(sub).join(FETCH_DIR)))
        .collect();
    let mut ledger = Ledger::read(&region_dir).await?;
    let mut in_place = Vec::with_capacity(fetches.len());
    for fetch in &fetches {
        let mut held = true;
        for file in fetch.files() {
            held = held && ledger.holds(&file) && on_disk(&region_dir, &file).await;
        }
        in_place.push(held);
    }
    let to_fetch = in_place.contains(&false);
    let taken: HashSet<&str> = paths.iter().map(|p| resolved.dest(p)).collect();
    // The files the selection doesn't take: each the ledger names, and each
    // in the dir at a place a file of the build has in any selection, the
    // ledger naming it or not (build_names). Other names stay.
    let mut others: BTreeSet<String> = ledger.held.keys().filter(|name| !taken.contains(name.as_str())).cloned().collect();
    for name in build_names(cfg, sel)?.into_iter().filter(|name| !taken.contains(name.as_str())) {
        if !others.contains(&name) && there(&region_dir.join(&name)).await? {
            others.insert(name);
        }
    }
    let changes = to_fetch || !others.is_empty();
    let record = stamp_text(&cfg.build.date, base_url, sel);
    let stamped = tokio::fs::read_to_string(&stamp).await.is_ok_and(|s| s == record);
    if changes {
        // What is at a fetch dir's place goes below with all it holds: the
        // downloader's own, or the download fails here, having changed
        // nothing.
        for fetch_dir in &fetch_dirs {
            own_fetch_dir(fetch_dir).await?;
        }
        // The ledger first, where the dir has none (the first download into
        // a dir laid out by hand): killed once the stamp or a file went, the
        // download leaves a dir a server doesn't load, not one it takes for
        // laid out by hand. Both before any file changes: a server that
        // loads the dir without its lock (one that can't make the lock file)
        // tells by the ledger made or the stamp gone that a download ran
        // while it loaded (DirMarks in lib.rs).
        ledger.make().await?;
        match tokio::fs::remove_file(&stamp).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(DownloadError::Io(format!("remove {}: {}", stamp.display(), e)));
            }
            _ => {}
        }
        // What fetches a kill cut short left, of files the selection takes or
        // not; a link in a fetch dir goes, not what it points at.
        for fetch_dir in &fetch_dirs {
            clear(fetch_dir).await?;
        }
    }
    // Before the fetches, so that their room is free. Their lines go only
    // when the ledger is rewritten: a download killed before then leaves
    // them, and the next finds their files gone. A dir at a file's place
    // fails the download, which leaves the dir unstamped.
    for name in &others {
        let path = region_dir.join(name);
        match tokio::fs::remove_file(&path).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(DownloadError::Io(format!("remove {}: {}", path.display(), e)));
            }
            _ => {}
        }
        ledger.held.remove(name);
    }
    #[cfg(test)]
    if STOP_ONCE_REMOVED.replace(false) {
        return Err(DownloadError::Io("stopped once the files the selection doesn't take were removed".to_string()));
    }
    for (fetch, &held) in fetches.iter().zip(&in_place) {
        if !held {
            let files = fetch.files();
            ledger.note(&files, false).await?;
            // A sub-dir is made as its first file comes down.
            let dir = match fetch {
                Fetch::File { file, .. } => dir_of(file.dest),
                Fetch::Unit { dir, .. } => *dir,
            };
            let into = dir.map_or_else(|| region_dir.clone(), |d| region_dir.join(d));
            tokio::fs::create_dir_all(&into).await
                .map_err(|e| DownloadError::Io(format!("mkdir {}: {}", into.display(), e)))?;
            match fetch {
                Fetch::File { file, .. } => {
                    let fetch_dir = into.join(FETCH_DIR);
                    make_fetch_dir(&fetch_dir).await?;
                    let tmp = fetch_dir.join(basename(file.dest));
                    download_file(client, base_url, &cfg.build.date, file.path, file.entry, &region_dir.join(file.dest), &tmp).await?;
                }
                Fetch::Unit { path, files, .. } => {
                    let held: Vec<(&str, &FileEntry)> = files.iter().map(|f| (f.path, f.entry)).collect();
                    download_unit(client, base_url, &cfg.build.date, path, &held, &into).await?;
                }
            }
            #[cfg(test)]
            if STOP_ONCE_FETCHED.get() == Some(fetch.path()) {
                STOP_ONCE_FETCHED.set(None);
                return Err(DownloadError::Io(format!("stopped once {} was in place", fetch.path())));
            }
            ledger.note(&files, true).await?;
        }

        files_done += fetch.files().len();
        bytes_done = bytes_done.saturating_add(fetch.size());
        progress(DownloadProgress {
            files_done,
            files_total,
            bytes_done,
            bytes_total,
        });
    }

    if changes {
        for fetch_dir in &fetch_dirs {
            clear(fetch_dir).await?;
        }
    } else if !stamped {
        // Those a download killed once its last fetch was in left, holding
        // their marks: what else is at their places stays, as this one
        // changes no file. One that can't be told fails the download before
        // it stamps the dir, for the next to try again.
        for fetch_dir in &fetch_dirs {
            if fetch_dir_is_ours(fetch_dir).await? {
                clear(fetch_dir).await?;
            }
        }
    }
    if changes || !stamped {
        ledger.compact().await?;
        // A new file renamed into place, never the one there written again:
        // a server loading the dir without its lock tells it from the stamp
        // it found by its inode, should the download run all through while
        // it loaded.
        write_whole(&stamp, record.as_bytes()).await?;
    }
    Ok(())
}

/// What a download writes in the stamp (BUILD_STAMP) of a region dir it
/// leaves holding a complete selection: the build's date on its first line,
/// then the bucket it came from (`base_url`) and the selection's value on
/// each of COMPONENT_AXES, a line each. A server tells the bucket and the
/// selection of the files it loaded by the stamp the dir held as it loaded
/// it (stamped_source).
pub fn stamp_text(date: &str, base_url: &str, sel: &RegionSelection) -> String {
    let mut text = format!("{date}\nbase_url {base_url}\n");
    for axis in COMPONENT_AXES {
        text += &format!("{axis} {}\n", sel.axis(axis).unwrap_or_default());
    }
    text
}

/// The bucket and the selection of `region` the text of a stamp names
/// (stamp_text); none for text of another form.
pub fn stamped_source(text: &str, region: &str) -> Option<(String, RegionSelection)> {
    let mut lines = text.lines();
    let date = lines.next()?;
    let mut value = |key: &str| Some(lines.next()?.strip_prefix(key)?.strip_prefix(' ')?.to_string());
    let base_url = value("base_url")?;
    let sel = RegionSelection {
        region: region.to_string(),
        mode: value("mode")?,
        quality: value("quality")?,
        poi_tier: value("poi_tier")?,
        water: value("water")?,
        names: value("names")?,
    };
    (stamp_text(date, &base_url, &sel) == text).then_some((base_url, sel))
}

// --- Regression tests ---------------------------------------------------------
//
// Lock in current behaviour of resolve_files (component graph walking) and
// the DownloadError Display strings; the download tests fetch from a bucket
// on localhost (test_bucket.rs) into scratch dirs.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::scratch_dir::ScratchDir;
    use crate::test_bucket::{self, TestBucket};

    #[test]
    fn streaming_decode_hash_roundtrip() {
        // 3 MiB of patterned data, compressed, fed through the channel in
        // small chunks — hash and file content must match the original.
        let raw: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
        let compressed = zstd::encode_all(&raw[..], 3).unwrap();

        let dir = ScratchDir::new();
        let tmp = dir.path().join("out.bin.tmp");

        let (tx, rx) = std::sync::mpsc::sync_channel::<bytes::Bytes>(8);
        let feeder = std::thread::spawn(move || {
            for chunk in compressed.chunks(64 * 1024) {
                tx.send(bytes::Bytes::copy_from_slice(chunk)).unwrap();
            }
        });
        let got = decode_hash_write(rx, &tmp, "test", raw.len() as u64).unwrap();
        feeder.join().unwrap();

        let mut hasher = Sha256::new();
        hasher.update(&raw);
        assert_eq!(got, lower_hex(&hasher.finalize()));
        assert_eq!(std::fs::read(&tmp).unwrap(), raw);
    }

    // A file's decode holds it to its manifest size: bytes past it fail the
    // decode before any of them is written, and a file that ends short of
    // it fails at its end.
    #[test]
    fn a_streaming_decode_writes_nothing_past_the_files_size() {
        let raw: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
        let compressed = zstd::encode_all(&raw[..], 3).unwrap();
        let n = raw.len() as u64;
        for (size, why) in [(n - 1, format!("test runs past its {} bytes", n - 1)), (n + 1, format!("test is {n} bytes, its manifest gives {}", n + 1))] {
            let dir = ScratchDir::new();
            let tmp = dir.path().join("out.bin.tmp");
            let (tx, rx) = std::sync::mpsc::sync_channel::<bytes::Bytes>(8);
            let chunks = compressed.clone();
            let feeder = std::thread::spawn(move || {
                for chunk in chunks.chunks(64 * 1024) {
                    if tx.send(bytes::Bytes::copy_from_slice(chunk)).is_err() {
                        break;
                    }
                }
            });

            let got = decode_hash_write(rx, &tmp, "test", size).map_err(|e| e.to_string());

            feeder.join().unwrap();
            assert_eq!(got, Err(format!("wrong size: {why}")), "{size}");
            assert!(std::fs::metadata(&tmp).unwrap().len() <= size, "{size}");
        }
    }

    // A file whose bytes run past the size its manifest entry gives fails
    // its download, leaving neither it nor its temporary file.
    #[tokio::test]
    async fn a_file_past_its_manifest_size_fails_its_download_and_leaves_nothing() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (path, entry) = bucket.manifest.files.iter().find(|(_, e)| e.unit.is_none()).unwrap();
        let smaller = FileEntry { size_raw: entry.size_raw - 1, ..entry.clone() };
        let root = ScratchDir::new();
        let (dest, tmp) = (root.path().join("file.bin"), root.path().join("file.bin.1.tmp"));

        let got = download_file(&reqwest::Client::new(), &bucket.url, test_bucket::DATE, path, &smaller, &dest, &tmp).await;

        assert_eq!(got.map_err(|e| e.to_string()), Err(format!("wrong size: {path} runs past its {} bytes", smaller.size_raw)));
        assert!(!dest.exists() && !tmp.exists());
    }

    // A file that can't be renamed into place (a dir at its path) fails its
    // download, and its temporary file goes: a try again writes one of its
    // own.
    #[tokio::test]
    async fn a_file_that_cant_go_into_place_fails_its_download_and_leaves_no_temporary_file() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (path, entry) = bucket.manifest.files.iter().find(|(_, e)| e.unit.is_none()).unwrap();
        let root = ScratchDir::new();
        let (dest, tmp) = (root.path().join("file.bin"), root.path().join("file.bin.1.tmp"));
        std::fs::create_dir(&dest).unwrap();

        let got = download_file(&reqwest::Client::new(), &bucket.url, test_bucket::DATE, path, entry, &dest, &tmp).await;

        let failed = got.unwrap_err().to_string();
        assert!(failed.starts_with(&format!("I/O error: rename {}→{}: ", tmp.display(), dest.display())), "{failed}");
        assert!(!tmp.exists());
        assert!(dest.is_dir());
    }

    fn component(files: &[&str], replaces: &[&str], extends: Option<&str>) -> Component {
        Component {
            files: files.iter().map(|s| s.to_string()).collect(),
            replaces: replaces.iter().map(|s| s.to_string()).collect(),
            extends: extends.map(|s| s.to_string()),
            optional_files: Vec::new(),
            variants: Vec::new(),
            dir: None,
        }
    }

    /// A build of `components`, and of no water where they give it none.
    fn cfg(components: Vec<(&str, Component)>) -> Configurations {
        let mut components: BTreeMap<String, Component> = components.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        components.entry("water.none".into()).or_insert_with(|| component(&[], &[], None));
        for names in ["en", "all"] {
            components.entry(format!("names.{names}")).or_insert_with(|| component(&[], &[], None));
        }
        Configurations {
            build: BuildMeta { date: "2026-01-01".into() },
            constraints: Vec::new(),
            components,
            files: BTreeMap::new(),
            units: BTreeMap::new(),
        }
    }

    fn sel(region: &str, mode: &str, quality: &str, poi_tier: &str) -> RegionSelection {
        wet(region, mode, quality, poi_tier, "none")
    }

    fn wet(region: &str, mode: &str, quality: &str, poi_tier: &str, water: &str) -> RegionSelection {
        RegionSelection {
            region: region.to_string(),
            mode: mode.to_string(),
            quality: quality.to_string(),
            poi_tier: poi_tier.to_string(),
            water: water.to_string(),
            names: "all".into(),
        }
    }

    #[test]
    fn resolve_files_substitutes_placeholders() {
        let c = cfg(vec![
            ("mode.full", component(
                &["{region}/{mode}/admin.bin", "{region}/{quality}/q.bin"],
                &[], None)),
            ("quality.simplified", component(&["{region}/{quality}/cells.bin"], &[], None)),
            ("poi_tier.major", component(&["{region}/poi/{poi_tier}.bin"], &[], None)),
        ]);
        let s = sel("europe", "full", "simplified", "major");
        let files = resolve_files(&c, &s).unwrap().paths;
        // BTreeSet => sorted, deduped. {region}->europe, {mode}->full,
        // {quality}->simplified, {poi_tier}->major.
        assert_eq!(files, vec![
            "europe/full/admin.bin".to_string(),
            "europe/poi/major.bin".to_string(),
            "europe/simplified/cells.bin".to_string(),
            "europe/simplified/q.bin".to_string(),
        ]);
    }

    #[test]
    fn resolve_files_extends_chain_collects_parent_files() {
        // quality.simplified extends quality.base; both sets of files appear.
        let c = cfg(vec![
            ("mode.full", component(&["m.bin"], &[], None)),
            ("quality.base", component(&["base_a.bin", "base_b.bin"], &[], None)),
            ("quality.simplified", component(&["q.bin"], &[], Some("quality.base"))),
            ("poi_tier.none", component(&[], &[], None)),
        ]);
        let s = sel("eu", "full", "simplified", "none");
        let files = resolve_files(&c, &s).unwrap().paths;
        assert_eq!(files, vec![
            "base_a.bin".to_string(),
            "base_b.bin".to_string(),
            "m.bin".to_string(),
            "q.bin".to_string(),
        ]);
    }

    #[test]
    fn resolve_files_replaces_removes_matching_path() {
        // quality.simplified replaces the base admin file with a higher-quality one.
        let c = cfg(vec![
            ("mode.full", component(&["admin_lo.bin", "cells.bin"], &[], None)),
            ("quality.simplified", component(&["admin_hi.bin"], &["admin_lo.bin"], None)),
            ("poi_tier.none", component(&[], &[], None)),
        ]);
        let s = sel("eu", "full", "simplified", "none");
        let files = resolve_files(&c, &s).unwrap().paths;
        assert_eq!(files, vec![
            "admin_hi.bin".to_string(),
            "cells.bin".to_string(),
        ]);
        // admin_lo.bin was replaced out.
        assert!(!files.contains(&"admin_lo.bin".to_string()));
    }

    #[test]
    fn resolve_files_replaces_uses_substitution() {
        // A replaces entry containing {region} is substituted before matching.
        let c = cfg(vec![
            ("mode.full", component(&["{region}/admin_lo.bin"], &[], None)),
            ("quality.simplified", component(&["{region}/admin_hi.bin"], &["{region}/admin_lo.bin"], None)),
            ("poi_tier.none", component(&[], &[], None)),
        ]);
        let s = sel("asia", "full", "simplified", "none");
        let files = resolve_files(&c, &s).unwrap().paths;
        assert_eq!(files, vec!["asia/admin_hi.bin".to_string()]);
    }

    #[test]
    fn resolve_files_dedups_identical_paths() {
        // Same path emitted by two components collapses to one entry.
        let c = cfg(vec![
            ("mode.full", component(&["shared.bin"], &[], None)),
            ("quality.simplified", component(&["shared.bin", "extra.bin"], &[], None)),
            ("poi_tier.none", component(&[], &[], None)),
        ]);
        let s = sel("eu", "full", "simplified", "none");
        let files = resolve_files(&c, &s).unwrap().paths;
        assert_eq!(files, vec!["extra.bin".to_string(), "shared.bin".to_string()]);
    }

    // A value the build has no component for would otherwise be skipped,
    // leaving a set without that component's files that can never load.
    #[test]
    fn resolve_files_refuses_a_value_the_build_has_no_component_for() {
        let (_, c) = template();
        let not_offered = |s: RegionSelection| match resolve_files(&c, &s) {
            Err(DownloadError::NotOffered { axis, value, offered }) => (axis, value, offered),
            Err(e) => panic!("{s:?}: {e}"),
            Ok(r) => panic!("{s:?} resolved to {:?}", r.paths),
        };
        let strings = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();

        assert_eq!(not_offered(sel("europe", "admin", "q2.5", "none")),
                   ("quality", "q2.5".to_string(), strings(&["exact", "simplified"])));
        assert_eq!(not_offered(sel("europe", "ful", "simplified", "major")),
                   ("mode", "ful".to_string(), strings(&["admin", "admin-minimal", "full", "no-addresses"])));
        assert_eq!(not_offered(sel("europe", "full", "simplified", "majr")),
                   ("poi_tier", "majr".to_string(), strings(&["all", "everything", "major", "none", "notable"])));
        assert_eq!(not_offered(wet("europe", "full", "simplified", "none", "lakes")),
                   ("water", "lakes".to_string(), strings(&["all", "all-exact", "major", "none"])));
    }

    #[test]
    fn resolve_files_refuses_a_component_the_manifest_names_but_lacks() {
        let missing = |components: serde_json::Value| {
            let c = Configurations {
                build: BuildMeta { date: "2026-01-01".into() },
                constraints: Vec::new(),
                components: serde_json::from_value(components).unwrap(),
                files: BTreeMap::new(),
                units: BTreeMap::new(),
            };
            match resolve_files(&c, &sel("eu", "full", "simplified", "none")) {
                Err(DownloadError::MissingComponent(id)) => id,
                Err(e) => panic!("{e}"),
                Ok(r) => panic!("resolved to {:?}", r.paths),
            }
        };

        assert_eq!(missing(serde_json::json!({
            "mode.full": { "files": ["{region}/full/a.bin"], "extends": "full/base" },
            "quality.simplified": {}, "poi_tier.none": {}, "water.none": {}, "names.all": {}
        })), "full/base");
        assert_eq!(missing(serde_json::json!({
            "mode.full": { "files": ["{region}/full/a.bin"], "variants": [{ "component": "full/alone" }] },
            "quality.simplified": {}, "poi_tier.none": {}, "water.none": {}, "names.all": {}
        })), "full/alone");
    }

    #[test]
    fn resolve_files_takes_the_first_variant_the_selection_matches() {
        let c = Configurations {
            build: BuildMeta { date: "2026-01-01".into() },
            constraints: Vec::new(),
            components: serde_json::from_value(serde_json::json!({
                "mode.small": {
                    "files": ["{region}/small/a.bin"],
                    "variants": [
                        { "when": { "mode": "small", "poi_tier": "none" }, "component": "small/alone" },
                        { "component": "small/beside" },
                        { "component": "small/never" }
                    ]
                },
                "small/alone": { "files": ["{region}/small/b.bin"] },
                "small/beside": {
                    "files": ["{region}/small-poi/b.bin"],
                    "replaces": ["{region}/small/a.bin"]
                },
                "small/never": { "files": ["{region}/never.bin"] },
                "quality.simplified": {},
                "poi_tier.none": {},
                "poi_tier.major": { "files": ["{region}/poi/{poi_tier}/p.bin"] },
                "water.none": {},
                "names.all": {}
            })).unwrap(),
            files: BTreeMap::new(),
            units: BTreeMap::new(),
        };

        assert_eq!(resolve_files(&c, &sel("eu", "small", "simplified", "none")).unwrap().paths,
                   vec!["eu/small/a.bin".to_string(), "eu/small/b.bin".to_string()]);
        assert_eq!(resolve_files(&c, &sel("eu", "small", "simplified", "major")).unwrap().paths,
                   vec!["eu/poi/major/p.bin".to_string(), "eu/small-poi/b.bin".to_string()]);
    }

    #[test]
    fn resolve_files_marks_optional_files() {
        let mut full = component(&["{region}/full/admin_cells.bin"], &[], None);
        full.optional_files = vec!["{region}/full/interp_postcodes.bin".to_string()];
        let c = cfg(vec![
            ("mode.full", full),
            ("quality.simplified", component(&[], &[], None)),
            ("poi_tier.none", component(&[], &[], None)),
        ]);
        let s = sel("europe", "full", "simplified", "none");

        let resolved = resolve_files(&c, &s).unwrap();

        assert_eq!(resolved.paths, vec![
            "europe/full/admin_cells.bin".to_string(),
            "europe/full/interp_postcodes.bin".to_string(),
        ]);
        assert!(resolved.optional.contains("europe/full/interp_postcodes.bin"));
        assert!(!resolved.optional.contains("europe/full/admin_cells.bin"));
    }

    // A component's `dir` places its files, optional ones too, under that
    // sub-dir by their names; the others go in the region dir by theirs.
    #[test]
    fn resolve_files_places_the_files_of_a_component_with_a_dir_in_it() {
        let mut water = component(&["{region}/water/{water}/x/admin_cells.bin"], &[], None);
        water.optional_files = vec!["{region}/water/{water}/x/extra.bin".into()];
        water.dir = Some("water".into());
        let c = cfg(vec![
            ("mode.full", component(&["{region}/full/admin_cells.bin"], &[], None)),
            ("quality.simplified", component(&[], &[], None)),
            ("poi_tier.none", component(&[], &[], None)),
            ("water.all", water),
        ]);

        let got = resolve_files(&c, &wet("eu", "full", "simplified", "none", "all")).unwrap();

        let placed: Vec<(&str, &str)> = got.paths.iter().map(|p| (p.as_str(), got.dest(p))).collect();
        assert_eq!(placed, [("eu/full/admin_cells.bin", "admin_cells.bin"), ("eu/water/all/x/admin_cells.bin", "water/admin_cells.bin"),
                            ("eu/water/all/x/extra.bin", "water/extra.bin")]);
    }

    // A path components with and without a `dir` both list goes under the
    // dir of the first listing it that has one, whichever lists it first:
    // here the mode, without one, before the water value, then two water
    // values' dirs, the first kept.
    #[test]
    fn resolve_files_places_a_path_in_the_dir_of_the_first_component_listing_it_with_one() {
        let mut water = component(&["{region}/shared/admin_cells.bin"], &[], None);
        water.dir = Some("water".into());
        let mut extra = water.clone();
        extra.dir = Some("extra".into());
        water.variants = vec![Variant { when: BTreeMap::new(), component: "water.extra".into() }];
        let c = cfg(vec![
            ("mode.full", component(&["{region}/shared/admin_cells.bin"], &[], None)),
            ("quality.simplified", component(&[], &[], None)),
            ("poi_tier.none", component(&[], &[], None)),
            ("water.all", water),
            ("water.extra", extra),
        ]);

        let got = resolve_files(&c, &wet("eu", "full", "simplified", "none", "all")).unwrap();

        let placed: Vec<(&str, &str)> = got.paths.iter().map(|p| (p.as_str(), got.dest(p))).collect();
        assert_eq!(placed, [("eu/shared/admin_cells.bin", "water/admin_cells.bin")]);
    }

    /// The template, as JSON and as the downloader reads it.
    fn template() -> (serde_json::Value, Configurations) {
        let v: serde_json::Value = serde_json::from_str(include_str!("../../builder/configurations.template.json")).unwrap();
        let c = Configurations {
            build: BuildMeta { date: "2026-01-01".into() },
            constraints: serde_json::from_value(v["constraints"].clone()).unwrap(),
            components: serde_json::from_value(v["components"].clone()).unwrap(),
            files: BTreeMap::new(),
            units: BTreeMap::new(),
        };
        (v, c)
    }

    fn axis_values(v: &serde_json::Value, axis: &str) -> Vec<String> {
        v["axes"][axis]["values"].as_object().unwrap().keys().cloned().collect()
    }

    /// Whether `s` keeps the template's constraints.
    fn allowed(v: &serde_json::Value, s: &RegionSelection) -> bool {
        let constraints: Vec<Constraint> = serde_json::from_value(v["constraints"].clone()).unwrap();
        !constraints.iter().any(|c| c.rules_out(s))
    }

    /// Every mode × quality × poi_tier × water × names the template's constraints
    /// allow, in europe, and its presets' selections.
    fn template_selections(v: &serde_json::Value) -> Vec<RegionSelection> {
        let mut all = Vec::new();
        for mode in axis_values(v, "mode") {
            for quality in axis_values(v, "quality") {
                for poi_tier in axis_values(v, "poi_tier") {
                    for water in axis_values(v, "water") {
                        for names in axis_values(v, "names") {
                            all.push(RegionSelection { names, ..wet("europe", &mode, &quality, &poi_tier, &water) });
                        }
                    }
                }
            }
        }
        all.retain(|s| allowed(v, s));
        for preset in v["presets"].as_array().unwrap() {
            let axis = |name: &str| preset["selections"][name].as_str().unwrap().to_string();
            all.push(RegionSelection {
                names: axis("names"),
                ..wet(&axis("region"), &axis("mode"), &axis("quality"), &axis("poi_tier"), &axis("water"))
            });
        }
        all
    }

    // Each selection of en names beside its twin of all names (the everything
    // tier, whose full index is built of all names, takes all alone).
    #[test]
    fn names_switches_only_the_tag_tiers_and_their_columns() {
        let (v, c) = template();
        for en in template_selections(&v).into_iter().filter(|s| s.names == "en") {
            let all = RegionSelection { names: "all".into(), ..en.clone() };
            let placed = |s: &RegionSelection| {
                let files = resolve_files(&c, s).unwrap();
                files.paths.iter().map(|path| (files.dest(path).to_string(), path.clone())).collect::<BTreeMap<_, _>>()
            };
            let (all_files, en_files) = (placed(&all), placed(&en));
            assert!(all_files.keys().eq(en_files.keys()), "{all:?}");
            let mut changed = BTreeSet::from(["strings_tags_core.bin", "place_tags.bin", "admin_tags.bin"]);
            if all.poi_tier != "none" {
                changed.extend(["strings_tags_poi.bin", "poi_tags.bin"]);
            }
            for (name, path) in all_files {
                let other = &en_files[&name];
                if changed.remove(name.as_str()) {
                    assert!(path.contains("/names-all/"), "{path}");
                    assert_eq!(*other, path.replace("/names-all/", "/names-en/"));
                } else {
                    assert_eq!(*other, path);
                }
            }
            assert!(changed.is_empty(), "{all:?}");
        }
    }

    // Index::load needs strings_layout.json in every region dir and
    // PoiMeta::load reads poi_meta.json; a selection that resolves without
    // them downloads GiBs into a dir that can never load. A water dir loads
    // with all of its files or none. Every selection takes one mode dir, and
    // with it that dir's attribution.json, the credit of the data the dataset
    // holds; one with a POI tier takes the tier dir's poi_attribution.json
    // too where the build wrote one (an optional file), the credit of the
    // sitelinks that rank its POIs, by a name of its own, as downloads outside
    // the water dir land flat by name; one with water takes the water dir's
    // own attribution.json in that dir.
    #[test]
    fn template_selections_include_load_sidecars() {
        let (v, c) = template();
        for s in template_selections(&v) {
            let resolved = resolve_files(&c, &s).unwrap();
            let has = |name: &str| resolved.paths.iter().any(|p| resolved.dest(p) == name);
            assert!(has("strings_layout.json"), "{:?} lacks strings_layout.json", s);
            assert!(has("admin_cells.bin"), "{:?} lacks admin_cells.bin", s);
            assert_eq!(has("poi_meta.json"), s.poi_tier != "none", "{:?} poi_meta.json", s);
            for name in query_server::WATER_FILES {
                assert_eq!(has(&format!("{}/{name}", query_server::WATER_DIR)), s.water != "none", "{:?} water/{name}", s);
            }
            let water_credit = format!("{}/attribution.json", query_server::WATER_DIR);
            assert_eq!(has(&water_credit), s.water != "none", "{:?} {water_credit}", s);
            let credits: Vec<&String> = resolved.paths.iter().filter(|p| resolved.dest(p) == "attribution.json").collect();
            let credit = format!("{}/{}/attribution.json", s.region, s.mode);
            assert_eq!(credits, [&credit], "{:?}", s);
            assert!(!resolved.optional.contains(credits[0].as_str()), "{:?}", s);
            let poi_credits: Vec<&String> = resolved.paths.iter().filter(|p| resolved.dest(p) == "poi_attribution.json").collect();
            // The everything tier's curated POIs are poi/all's, as their credit is.
            let poi_dir = if s.poi_tier == "everything" { "all" } else { s.poi_tier.as_str() };
            let poi_credit = format!("{}/poi/{poi_dir}/poi_attribution.json", s.region);
            assert_eq!(poi_credits, if s.poi_tier == "none" { vec![] } else { vec![&poi_credit] }, "{:?}", s);
            assert!(poi_credits.iter().all(|p| resolved.optional.contains(p.as_str())), "{:?}", s);
        }
    }

    // The everything selection takes the host files its full place search reads (the crate's
    // host inputs), flat by name, and the full index in full-search/, which a build whose index
    // step failed lacks; no other selection takes a host file or a full index.
    #[test]
    fn only_the_everything_selection_takes_the_host_files_and_the_full_index() {
        use place_search::constants::{ADDR_FILES, ADDR_INPUTS, CORE_FILES, DATASET_FULL_SEARCH_DIR, META_FILE, OSM_ID_FILES, RASTER_FILES};
        let (v, c) = template();
        let host = |name: &str| name.ends_with(".host") || name.ends_with(".osm_ids");
        let read: BTreeSet<&str> = ADDR_INPUTS.iter().chain(&RASTER_FILES).chain(&OSM_ID_FILES).copied().filter(|n| host(n)).collect();
        let index: BTreeSet<String> = CORE_FILES.iter().chain(ADDR_FILES).chain([&META_FILE])
            .map(|f| format!("{DATASET_FULL_SEARCH_DIR}/{f}"))
            .collect();
        let mut everything = 0;
        for s in template_selections(&v) {
            let resolved = resolve_files(&c, &s).unwrap();
            let taken_host: BTreeSet<&str> = resolved.paths.iter().map(|p| resolved.dest(p)).filter(|n| host(n)).collect();
            let taken_index: BTreeSet<String> = resolved.paths.iter().map(|p| resolved.dest(p))
                .filter(|n| n.starts_with(&format!("{DATASET_FULL_SEARCH_DIR}/")))
                .map(str::to_string)
                .collect();
            if s.poi_tier != "everything" {
                assert!(taken_host.is_empty() && taken_index.is_empty(), "{s:?}");
                continue;
            }
            everything += 1;
            assert_eq!(taken_host, read, "{s:?}");
            assert_eq!(taken_index, index, "{s:?}");
            for path in resolved.paths.iter().filter(|p| resolved.dest(p).starts_with(DATASET_FULL_SEARCH_DIR)) {
                assert!(resolved.optional.contains(path), "{path}");
            }
            assert!(resolved.paths.iter().filter(|p| host(p)).all(|p| !resolved.optional.contains(p)), "{s:?}");
        }
        assert_eq!(everything, 1);
    }

    // Index::load refuses a dir with some of the three address files and not all of them.
    #[test]
    fn template_selections_take_the_three_address_files_together() {
        use query_server::addr_files::{INDEX_FILE, POINTS_FILE, VERTICES_FILE};
        let (v, c) = template();
        for s in template_selections(&v) {
            let paths = resolve_files(&c, &s).unwrap().paths;
            let held = [POINTS_FILE, VERTICES_FILE, INDEX_FILE].map(|name| paths.iter().any(|p| basename(p) == name));
            assert_eq!(held, [s.mode == "full"; 3], "{:?}", s);
        }
    }

    // admin-minimal/ holds polygon slots and strings of its own, which no POI
    // tier's parent polygons and names point into: the mode takes no POI tier,
    // and its own dir in place of the quality dir's geometry.
    #[test]
    fn template_admin_minimal_takes_its_own_dir_without_a_poi_tier() {
        let (v, c) = template();
        let files = ["admin_cells.bin", "admin_entries.bin", "admin_own_names.bin", "admin_polygons.bin",
                     "admin_rings.bin", "admin_tags.bin", "arc_index.bin", "arc_vertices.bin", "attribution.json",
                     "place_cells.bin", "place_hidden.bin", "place_nodes.bin", "place_tags.bin",
                     "postal_cities.bin", "postcode_grid.bin", "strings_core.bin", "strings_layout.json", "strings_tags_core.bin"];
        let minimal: Vec<RegionSelection> = template_selections(&v).into_iter()
            .filter(|s| s.mode == "admin-minimal" && s.region == "europe" && s.names == "all")
            .collect();
        assert!(!minimal.is_empty());
        for s in minimal {
            assert_eq!(s.poi_tier, "none", "{:?}", s);
            let ResolvedFiles { paths, optional, .. } = resolve_files(&c, &s).unwrap();
            let dir = "europe/admin-minimal/";
            let mut in_dir: Vec<&str> = paths.iter().filter_map(|p| p.strip_prefix(dir)).map(basename).collect();
            in_dir.sort_unstable();
            assert_eq!(in_dir, files, "{:?}", s);
            // A region of no grid has no postcode_grid.bin in its manifest: the dir's is optional.
            assert!(optional.contains(&format!("{dir}postcode_grid.bin")), "{:?}", s);
            let stray: Vec<&String> = paths.iter()
                .filter(|p| p.starts_with("europe/quality/") || p.contains("/poi/"))
                .collect();
            assert!(stray.is_empty(), "{:?}: {:?}", s, stray);
        }
    }

    // Downloads land flat by name in the region dir or in the sub-dir their
    // component names, so a selection taking two copies of an admin geometry
    // file for one dir, or a .bin name twice in one, would mix two sets of
    // arcs. The water dir's are the water tier's, never the boundaries'.
    #[test]
    fn template_selections_take_each_admin_geometry_file_once_from_their_dir() {
        let (v, c) = template();
        for s in template_selections(&v) {
            let resolved = resolve_files(&c, &s).unwrap();
            let paths = &resolved.paths;
            let dir = match s.mode.as_str() {
                "admin-minimal" => format!("{}/admin-minimal/", s.region),
                _ => format!("{}/quality/{}/", s.region, s.quality),
            };
            // The postal cities, once, from the mode's own dir, and optional: a region of no US
            // ZIP has none.
            let mode_dir = format!("{}/{}/", s.region, s.mode);
            let postal = format!("{mode_dir}postal_cities.bin");
            let tables: Vec<&String> = paths.iter().filter(|p| basename(p) == "postal_cities.bin").collect();
            assert_eq!(tables, [&postal], "{:?}", s);
            assert!(resolved.optional.contains(&postal), "{:?}", s);
            let water_dir = match s.water.as_str() {
                "none" => None,
                "all-exact" => Some(format!("{}/water/all/exact/", s.region)),
                tier => Some(format!("{}/water/{tier}/simplified/", s.region)),
            };
            for name in std::iter::once("admin_polygons.bin").chain(query_server::ADMIN_GEOMETRY_FILES) {
                let copies: Vec<&String> = paths.iter().filter(|p| resolved.dest(p) == name).collect();
                assert_eq!(copies, [&format!("{dir}{name}")], "{:?}", s);
                let water = format!("{}/{name}", query_server::WATER_DIR);
                let copies: Vec<String> = paths.iter().filter(|p| resolved.dest(p) == water).cloned().collect();
                assert_eq!(copies, water_dir.iter().map(|d| format!("{d}{name}")).collect::<Vec<_>>(), "{:?}", s);
            }
            let mut bins: Vec<&str> = paths.iter().map(|p| resolved.dest(p)).filter(|n| n.ends_with(".bin")).collect();
            let count = bins.len();
            bins.sort_unstable();
            bins.dedup();
            assert_eq!(bins.len(), count, "{:?}: {:?}", s, paths);
            // The keyhole geometry files arcs replaced.
            let stale: Vec<&String> = paths.iter()
                .filter(|p| ["admin_vertices.bin", "postal_polygons.bin", "postal_vertices.bin"].contains(&basename(p)))
                .collect();
            assert!(stale.is_empty(), "{:?}: {:?}", s, stale);
        }
    }

    #[test]
    fn the_default_configuration_is_a_selection_the_template_allows() {
        let (v, c) = template();
        let d = crate::region_state::Configuration::default();
        let s = d.selection("europe");

        for (axis, value) in [("mode", &d.mode), ("quality", &d.quality), ("poi_tier", &d.poi_tier), ("water", &d.water), ("names", &d.names)] {
            assert!(axis_values(&v, axis).contains(value), "{axis} {value}");
        }
        assert!(allowed(&v, &s));
        assert!(resolve_files(&c, &s).unwrap().paths.iter().any(|p| p == &format!("europe/quality/{}/arc_vertices.bin", d.quality)));
    }

    async fn download(bucket: &TestBucket, s: &RegionSelection, root: &Path) -> Result<(), DownloadError> {
        download_region(&reqwest::Client::new(), &bucket.url, &bucket.manifest, s, root, |_| {}).await.map(drop)
    }

    // Skipping a value the build lacks fetched the rest of the selection and
    // succeeded: a q2.5 selection got no admin geometry, and install failed.
    #[tokio::test]
    async fn a_download_of_a_value_the_build_lacks_fails_naming_it_before_fetching_a_file() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        for (s, error) in [
            (sel("europe", "admin", "q2.5", "none"),
             "this build has no quality \"q2.5\"; it offers quality: exact, simplified"),
            (sel("europe", "ful", "simplified", "major"),
             "this build has no mode \"ful\"; it offers mode: admin, admin-minimal, full, no-addresses"),
        ] {
            let root = ScratchDir::new();

            let got = download(&bucket, &s, root.path()).await.map_err(|e| e.to_string());

            assert_eq!(got, Err(error.to_string()), "{s:?}");
            assert!(!root.path().join(&s.region).exists(), "{s:?}");
        }
        assert_eq!(bucket.files_served(), 0);
    }

    // A selection the build's constraints rule out never loads right:
    // admin-minimal/ holds polygon slots and strings of its own, which a POI
    // tier's parents and names don't point into. Its download fails naming
    // the constraint before it fetches a file; one the constraints allow
    // downloads.
    #[tokio::test]
    async fn a_download_of_a_selection_the_constraints_rule_out_fails_naming_one_before_fetching_a_file() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let root = ScratchDir::new();

        let got = download(&bucket, &sel("europe", "admin-minimal", "simplified", "major"), root.path()).await.map_err(|e| e.to_string());

        assert_eq!(got, Err("this build's constraint admin-minimal-needs-no-poi rules the selection out: Admin minimal is the smallest \
                             set, without POIs; for landmarks, admin mode adds postcodes and suburbs too.".to_string()));
        assert!(!root.path().join("europe").exists());
        assert_eq!(bucket.files_served(), 0);
        download(&bucket, &sel("europe", "admin-minimal", "simplified", "none"), root.path()).await.unwrap();
        assert!(bucket.files_served() > 0);
    }

    #[tokio::test]
    async fn a_download_naming_a_component_the_manifest_lacks_fails_before_fetching_a_file() {
        let bucket = test_bucket::serve(serde_json::json!({
            "mode.full": { "files": ["{region}/full/a.bin"], "variants": [{ "component": "full/alone" }] },
            "quality.simplified": {},
            "poi_tier.none": {},
            "water.none": {}
        })).await;
        let root = ScratchDir::new();

        let got = download(&bucket, &sel("europe", "full", "simplified", "none"), root.path()).await.map_err(|e| e.to_string());

        assert_eq!(got, Err("the manifest names component \"full/alone\" but does not define it".to_string()));
        assert_eq!(bucket.files_served(), 0);
    }

    use crate::test_bucket::held;

    /// What a download of `s` should leave in its region dir: each file the
    /// bucket has, by its place (its name, under its component's dir), the
    /// ledger naming each one's sha256, the build's stamp and, on unix, the
    /// empty download lock file.
    fn files_of(bucket: &TestBucket, s: &RegionSelection) -> BTreeMap<String, Vec<u8>> {
        let resolved = resolve_files(&bucket.manifest, s).unwrap();
        let mut want: BTreeMap<String, Vec<u8>> = resolved.paths.iter()
            .filter(|p| bucket.manifest.files.contains_key(*p))
            .map(|p| (resolved.dest(p).to_string(), bucket.file(p).to_vec()))
            .collect();
        let ledger: String = want.iter().map(|(name, bytes)| format!("{name} {}\n", sha256_of(bytes))).collect();
        want.insert(FILE_LEDGER.into(), ledger.into_bytes());
        want.insert(BUILD_STAMP.into(), stamp_text(test_bucket::DATE, &bucket.url, s).into_bytes());
        if cfg!(unix) {
            want.insert(DOWNLOAD_LOCK.into(), Vec::new());
        }
        want
    }

    // The checks refuse no selection the template allows, nor a preset's, and
    // each gets the bucket's files byte for byte, its transport units' among
    // them.
    #[tokio::test]
    async fn every_template_selection_downloads_its_files_byte_for_byte() {
        let (v, _) = template();
        let bucket = test_bucket::serve(v["components"].clone()).await;
        let mut units = 0;
        for s in template_selections(&v) {
            let root = ScratchDir::new();

            download(&bucket, &s, root.path()).await.unwrap_or_else(|e| panic!("{s:?}: {e}"));

            let got = held(&root.path().join(&s.region));
            for name in ["admin_cells.bin", "strings_layout.json", "admin_polygons.bin"].into_iter().chain(query_server::ADMIN_GEOMETRY_FILES) {
                assert!(got.contains_key(name), "{s:?} {name}");
            }
            assert!(got == files_of(&bucket, &s), "{s:?}: {:?}", got.keys().collect::<Vec<_>>());
            units += resolve_files(&bucket.manifest, &s).unwrap().paths.iter().filter(|p| bucket.manifest.files.get(*p).is_some_and(|f| f.unit.is_some())).count();
        }
        assert!(units > 0);
    }

    // An update of the everything selection fetches only the files whose
    // bytes changed: a host file and a file of the full index, which no patch
    // covers, as any other.
    #[tokio::test]
    async fn an_update_of_the_everything_selection_fetches_only_its_changed_host_and_index_files() {
        let (v, _) = template();
        let bucket = test_bucket::serve(v["components"].clone()).await;
        let s = template_selections(&v).into_iter().find(|s| s.poi_tier == "everything").unwrap();
        let root = ScratchDir::new();
        let dir = root.path().join(&s.region);
        download(&bucket, &s, root.path()).await.unwrap();
        let changed = ["street_tags.host", "full-search/addr.post"];
        let mut ledger = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap();
        for name in changed {
            let older: Vec<u8> = std::fs::read(dir.join(name)).unwrap().iter().map(|b| b ^ 0x5a).collect();
            ledger.push_str(&format!("{name} {}\n", sha256_of(&older)));
            std::fs::write(dir.join(name), older).unwrap();
        }
        std::fs::write(dir.join(FILE_LEDGER), ledger).unwrap();
        std::fs::write(dir.join(BUILD_STAMP), "2025-12-01").unwrap();
        let served = bucket.files_served();

        download(&bucket, &s, root.path()).await.unwrap();

        assert_eq!(bucket.files_served() - served, changed.len());
        assert!(held(&dir) == files_of(&bucket, &s));
    }

    // A unit's files come down together, each to its sha256: the unit once
    // for all of them, counted once in the bytes.
    #[tokio::test]
    async fn a_unit_is_fetched_once_for_all_its_files() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = sel("europe", "admin", "simplified", "major");
        let root = ScratchDir::new();
        let seen = std::sync::Mutex::new(Vec::new());

        download_region(&reqwest::Client::new(), &bucket.url, &bucket.manifest, &s, root.path(), |p| seen.lock().unwrap().push(p)).await.unwrap();

        let paths: Vec<_> = resolve_files(&bucket.manifest, &s).unwrap().paths.into_iter()
            .filter(|p| bucket.manifest.files.contains_key(p)).collect();
        let units: BTreeSet<&str> = paths.iter().filter_map(|p| bucket.manifest.files[p].unit.as_deref()).collect();
        assert_eq!(units, BTreeSet::from(["europe/admin/places.tt.zst", "europe/poi/major/pois.tt.zst",
                                          "europe/quality/simplified/admin_polygons.tt.zst", "europe/quality/simplified/arcs.tt.zst",
                                          "europe/islands/admin/admin_polygons.tt.zst", "europe/islands/admin/arcs.tt.zst",
                                          "europe/antarctic-land/simplified/admin_polygons.tt.zst", "europe/antarctic-land/simplified/arcs.tt.zst"]));
        let plain = paths.iter().filter(|p| bucket.manifest.files[*p].unit.is_none()).count();
        assert_eq!(bucket.files_served(), plain + units.len());
        let bytes: u64 = paths.iter().filter_map(|p| bucket.manifest.files[p].size_zst).sum::<u64>()
            + units.iter().map(|u| bucket.manifest.units[*u].size).sum::<u64>();
        let last = seen.lock().unwrap().last().cloned().unwrap();
        assert_eq!((last.files_done, last.files_total, last.bytes_done, last.bytes_total), (paths.len(), paths.len(), bytes, bytes));
        assert!(held(&root.path().join("europe")) == files_of(&bucket, &s));
    }

    // Resume: a unit whose files are all there at their size is not fetched
    // again; one that lost a file is, for all of them.
    #[tokio::test]
    async fn a_unit_is_fetched_again_only_when_one_of_its_files_is_missing() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = sel("europe", "admin-minimal", "simplified", "none");
        let root = ScratchDir::new();
        download(&bucket, &s, root.path()).await.unwrap();
        let served = bucket.files_served();

        download(&bucket, &s, root.path()).await.unwrap();
        assert_eq!(bucket.files_served(), served);

        std::fs::remove_file(root.path().join("europe/place_nodes.bin")).unwrap();
        download(&bucket, &s, root.path()).await.unwrap();
        assert_eq!(bucket.files_served(), served + 1);
        assert!(held(&root.path().join("europe")) == files_of(&bucket, &s));
    }

    /// The names whose bytes differ between two region dirs' files, or that
    /// one lacks.
    fn differing(got: &BTreeMap<String, Vec<u8>>, want: &BTreeMap<String, Vec<u8>>) -> Vec<String> {
        got.keys().chain(want.keys()).collect::<BTreeSet<_>>().into_iter().filter(|n| got.get(*n) != want.get(*n)).cloned().collect()
    }

    fn sha256_of(bytes: &[u8]) -> String {
        lower_hex(&Sha256::digest(bytes))
    }

    /// The region dir of `s` under `root` as a download of an older build
    /// left it: each file of the size the bucket's has, of other bytes, the
    /// ledger naming those, and that build's stamp.
    fn older_build(bucket: &TestBucket, s: &RegionSelection, root: &Path) {
        let dir = root.join(&s.region);
        std::fs::create_dir_all(&dir).unwrap();
        let mut ledger = String::new();
        for (name, bytes) in files_of(bucket, s) {
            match name.as_str() {
                BUILD_STAMP => std::fs::write(dir.join(name), "2025-12-01").unwrap(),
                FILE_LEDGER | DOWNLOAD_LOCK => {}
                _ => {
                    let older: Vec<u8> = bytes.iter().map(|b| b ^ 0x5a).collect();
                    ledger.push_str(&format!("{name} {}\n", sha256_of(&older)));
                    std::fs::create_dir_all(dir.join(&name).parent().unwrap()).unwrap();
                    std::fs::write(dir.join(name), older).unwrap();
                }
            }
        }
        std::fs::write(dir.join(FILE_LEDGER), ledger).unwrap();
    }

    /// The last line the ledger in `dir` holds for each of `names`.
    fn ledger_lines(dir: &Path, names: &[&str]) -> Vec<String> {
        let text = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap();
        names.iter().map(|n| text.lines().filter(|l| l.split(' ').next() == Some(*n)).last().unwrap_or("").to_string()).collect()
    }

    /// The bucket's build, the object at `object` (a unit, or a file's
    /// .zst) of one bad byte: its download fails, those of the objects
    /// before it in path order come down.
    async fn failing_at(object: &'static str) -> TestBucket {
        test_bucket::serve_tampered(test_bucket::template_components(), move |path, bytes| {
            if path == object {
                let at = bytes.len() - 1;
                bytes[at] ^= 0x10;
            }
        }).await
    }

    /// A unit of the selection the tests below download, in the middle of
    /// its fetches in path order.
    const FAILING_UNIT: &str = "europe/poi/major/pois.tt.zst";

    // A download of a fresh build over the dir of an older one that fails
    // part-way leaves the dir stamped with neither; retried, it leaves none
    // of the older build's files, not even those of the size the fresh
    // build's have.
    #[tokio::test]
    async fn a_fresh_builds_download_that_failed_part_way_leaves_no_older_file_once_retried() {
        let s = sel("europe", "admin", "simplified", "major");
        let (failing, bucket) = (failing_at(FAILING_UNIT).await, test_bucket::serve(test_bucket::template_components()).await);
        let root = ScratchDir::new();
        older_build(&bucket, &s, root.path());

        let failed = download(&failing, &s, root.path()).await.map_err(|e| e.to_string());
        let stamped = std::fs::read_to_string(root.path().join("europe").join(BUILD_STAMP)).ok();
        download(&bucket, &s, root.path()).await.unwrap();

        assert!(failed.as_ref().is_err_and(|e| e.starts_with(&format!("transport unit {FAILING_UNIT}: "))), "{failed:?}");
        assert_eq!(differing(&held(&root.path().join("europe")), &files_of(&bucket, &s)), Vec::<String>::new());
        assert_eq!(stamped, None);
    }

    // The stamp goes before the first fetch can replace a file, and the
    // ledger marks a fetch's files unknown before it starts: a download that
    // fails on its first fetch leaves no stamp, and that file unknown.
    #[tokio::test]
    async fn a_download_that_failed_on_its_first_fetch_leaves_no_stamp_and_its_file_unknown() {
        let s = sel("europe", "admin", "simplified", "major");
        let failing = failing_at("europe/admin/admin_cells.bin.zst").await;
        let root = ScratchDir::new();
        older_build(&failing, &s, root.path());
        let dir = root.path().join("europe");

        let failed = download(&failing, &s, root.path()).await.map_err(|e| e.to_string());

        assert!(failed.as_ref().is_err_and(|e| e.starts_with("sha256 mismatch on europe/admin/admin_cells.bin: ")), "{failed:?}");
        assert_eq!(failing.files_served(), 1);
        assert_eq!(ledger_lines(&dir, &["admin_cells.bin"]), ["admin_cells.bin -"]);
        assert!(!dir.join(BUILD_STAMP).exists());
    }

    // The ledger is made before the stamp or any file goes: a download that
    // can't make its ledger (a link in its place to a dir that isn't there)
    // fails having fetched nothing, the dir stamped with its build still and
    // holding the files its selection doesn't take. A switch from poi tier
    // major to none, over an older build's files.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_download_that_cant_make_its_ledger_fails_before_it_removes_the_stamp_or_a_file() {
        let (before, after) = (sel("europe", "admin", "simplified", "major"), sel("europe", "admin", "simplified", "none"));
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (theirs, _) = not_taken(&bucket, &before, &after);
        let root = ScratchDir::new();
        older_build(&bucket, &before, root.path());
        let dir = root.path().join("europe");
        let ledger = dir.join(FILE_LEDGER);
        std::fs::remove_file(&ledger).unwrap();
        std::os::unix::fs::symlink("missing/ledger", &ledger).unwrap();

        let failed = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());

        assert!(failed.as_ref().is_err_and(|e| e.starts_with(&format!("I/O error: write {}: ", ledger.display()))), "{failed:?}");
        assert_eq!(bucket.files_served(), 0);
        let left: Vec<&String> = theirs.iter().filter(|n| dir.join(n).exists()).collect();
        let stamp = std::fs::read_to_string(dir.join(BUILD_STAMP)).ok();
        assert_eq!((stamp.as_deref(), left), (Some("2025-12-01"), theirs.iter().collect()));
    }

    // A download into a dir that holds all of the selection, stamped with
    // the build, fetches nothing and writes nothing: not the stamp, nor the
    // ledger, though it holds more than a line a file. A file written under
    // a temp name and renamed into place, of the same bytes, is another
    // inode.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_download_with_nothing_to_fetch_writes_nothing() {
        use std::io::Write;
        use std::os::unix::fs::MetadataExt;
        let s = sel("europe", "admin", "simplified", "major");
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let root = ScratchDir::new();
        download(&bucket, &s, root.path()).await.unwrap();
        let dir = root.path().join("europe");
        let sha256 = &bucket.manifest.files["europe/admin/admin_cells.bin"].sha256;
        let mut ledger = std::fs::OpenOptions::new().append(true).open(dir.join(FILE_LEDGER)).unwrap();
        write!(ledger, "admin_cells.bin -\nadmin_cells.bin {sha256}\n").unwrap();
        let entries = || -> Vec<(String, u64, std::time::SystemTime, Vec<u8>)> {
            held(&dir).into_iter().map(|(name, bytes)| {
                let meta = dir.join(&name).metadata().unwrap();
                (name, meta.ino(), meta.modified().unwrap(), bytes)
            }).collect()
        };
        let (before, served) = (entries(), bucket.files_served());

        download(&bucket, &s, root.path()).await.unwrap();

        assert_eq!(bucket.files_served(), served);
        assert!(entries() == before);
    }

    // A download with nothing to fetch into a dir whose stamp doesn't name
    // the build, the bucket and the selection (one killed once its last
    // fetch was in, before the stamp; one stamped with an older build, or
    // naming another bucket or selection, as a download from another bucket
    // of the same files, or of another selection taking them, leaves it)
    // fetches nothing, rewrites the ledger with a line a file and stamps the
    // dir.
    #[tokio::test]
    async fn a_download_with_nothing_to_fetch_into_a_dir_not_stamped_with_its_build_stamps_it() {
        use std::io::Write;
        let s = sel("europe", "admin", "simplified", "major");
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let other_tier = RegionSelection { poi_tier: "all".into(), ..s.clone() };
        let others = [
            "2025-12-01".to_string(),
            stamp_text("2025-12-01", &bucket.url, &s),
            stamp_text(test_bucket::DATE, "http://another.bucket", &s),
            stamp_text(test_bucket::DATE, &bucket.url, &other_tier),
        ];
        for stamp in std::iter::once(None).chain(others.iter().map(Some)) {
            let root = ScratchDir::new();
            download(&bucket, &s, root.path()).await.unwrap();
            let dir = root.path().join("europe");
            match stamp {
                None => std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap(),
                Some(text) => std::fs::write(dir.join(BUILD_STAMP), text).unwrap(),
            }
            let sha256 = &bucket.manifest.files["europe/admin/admin_cells.bin"].sha256;
            let mut ledger = std::fs::OpenOptions::new().append(true).open(dir.join(FILE_LEDGER)).unwrap();
            write!(ledger, "admin_cells.bin -\nadmin_cells.bin {sha256}\n").unwrap();
            let served = bucket.files_served();

            download(&bucket, &s, root.path()).await.unwrap();

            assert_eq!(bucket.files_served(), served, "{stamp:?}");
            assert!(held(&dir) == files_of(&bucket, &s), "{stamp:?}");
        }
    }

    /// How many fetches of `s` a retry makes once a download that stopped at
    /// the fetch at `at` put those before it in place: that one and those
    /// after it, but those whose files all came down, to their places,
    /// before it (a region's JSON files, alike in each of its dirs).
    fn fetched_on_retry(bucket: &TestBucket, s: &RegionSelection, at: &str) -> usize {
        let resolved = resolve_files(&bucket.manifest, s).unwrap();
        let paths: Vec<&String> = resolved.paths.iter().filter(|p| bucket.manifest.files.contains_key(*p)).collect();
        let all = fetches(&bucket.manifest, &resolved, &paths).unwrap();
        let i = all.iter().position(|f| f.path() == at).unwrap();
        let before: BTreeSet<&str> = all[..i].iter().flat_map(|f| f.files()).map(|f| f.dest).collect();
        all[i..].iter().filter(|f| !f.files().iter().all(|g| before.contains(g.dest))).count()
    }

    // The retry fetches again only what had not come down: the object that
    // failed and those after it.
    #[tokio::test]
    async fn a_retry_of_a_fresh_builds_download_fetches_only_what_had_not_come_down() {
        let s = sel("europe", "admin", "simplified", "major");
        let (failing, bucket) = (failing_at(FAILING_UNIT).await, test_bucket::serve(test_bucket::template_components()).await);
        let (root, whole) = (ScratchDir::new(), ScratchDir::new());
        download(&bucket, &s, whole.path()).await.unwrap();
        let all = bucket.files_served();
        older_build(&bucket, &s, root.path());
        assert!(download(&failing, &s, root.path()).await.is_err());
        let came_down = failing.files_served() - 1;

        download(&bucket, &s, root.path()).await.unwrap();

        let retried = fetched_on_retry(&bucket, &s, FAILING_UNIT);
        assert!(came_down > 0 && retried > 1 && came_down + retried <= all, "{came_down} and {retried} of {all}");
        assert_eq!(bucket.files_served() - all, retried);
        assert!(held(&root.path().join("europe")) == files_of(&bucket, &s));
    }

    // A download stopped as a kill would once a fetch is in place, before
    // the ledger names its files, leaves them unknown and no stamp; the
    // retry fetches that fetch again and those after it, not those before.
    // The pois unit, and the water dir's arcs unit, which decodes into it.
    #[tokio::test]
    async fn a_download_stopped_once_a_fetch_was_in_fetches_it_again_on_retry() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        for (s, unit, files) in [
            (sel("europe", "admin", "simplified", "major"), FAILING_UNIT, ["poi_records.bin", "poi_vertices.bin"]),
            (wet("europe", "admin", "simplified", "none", "all"), "europe/water/all/simplified/arcs.tt.zst", ["water/arc_index.bin", "water/arc_vertices.bin"]),
        ] {
            let (root, whole) = (ScratchDir::new(), ScratchDir::new());
            let before = bucket.files_served();
            download(&bucket, &s, whole.path()).await.unwrap();
            let all = bucket.files_served() - before;
            older_build(&bucket, &s, root.path());
            let dir = root.path().join("europe");
            STOP_ONCE_FETCHED.set(Some(unit));

            let stopped = download(&bucket, &s, root.path()).await.map_err(|e| e.to_string());
            let came_down = bucket.files_served() - before - all;
            let (lines, stamped) = (ledger_lines(&dir, &files), dir.join(BUILD_STAMP).exists());
            download(&bucket, &s, root.path()).await.unwrap();

            assert_eq!(stopped, Err(format!("I/O error: stopped once {unit} was in place")));
            assert_eq!(lines, files.map(|f| format!("{f} -")));
            assert!(!stamped, "{unit}");
            let retried = fetched_on_retry(&bucket, &s, unit);
            assert!(came_down > 1 && retried > 1 && came_down + retried <= all + 1, "{unit}: {came_down} and {retried} of {all}");
            assert_eq!(bucket.files_served() - before - all - came_down, retried, "{unit}");
            assert!(held(&dir) == files_of(&bucket, &s), "{unit}");
        }
    }

    // A water value's files go in the region dir's water/, the ledger naming
    // each there, its units decoded into it: beside the boundaries' files of
    // the same names, which stay the quality dir's.
    #[tokio::test]
    async fn a_water_dirs_files_go_in_the_water_dir_beside_the_boundaries() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = wet("europe", "admin", "simplified", "none", "all");
        let root = ScratchDir::new();
        let dir = root.path().join("europe");

        download(&bucket, &s, root.path()).await.unwrap();

        let got = held(&dir);
        for name in query_server::WATER_FILES.iter().chain(&["attribution.json"]) {
            assert_eq!(got.get(&format!("water/{name}")).map(Vec::as_slice), Some(bucket.file(&format!("europe/water/all/simplified/{name}"))), "{name}");
        }
        for name in ["admin_polygons.bin", "admin_rings.bin", "arc_index.bin", "arc_vertices.bin"] {
            assert_eq!(got.get(name).map(Vec::as_slice), Some(bucket.file(&format!("europe/quality/simplified/{name}"))), "{name}");
        }
        let units: BTreeSet<&str> = resolve_files(&bucket.manifest, &s).unwrap().paths.iter()
            .filter(|p| p.starts_with("europe/water/"))
            .filter_map(|p| bucket.manifest.files[p].unit.as_deref())
            .collect();
        assert_eq!(units, BTreeSet::from(["europe/water/all/simplified/admin_polygons.tt.zst", "europe/water/all/simplified/arcs.tt.zst"]));
        let sha256 = &bucket.manifest.files["europe/water/all/simplified/arc_index.bin"].sha256;
        assert_eq!(ledger_lines(&dir, &["water/arc_index.bin"]), [format!("water/arc_index.bin {sha256}")]);
        assert!(got == files_of(&bucket, &s));
    }

    // A switch between water values replaces the water dir's files with the
    // new value's; a switch to none removes them, their ledger lines with
    // them, and the boundaries' files stay. Exact boundaries, which exact
    // shores go with.
    #[tokio::test]
    async fn a_switch_of_water_leaves_the_water_dir_holding_the_new_values_files_only() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let root = ScratchDir::new();
        let dir = root.path().join("europe");
        for water in ["all", "all-exact", "none", "major", "none"] {
            let s = wet("europe", "admin", "exact", "none", water);

            download(&bucket, &s, root.path()).await.unwrap();

            assert_eq!(differing(&held(&dir), &files_of(&bucket, &s)), Vec::<String>::new(), "{water}");
            let ledger = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap();
            assert_eq!(ledger.lines().any(|l| l.starts_with("water/")), water != "none", "{water}: {ledger}");
        }
    }

    #[tokio::test]
    async fn switching_the_name_tier_replaces_its_flat_file() {
        let bucket = test_bucket::serve(serde_json::json!({
            "mode.admin": { "files": ["{region}/admin/admin_cells.bin"] },
            "quality.simplified": {},
            "poi_tier.none": {},
            "water.none": {},
            "names.en": { "files": ["{region}/admin/names-en/aliases.bin"] },
            "names.all": { "files": ["{region}/admin/names-all/aliases.bin"] }
        })).await;
        let root = ScratchDir::new();
        let all = sel("europe", "admin", "simplified", "none");
        for names in ["en", "all", "en"] {
            let s = RegionSelection { names: names.into(), ..all.clone() };
            download(&bucket, &s, root.path()).await.unwrap();
            let dir = root.path().join(&s.region);
            assert_eq!(std::fs::read(dir.join("aliases.bin")).unwrap(),
                       bucket.file(&format!("europe/admin/names-{names}/aliases.bin")));
            assert_eq!(stamped_source(&std::fs::read_to_string(dir.join(BUILD_STAMP)).unwrap(), "europe"),
                       Some((bucket.url.clone(), s)));
        }
    }

    // A switch to no water removes the water dir's files of the build's
    // names though no ledger names them (it was lost, or the dir laid out by
    // hand), the dir stamped with the build or not; a file of another name
    // stays.
    #[tokio::test]
    async fn a_switch_to_no_water_removes_the_water_files_no_ledger_names() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (before, after) = (wet("europe", "admin", "simplified", "none", "all"), sel("europe", "admin", "simplified", "none"));
        for stamped in [true, false] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &before, root.path()).await.unwrap();
            std::fs::remove_file(dir.join(FILE_LEDGER)).unwrap();
            if !stamped {
                std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
            }
            std::fs::write(dir.join("water/notes.txt"), "not the build's").unwrap();

            download(&bucket, &after, root.path()).await.unwrap();

            let mut want = files_of(&bucket, &after);
            want.insert("water/notes.txt".into(), b"not the build's".to_vec());
            assert_eq!(differing(&held(&dir), &want), Vec::<String>::new(), "stamped: {stamped}");
        }
    }

    // A file goes by its place: a name the build has only in the water dir
    // (water_meta.json; attribution.json is the mode dir's credit too) is no
    // name of the region dir's, and a file of it there stays, as one of
    // another name does, the selection taking water or not. A dir whose
    // ledger was lost.
    #[tokio::test]
    async fn a_name_the_build_has_only_in_the_water_dir_is_no_name_of_the_region_dirs() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let before = wet("europe", "admin", "simplified", "none", "all");
        let theirs = [("water_meta.json", "the operator's")];
        for after in [before.clone(), sel("europe", "admin", "simplified", "none")] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &before, root.path()).await.unwrap();
            std::fs::remove_file(dir.join(FILE_LEDGER)).unwrap();
            for (name, bytes) in theirs {
                std::fs::write(dir.join(name), bytes).unwrap();
            }

            download(&bucket, &after, root.path()).await.unwrap();

            let mut want = files_of(&bucket, &after);
            want.extend(theirs.map(|(name, bytes)| (name.to_string(), bytes.as_bytes().to_vec())));
            assert_eq!(differing(&held(&dir), &want), Vec::<String>::new(), "water {}", after.water);
        }
    }

    // A file's fetch killed part way leaves its file in the fetch dir beside
    // its place (FETCH_DIR), which holds the downloader's mark from before
    // the fetch began (FETCH_MARK), and the ledger naming the file unknown.
    // A download whose selection no longer takes the file removes the fetch
    // dir with it: a switch to no water after a fetch of the water dir's
    // admin_cells.bin was killed, and one to no POIs after a fetch of
    // poi_cells.bin was. The fetch dir is laid out as the fetch left it
    // while the bucket held its body back half way, the file's first bytes
    // in it.
    #[tokio::test]
    async fn a_switch_removes_the_temp_file_of_a_killed_fetch_of_a_file_it_doesnt_take() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        for (before, after, killed, object) in [
            (wet("europe", "admin", "simplified", "none", "all"), sel("europe", "admin", "simplified", "none"), "water/admin_cells.bin", "europe/water/all/simplified/admin_cells.bin.zst"),
            (sel("europe", "admin", "simplified", "major"), sel("europe", "admin", "simplified", "none"), "poi_cells.bin", "europe/poi/major/poi_cells.bin.zst"),
        ] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            let fetches = dir.join(killed).parent().unwrap().join(FETCH_DIR);
            let holding = bucket.hold(object);
            let downloading = download(&bucket, &before, root.path());
            tokio::pin!(downloading);
            let left = tokio::select! {
                got = &mut downloading => panic!("done while the bucket held {object} back: {got:?}"),
                () = holding.reached() => held(&fetches),
            };
            drop(holding);
            downloading.await.unwrap();
            let ledger = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap();
            std::fs::write(dir.join(FILE_LEDGER), format!("{ledger}{killed} -\n")).unwrap();
            std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
            std::fs::create_dir_all(&fetches).unwrap();
            for (name, bytes) in &left {
                std::fs::write(fetches.join(name), bytes).unwrap();
            }
            std::fs::write(fetches.join(basename(killed)), "the first bytes of a fetch").unwrap();

            download(&bucket, &after, root.path()).await.unwrap();

            assert!(left.contains_key(FETCH_MARK), "{killed}: {:?}", left.keys().collect::<Vec<_>>());
            assert_eq!(differing(&held(&dir), &files_of(&bucket, &after)), Vec::<String>::new(), "{killed}");
        }
    }

    /// What is in a dir and in its sub-dirs, by place: a file's bytes, and
    /// where a link points (not followed), after "-> ".
    fn places(dir: &Path) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        for e in std::fs::read_dir(dir).unwrap().map(|e| e.unwrap()) {
            let (name, kind) = (e.file_name().into_string().unwrap(), e.file_type().unwrap());
            if kind.is_symlink() {
                out.insert(name, format!("-> {}", std::fs::read_link(e.path()).unwrap().display()).into_bytes());
            } else if kind.is_dir() {
                out.extend(places(&e.path()).into_iter().map(|(n, b)| (format!("{name}/{n}"), b)));
            } else {
                out.insert(name, std::fs::read(e.path()).unwrap());
            }
        }
        out
    }

    // A fetch dir's place holds the downloader's own dir, which a download
    // removes with all it holds, or nothing. A dir there that holds files
    // but not the downloader's mark (FETCH_MARK, holding FETCH_MARK_TEXT),
    // as an operator's notes in a dir of that name, beside a file of their
    // own by the mark's name or beside the start of the mark's text, or a
    // mark with more after its text, or a file or a link there, fails a
    // download that would change the region dir before it changes anything,
    // naming the place. Here a switch to water all in a dir of no water: the
    // dir stays as it was, its stamp and ledger too, what a link points at
    // as well, and nothing is fetched.
    #[tokio::test]
    async fn a_download_fails_on_what_isnt_its_own_at_a_fetch_dirs_place_changing_nothing() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (none, all) = (sel("europe", "admin", "simplified", "none"), wet("europe", "admin", "simplified", "none", "all"));
        type LayOut = fn(&Path, &Path, &str);
        let notes: LayOut = |dir, _, at| {
            std::fs::create_dir(dir.join(at)).unwrap();
            std::fs::write(dir.join(at).join("notes.txt"), "an operator's notes").unwrap();
        };
        let file: LayOut = |dir, _, at| std::fs::write(dir.join(at), "an operator's notes").unwrap();
        let theirs_marked: LayOut = |dir, _, at| {
            std::fs::create_dir(dir.join(at)).unwrap();
            std::fs::write(dir.join(at).join(FETCH_MARK), "an operator's file").unwrap();
            std::fs::write(dir.join(at).join("notes.txt"), "an operator's notes").unwrap();
        };
        let cut_mark_beside_notes: LayOut = |dir, _, at| {
            std::fs::create_dir(dir.join(at)).unwrap();
            std::fs::write(dir.join(at).join(FETCH_MARK), &FETCH_MARK_TEXT[..20]).unwrap();
            std::fs::write(dir.join(at).join("notes.txt"), "an operator's notes").unwrap();
        };
        let mark_and_more: LayOut = |dir, _, at| {
            std::fs::create_dir(dir.join(at)).unwrap();
            std::fs::write(dir.join(at).join(FETCH_MARK), format!("{FETCH_MARK_TEXT}and an operator's notes")).unwrap();
        };
        let mut cases: Vec<(&str, LayOut)> = vec![
            (".fetching", notes),
            ("water/.fetching", notes),
            (".fetching", file),
            (".fetching", theirs_marked),
            ("water/.fetching", theirs_marked),
            (".fetching", cut_mark_beside_notes),
            ("water/.fetching", mark_and_more),
        ];
        #[cfg(unix)]
        {
            let link: LayOut = |dir, other, at| std::os::unix::fs::symlink(other.join("theirs"), dir.join(at)).unwrap();
            cases.extend([(".fetching", link), ("water/.fetching", link)]);
        }
        for (at, lay_out) in cases {
            let (root, other) = (ScratchDir::new(), ScratchDir::new());
            let dir = root.path().join("europe");
            download(&bucket, &none, root.path()).await.unwrap();
            std::fs::create_dir_all(other.path().join("theirs")).unwrap();
            std::fs::write(other.path().join("theirs/notes.txt"), "an operator's notes").unwrap();
            std::fs::create_dir_all(dir.join("water")).unwrap();
            lay_out(&dir, other.path(), at);
            let (before, theirs, served) = (places(&dir), held(other.path()), bucket.files_served());

            let got = download(&bucket, &all, root.path()).await.map_err(|e| e.to_string());

            let case = format!("{at}: {:?}", before.keys().filter(|n| n.starts_with(at)).collect::<Vec<_>>());
            let want = format!("I/O error: {} is none of the downloader's, whose fetch dir holds a {FETCH_MARK} of the downloader's own text, or nothing: a download removes nothing there", dir.join(at).display());
            assert_eq!(got, Err(want), "{case}");
            assert!(places(&dir) == before, "{case}: {:?}", places(&dir).keys().collect::<Vec<_>>());
            assert!(held(other.path()) == theirs, "{case}");
            assert_eq!(bucket.files_served(), served, "{case}");
        }
    }

    // A file at a file's name with .tmp after it is none of a download's: a
    // fetch writes its file in the fetch dir beside its place, never there,
    // so it stays whatever the ledger says of the file (an operator's copy,
    // say). Here an operator's water/admin_polygons.bin.tmp, through a
    // download of water all whose polygons unit failed once the ledger
    // marked the unit's files unknown, and the switch to no water after it.
    #[tokio::test]
    async fn a_temp_name_beside_the_file_of_a_units_failed_fetch_stays() {
        const UNIT: &str = "europe/water/all/simplified/admin_polygons.tt.zst";
        let (failing, bucket) = (failing_at(UNIT).await, test_bucket::serve(test_bucket::template_components()).await);
        let (all, none) = (wet("europe", "admin", "simplified", "none", "all"), sel("europe", "admin", "simplified", "none"));
        let root = ScratchDir::new();
        let dir = root.path().join("europe");
        std::fs::create_dir_all(dir.join("water")).unwrap();
        std::fs::write(dir.join("water/admin_polygons.bin.tmp"), "an operator's copy").unwrap();

        let failed = download(&failing, &all, root.path()).await.map_err(|e| e.to_string());
        let lines = ledger_lines(&dir, &["water/admin_polygons.bin"]);
        download(&bucket, &none, root.path()).await.unwrap();

        assert!(failed.as_ref().is_err_and(|e| e.starts_with(&format!("transport unit {UNIT}: "))), "{failed:?}");
        assert_eq!(lines, ["water/admin_polygons.bin -"]);
        let mut want = files_of(&bucket, &none);
        want.insert("water/admin_polygons.bin.tmp".into(), b"an operator's copy".to_vec());
        assert_eq!(differing(&held(&dir), &want), Vec::<String>::new());
    }

    // A file beside a file the selection doesn't take, by the name of that
    // one's with .tmp after it, stays: no fetch of a download left it (an
    // operator's copy, say). Here poi_cells.bin.tmp in a dir of no POIs,
    // which never held poi_cells.bin, and water/admin_cells.bin.tmp on a
    // switch to no water, the ledger naming the sha256 of
    // water/admin_cells.bin.
    #[tokio::test]
    async fn a_temp_name_beside_a_file_no_fetch_left_unknown_stays() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let none = sel("europe", "admin", "simplified", "none");
        for (before, kept) in [(none.clone(), "poi_cells.bin.tmp"), (wet("europe", "admin", "simplified", "none", "all"), "water/admin_cells.bin.tmp")] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &before, root.path()).await.unwrap();
            std::fs::write(dir.join(kept), "an operator's copy").unwrap();

            download(&bucket, &none, root.path()).await.unwrap();

            let mut want = files_of(&bucket, &none);
            want.insert(kept.into(), b"an operator's copy".to_vec());
            assert_eq!(differing(&held(&dir), &want), Vec::<String>::new(), "{kept}");
        }
    }

    // A fetch writes nothing through a link, to a file or a dir outside the
    // region dir, which the dir's lock doesn't guard: not through one in a
    // fetch dir of the downloader's (a killed fetch's), which goes with the
    // fetch dir before a fetch writes there, nor through one at a file's
    // name with .tmp after it, which stays, as it is none of a download's.
    // Each file comes down in place and the links' files stay as they were,
    // in the region dir and in its water dir alike. One at a fetch dir's
    // place fails the download (a_download_fails_on_what_isnt_its_own_at_a_fetch_dirs_place_changing_nothing).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_fetch_writes_nothing_through_a_link_at_its_temp_name() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = wet("europe", "admin", "simplified", "none", "all");
        let links: [&[(&str, &str)]; 2] = [
            &[(".fetching/admin_cells.bin", "notes.txt"), ("water/.fetching/admin_cells.bin", "notes.txt"), ("admin_cells.bin.tmp", "notes.txt")],
            &[(".fetching/admin_cells.bin", "theirs"), ("water/.fetching/admin_cells.bin", "theirs/water"), ("water/admin_cells.bin.tmp", "notes.txt")],
        ];
        for links in links {
            let (root, other) = (ScratchDir::new(), ScratchDir::new());
            std::fs::create_dir_all(other.path().join("theirs/water")).unwrap();
            for name in ["notes.txt", "theirs/admin_cells.bin", "theirs/water/admin_cells.bin"] {
                std::fs::write(other.path().join(name), "an operator's notes").unwrap();
            }
            let before = held(other.path());
            let dir = root.path().join("europe");
            for (at, to) in links {
                let parent = dir.join(at).parent().unwrap().to_path_buf();
                if parent.ends_with(FETCH_DIR) {
                    std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
                    make_fetch_dir(&parent).await.unwrap();
                } else {
                    std::fs::create_dir_all(&parent).unwrap();
                }
                std::os::unix::fs::symlink(other.path().join(to), dir.join(at)).unwrap();
            }

            download(&bucket, &s, root.path()).await.unwrap();

            let case = format!("{links:?}");
            assert!(held(other.path()) == before, "{case}");
            for fetches in [".fetching", "water/.fetching"] {
                assert!(std::fs::symlink_metadata(dir.join(fetches)).is_err(), "{case}: {fetches}");
            }
            for name in ["admin_cells.bin", "water/admin_cells.bin"] {
                assert!(!std::fs::symlink_metadata(dir.join(name)).unwrap().file_type().is_symlink(), "{case}: {name}");
            }
            let mut want = files_of(&bucket, &s);
            for (at, _) in links.iter().filter(|(at, _)| at.ends_with(".tmp")) {
                assert!(std::fs::symlink_metadata(dir.join(at)).unwrap().file_type().is_symlink(), "{case}: {at}");
                want.insert(at.to_string(), b"an operator's notes".to_vec());
            }
            assert!(held(&dir) == want, "{case}: {:?}", held(&dir).keys().collect::<Vec<_>>());
        }
    }

    // A file in a fetch dir of the downloader's (a killed fetch's, in a dir
    // with no ledger here) goes with the fetch dir before a fetch writes
    // there, and so does an empty one (killed before its mark went in, or an
    // operator's, holding nothing) and one holding nothing but its mark,
    // empty or with the start of its text (killed as the mark went in):
    // each file comes down in place, in the
    // region dir and in its water dir alike, and no fetch dir stays. A file
    // at a file's name with .tmp after it is none of a download's, and stays.
    #[tokio::test]
    async fn a_fetch_replaces_a_file_at_its_temp_name() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = wet("europe", "admin", "simplified", "none", "all");
        for water_mark in [None, Some(""), Some(&FETCH_MARK_TEXT[..20])] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            std::fs::create_dir_all(dir.join("water/.fetching")).unwrap();
            if let Some(text) = water_mark {
                std::fs::write(dir.join("water/.fetching").join(FETCH_MARK), text).unwrap();
            }
            make_fetch_dir(&dir.join(".fetching")).await.unwrap();
            for temp in [".fetching/admin_cells.bin", "admin_cells.bin.tmp"] {
                std::fs::write(dir.join(temp), "the first bytes of a fetch").unwrap();
            }

            let got = download(&bucket, &s, root.path()).await.map_err(|e| e.to_string());

            assert_eq!(got, Ok(()), "{water_mark:?}");
            for fetches in [".fetching", "water/.fetching"] {
                assert!(!dir.join(fetches).exists(), "{water_mark:?}: {fetches}");
            }
            let mut want = files_of(&bucket, &s);
            want.insert("admin_cells.bin.tmp".into(), b"the first bytes of a fetch".to_vec());
            assert!(held(&dir) == want, "{water_mark:?}: {:?}", held(&dir).keys().collect::<Vec<_>>());
        }
    }

    // A download removes what a fetch dir of the downloader's holds before
    // its mark (FETCH_MARK), and the mark before the dir: killed part way
    // through, it leaves the mark beside what is left, a dir the next
    // download takes for the downloader's and removes. Here a fetch dir
    // holding what four killed fetches left, the download stopped once it
    // removed one, two, three and four of its five entries.
    #[tokio::test]
    async fn a_download_killed_while_it_removes_a_fetch_dir_leaves_the_dir_marked() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = wet("europe", "admin", "simplified", "none", "all");
        let left = ["admin_cells.bin", "admin_entries.bin", "place_cells.bin", "strings_core.bin"];
        for removed in 1..=left.len() {
            let root = ScratchDir::new();
            let (dir, fetches) = (root.path().join("europe"), root.path().join("europe").join(FETCH_DIR));
            std::fs::create_dir_all(&dir).unwrap();
            make_fetch_dir(&fetches).await.unwrap();
            for name in left {
                std::fs::write(fetches.join(name), "the first bytes of a fetch").unwrap();
            }
            STOP_ONCE_CLEARED.set(Some(removed));

            let stopped = download(&bucket, &s, root.path()).await.map_err(|e| e.to_string());
            let marked = fetches.join(FETCH_MARK).exists();
            let got = download(&bucket, &s, root.path()).await.map_err(|e| e.to_string());

            assert_eq!(stopped, Err(format!("I/O error: stopped once {removed} of what {} holds went", fetches.display())));
            assert_eq!((marked, got), (true, Ok(())), "{removed} removed");
            assert!(held(&dir) == files_of(&bucket, &s), "{removed} removed: {:?}", held(&dir).keys().collect::<Vec<_>>());
        }
    }

    // A download killed once its last fetch was in, before it removed the
    // fetch dirs, leaves them holding their marks: the next, which has
    // nothing to fetch, removes those of the downloader's as it stamps the
    // dir. One at a fetch dir's place that is none of the downloader's
    // stays, as such a download changes no file.
    #[tokio::test]
    async fn a_download_with_nothing_to_fetch_removes_the_fetch_dirs_a_killed_one_left() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = wet("europe", "admin", "simplified", "none", "all");
        for theirs in [false, true] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &s, root.path()).await.unwrap();
            std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
            make_fetch_dir(&dir.join(FETCH_DIR)).await.unwrap();
            if theirs {
                std::fs::create_dir(dir.join("water").join(FETCH_DIR)).unwrap();
                std::fs::write(dir.join("water").join(FETCH_DIR).join("notes.txt"), "an operator's notes").unwrap();
            } else {
                make_fetch_dir(&dir.join("water").join(FETCH_DIR)).await.unwrap();
            }
            let served = bucket.files_served();

            download(&bucket, &s, root.path()).await.unwrap();

            assert_eq!(bucket.files_served(), served, "theirs: {theirs}");
            let mut want = files_of(&bucket, &s);
            if theirs {
                want.insert("water/.fetching/notes.txt".into(), b"an operator's notes".to_vec());
            }
            assert!(held(&dir) == want, "theirs: {theirs}: {:?}", held(&dir).keys().collect::<Vec<_>>());
        }
    }

    // What a decode killed in the water dir left there is finished before
    // the download lists the files to remove, as in the region dir: water
    // all, then a download of major killed once its admin_polygons.bin went
    // in over all's, then a switch to no water. The decode's dir would else
    // stay, to put all's file back on the next decode into the water dir.
    // And where the ledger was lost and none is in the file's place, the
    // file the decode's dir puts back is one of the build's names there,
    // which goes: listed before the dir was finished, it would stay.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_download_finishes_what_a_killed_decode_left_in_the_water_dir() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (all, major) = (wet("europe", "admin", "simplified", "none", "all"), wet("europe", "admin", "simplified", "none", "major"));
        let after = sel("europe", "admin", "simplified", "none");
        let ours = files_of(&bucket, &major)["water/admin_polygons.bin"].clone();
        for lost in [false, true] {
            let root = ScratchDir::new();
            let (dir, water) = (root.path().join("europe"), root.path().join("europe/water"));
            download(&bucket, &all, root.path()).await.unwrap();
            let ledger = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap();
            std::fs::write(dir.join(FILE_LEDGER), format!("{ledger}water/admin_polygons.bin -\n")).unwrap();
            std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
            std::fs::create_dir(water.join(KILLED_DECODES_DIR)).unwrap();
            std::fs::rename(water.join("admin_polygons.bin"), water.join(KILLED_DECODES_DIR).join(".earlier.admin_polygons.bin")).unwrap();
            if lost {
                std::fs::remove_file(dir.join(FILE_LEDGER)).unwrap();
            } else {
                std::fs::write(water.join("admin_polygons.bin"), &ours).unwrap();
            }

            download(&bucket, &after, root.path()).await.unwrap();

            assert!(!water.join(KILLED_DECODES_DIR).exists(), "lost: {lost}");
            assert_eq!(differing(&held(&dir), &files_of(&bucket, &after)), Vec::<String>::new(), "lost: {lost}");
        }
    }

    // A component's dir is one name in the region dir: one that would put
    // files elsewhere is refused before a byte is fetched or anything is
    // written, a component's the selection doesn't take too, and so is one
    // starting with a dot, as the downloader's own names there do (a fetch
    // dir, whose files a download removes once its last fetch is in). Here
    // a killed decode's dir lies in the dir beside the region's, where
    // "../elsewhere" and its absolute path point, which a download that
    // finished it there would empty.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_component_whose_dir_is_no_dir_of_the_region_is_refused_before_fetching_a_file() {
        for (component, water) in [("water.all", "all"), ("water.major", "none")] {
            let root = ScratchDir::new();
            let elsewhere = root.path().join("elsewhere");
            for dir in ["../elsewhere", elsewhere.to_str().unwrap(), "water/deeper", "..", ".", ".fetching", ".water"] {
                let mut components = test_bucket::template_components();
                components[component]["dir"] = serde_json::json!(dir);
                let bucket = test_bucket::serve(components).await;
                let killed = elsewhere.join(KILLED_DECODES_DIR);
                std::fs::create_dir_all(&killed).unwrap();
                std::fs::write(killed.join(".earlier.notes.txt"), "not the region's").unwrap();

                let got = download(&bucket, &wet("europe", "admin", "simplified", "none", water), root.path()).await.map_err(|e| e.to_string());

                assert_eq!(got, Err(format!("the manifest's component \"{component}\" puts its files in \"{dir}\", which is no dir of the region's")));
                assert_eq!(bucket.files_served(), 0, "{component} {dir}");
                assert!(killed.join(".earlier.notes.txt").exists(), "{component} {dir}");
                assert!(!root.path().join("europe").join(FILE_LEDGER).exists(), "{component} {dir}");
            }
        }
    }

    // A download writes nothing through a link: where the region's water
    // dir is a link (to another dataset's water dir, say) or a file, it is
    // refused before anything is fetched, finished, removed or written, the
    // selection taking water or not, and the other dataset's files stay as
    // they were.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_water_dir_that_is_a_link_or_a_file_is_refused_before_anything_is_written() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let water_all = wet("europe", "admin", "simplified", "none", "all");
        for after in [water_all.clone(), sel("europe", "admin", "simplified", "none")] {
            for link in [true, false] {
                let (root, other) = (ScratchDir::new(), ScratchDir::new());
                download(&bucket, &water_all, other.path()).await.unwrap();
                let (theirs, served) = (held(&other.path().join("europe")), bucket.files_served());
                let dir = root.path().join("europe");
                std::fs::create_dir(&dir).unwrap();
                if link {
                    std::os::unix::fs::symlink(other.path().join("europe/water"), dir.join("water")).unwrap();
                } else {
                    std::fs::write(dir.join("water"), "not a dir").unwrap();
                }

                let got = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());

                let case = format!("water {}, link: {link}", after.water);
                assert_eq!(got, Err(format!("I/O error: {} is a link or a file, not a dir: a download writes nothing through it", dir.join("water").display())), "{case}");
                assert_eq!(bucket.files_served(), served, "{case}");
                assert!(held(&other.path().join("europe")) == theirs, "{case}");
                assert!(!dir.join(FILE_LEDGER).exists(), "{case}");
            }
        }
    }

    // Only the ledger tells a file holds the build's bytes: a dir stamped
    // with the build whose files are of their sizes, but whose ledger names
    // other bytes (another selection's, say), gets every fetch again.
    #[tokio::test]
    async fn a_file_of_its_size_the_ledger_names_other_bytes_of_is_fetched_again() {
        let s = sel("europe", "admin", "simplified", "major");
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (root, whole) = (ScratchDir::new(), ScratchDir::new());
        download(&bucket, &s, whole.path()).await.unwrap();
        let all = bucket.files_served();
        older_build(&bucket, &s, root.path());
        std::fs::write(root.path().join("europe").join(BUILD_STAMP), stamp_text(test_bucket::DATE, &bucket.url, &s)).unwrap();

        download(&bucket, &s, root.path()).await.unwrap();

        assert_eq!(bucket.files_served() - all, all);
        assert_eq!(differing(&held(&root.path().join("europe")), &files_of(&bucket, &s)), Vec::<String>::new());
    }

    /// Components of a build whose poi tiers major and all each hold one
    /// file, arc_index.bin: of one size in both (the fixture's arc index, an
    /// entry for each of its 30 arc slots), of other bytes.
    fn two_poi_tiers() -> serde_json::Value {
        serde_json::json!({
            "mode.admin": { "files": ["{region}/admin/admin_cells.bin"] },
            "quality.simplified": {},
            "poi_tier.major": { "files": ["{region}/poi/major/arc_index.bin"] },
            "poi_tier.all": { "files": ["{region}/poi/all/arc_index.bin"] },
            "water.none": {}
        })
    }

    // A file of the selection that a switch to another replaced with one of
    // its name and size is fetched again on the switch back: poi tier major,
    // then all, whose arc_index.bin goes in (and the download stops there, as
    // a kill would, before the ledger names it, or not), then major again.
    #[tokio::test]
    async fn a_switch_back_fetches_again_a_file_the_other_selection_replaced_with_one_of_its_size() {
        let bucket = test_bucket::serve(two_poi_tiers()).await;
        let (major, all) = (sel("europe", "admin", "simplified", "major"), sel("europe", "admin", "simplified", "all"));
        let (ours, theirs) = (bucket.file("europe/poi/major/arc_index.bin"), bucket.file("europe/poi/all/arc_index.bin"));
        assert!(ours.len() == theirs.len() && ours != theirs);
        for stopped in [false, true] {
            let root = ScratchDir::new();
            download(&bucket, &major, root.path()).await.unwrap();
            let before = bucket.files_served();
            if stopped {
                STOP_ONCE_FETCHED.set(Some("europe/poi/all/arc_index.bin"));
            }

            let switched = download(&bucket, &all, root.path()).await.map_err(|e| e.to_string());
            let (fetched, replaced) = (bucket.files_served() - before, std::fs::read(root.path().join("europe/arc_index.bin")).unwrap());
            let stamp = std::fs::read_to_string(root.path().join("europe").join(BUILD_STAMP)).ok();
            download(&bucket, &major, root.path()).await.unwrap();

            assert_eq!(switched.is_err(), stopped, "{switched:?}");
            assert_eq!((fetched, replaced == theirs), (1, true), "stopped: {stopped}");
            // The dir was stamped with the build before the switch: one that
            // stopped part way leaves it stamped with none.
            assert_eq!(stamp, (!stopped).then(|| stamp_text(test_bucket::DATE, &bucket.url, &all)), "stopped: {stopped}");
            assert_eq!(bucket.files_served() - before, 2, "stopped: {stopped}");
            assert!(held(&root.path().join("europe")) == files_of(&bucket, &major), "stopped: {stopped}");
        }
    }

    // A switch to a selection that doesn't take some of the files of the one
    // before leaves the dir holding the new selection only, its ledger a line
    // a file and its stamp. Admin beside poi tier major, then admin-minimal
    // without POIs: its dir has boundaries, strings and polygon ids of its
    // own, which replace the quality dir's and which the POI files' names and
    // parents don't point into. No-addresses beside major, then without POIs:
    // the new selection takes no file the one before lacked (neither takes
    // chains; admin takes islands of its own beside POIs). The first download
    // stops once the pois unit is in (before the boundary files, which come
    // after it), or completes.
    #[tokio::test]
    async fn a_switch_leaves_none_of_the_files_of_the_selection_before_that_it_doesnt_take() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        for (from, to, stopped) in [("admin", "admin-minimal", true), ("admin", "admin-minimal", false),
                                    ("no-addresses", "no-addresses", true), ("no-addresses", "no-addresses", false)] {
            let (before, after) = (sel("europe", from, "simplified", "major"), sel("europe", to, "simplified", "none"));
            let root = ScratchDir::new();
            if stopped {
                STOP_ONCE_FETCHED.set(Some("europe/poi/major/pois.tt.zst"));
            }
            let first = download(&bucket, &before, root.path()).await;
            let served = bucket.files_served();

            download(&bucket, &after, root.path()).await.unwrap();

            let case = format!("{from} to {to}, stopped: {stopped}");
            assert_eq!(first.is_err(), stopped, "{case}: {first:?}");
            let fetched = bucket.files_served() - served;
            if from == to && !stopped {
                assert_eq!(fetched, 0, "{case}");
            } else {
                assert!(fetched > 3, "{case}");
            }
            let served = bucket.files_served();
            download(&bucket, &after, root.path()).await.unwrap();
            assert_eq!(bucket.files_served(), served, "{case}");
            assert_eq!(differing(&held(&root.path().join("europe")), &files_of(&bucket, &after)), Vec::<String>::new(), "{case}");
        }
    }

    // A download removes the stamp, then the files the ledger names that its
    // selection doesn't take, before it fetches anything: stopped there, as a
    // kill would, it leaves the dir with no stamp, none of those files and
    // nothing fetched, and the ledger as it was (made only where there is
    // none, it is never truncated); retried, it finishes. A switch from admin
    // beside poi tier major to admin-minimal without POIs, whose dir the
    // switch fetches, and to admin without POIs, whose dir it doesn't.
    #[tokio::test]
    async fn a_download_removes_the_stamp_then_the_files_its_selection_doesnt_take_before_it_fetches() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        for mode in ["admin-minimal", "admin"] {
            let (before, after) = (sel("europe", "admin", "simplified", "major"), sel("europe", mode, "simplified", "none"));
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &before, root.path()).await.unwrap();
            let theirs: Vec<String> = files_of(&bucket, &before).into_keys().filter(|n| !files_of(&bucket, &after).contains_key(n)).collect();
            let (served, ledger) = (bucket.files_served(), std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap());
            STOP_ONCE_REMOVED.set(true);

            let stopped = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());
            let left: Vec<&String> = theirs.iter().filter(|n| dir.join(n).exists()).collect();
            let (stamped, fetched) = (dir.join(BUILD_STAMP).exists(), bucket.files_served() - served);
            let kept = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap() == ledger;
            download(&bucket, &after, root.path()).await.unwrap();

            assert!(theirs.len() > 1 && theirs.iter().any(|n| n.starts_with("poi_")), "{mode}: {theirs:?}");
            assert_eq!(stopped, Err("I/O error: stopped once the files the selection doesn't take were removed".to_string()), "{mode}");
            assert_eq!((left, stamped, fetched, kept), (Vec::<&String>::new(), false, 0, true), "{mode}");
            assert_eq!(differing(&held(&dir), &files_of(&bucket, &after)), Vec::<String>::new(), "{mode}");
        }
    }

    /// The names of the files of `before` that `after` doesn't take, and the
    /// files of names no file of the build has, hidden or not.
    fn not_taken(bucket: &TestBucket, before: &RegionSelection, after: &RegionSelection) -> (Vec<String>, BTreeMap<String, Vec<u8>>) {
        let theirs: Vec<String> = files_of(bucket, before).into_keys().filter(|n| !files_of(bucket, after).contains_key(n)).collect();
        assert!(theirs.len() > 1 && theirs.iter().all(|n| n.starts_with("poi_") || matches!(n.as_str(), "strings_poi.bin" | "strings_tags_poi.bin")), "{theirs:?}");
        let unknown = [("notes.txt", "not the build's"), (".notes", "nor the build's")];
        (theirs, unknown.into_iter().map(|(n, b)| (n.to_string(), b.as_bytes().to_vec())).collect())
    }

    // A file of a name a file of the build has, that the selection doesn't
    // take, goes though the ledger doesn't name it: Index::load would read it
    // beside the selection's. A dir with no ledger (lost, or laid out by
    // hand), stamped with the build or not, holding poi tier major's files,
    // switches to poi tier none: the POI files go, and files of other names
    // stay.
    #[tokio::test]
    async fn a_switch_removes_the_files_of_the_build_it_doesnt_take_that_no_ledger_names() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (before, after) = (sel("europe", "admin", "simplified", "major"), sel("europe", "admin", "simplified", "none"));
        let (_, unknown) = not_taken(&bucket, &before, &after);
        for stamped in [true, false] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &before, root.path()).await.unwrap();
            std::fs::remove_file(dir.join(FILE_LEDGER)).unwrap();
            if !stamped {
                std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
            }
            for (name, bytes) in &unknown {
                std::fs::write(dir.join(name), bytes).unwrap();
            }

            download(&bucket, &after, root.path()).await.unwrap();

            let mut want = files_of(&bucket, &after);
            want.extend(unknown.clone());
            assert_eq!(differing(&held(&dir), &want), Vec::<String>::new(), "stamped: {stamped}");
        }
    }

    // Removing such a file is a write: the stamp goes first. A dir holding
    // the whole selection, stamped with the build, and POI files of the
    // build that its ledger doesn't name (put there by hand): the download
    // has nothing to fetch, and removes the stamp, then those files; stopped
    // there, as a kill would, it leaves no stamp and none of them; retried,
    // it stamps the dir again, fetching nothing. Files of other names stay.
    #[tokio::test]
    async fn a_download_removes_the_stamp_then_the_files_of_the_build_it_doesnt_take_that_no_ledger_names() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (before, after) = (sel("europe", "admin", "simplified", "major"), sel("europe", "admin", "simplified", "none"));
        let (theirs, unknown) = not_taken(&bucket, &before, &after);
        let (root, other) = (ScratchDir::new(), ScratchDir::new());
        download(&bucket, &before, other.path()).await.unwrap();
        download(&bucket, &after, root.path()).await.unwrap();
        let dir = root.path().join("europe");
        for name in &theirs {
            std::fs::copy(other.path().join("europe").join(name), dir.join(name)).unwrap();
        }
        for (name, bytes) in &unknown {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
        let served = bucket.files_served();
        STOP_ONCE_REMOVED.set(true);

        let stopped = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());
        let left: Vec<&String> = theirs.iter().filter(|n| dir.join(n).exists()).collect();
        let stamped = dir.join(BUILD_STAMP).exists();
        download(&bucket, &after, root.path()).await.unwrap();

        assert_eq!(stopped, Err("I/O error: stopped once the files the selection doesn't take were removed".to_string()));
        assert_eq!((left, stamped), (Vec::<&String>::new(), false));
        assert_eq!(bucket.files_served(), served);
        let mut want = files_of(&bucket, &after);
        want.extend(unknown);
        assert_eq!(differing(&held(&dir), &want), Vec::<String>::new());
    }

    /// Why a server leaves the continent dir of `region` under the data dir
    /// `root` unloaded, if it does: the error of a hot-add of it, which checks
    /// and loads the dir as a server starting does (load_continent).
    fn left_unloaded(root: &Path, region: &str) -> Option<String> {
        let mi = query_server::MultiIndex::load(root.to_str().unwrap(), query_server::DEFAULT_STREET_CELL_LEVEL, query_server::DEFAULT_ADMIN_CELL_LEVEL, query_server::DEFAULT_SEARCH_DISTANCE).unwrap();
        mi.install_region(region).err()
    }

    // The first download into a dir without a ledger (laid out by hand, as
    // the test portal lays dirs out: no stamp nor ledger, and a server loads
    // it) makes the ledger before it removes the stamp or any file. Stopped
    // once it removed the files its selection doesn't take, as a kill would,
    // it leaves the ledger and no stamp, and a server leaves the continent
    // unloaded as one whose download did not finish, before it maps a file,
    // rather than load the dir half switched (here without its POI files, a
    // group Index::load takes as absent). Retried, it finishes.
    #[tokio::test]
    async fn a_first_download_into_a_dir_without_a_ledger_makes_it_before_it_removes_a_file() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (before, after) = (sel("europe", "admin", "simplified", "major"), sel("europe", "admin", "simplified", "none"));
        let (theirs, _) = not_taken(&bucket, &before, &after);
        let root = ScratchDir::new();
        let dir = root.path().join("europe");
        download(&bucket, &before, root.path()).await.unwrap();
        std::fs::remove_file(dir.join(FILE_LEDGER)).unwrap();
        std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
        STOP_ONCE_REMOVED.set(true);

        let stopped = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());
        let left: Vec<&String> = theirs.iter().filter(|n| dir.join(n).exists()).collect();
        let (ledger, stamped) = (dir.join(FILE_LEDGER).exists(), dir.join(BUILD_STAMP).exists());
        let why = left_unloaded(root.path(), "europe");
        download(&bucket, &after, root.path()).await.unwrap();

        let unfinished = format!("it holds {FILE_LEDGER} but no {BUILD_STAMP}: a download that did not finish");
        assert_eq!(stopped, Err("I/O error: stopped once the files the selection doesn't take were removed".to_string()));
        assert_eq!((left, ledger, stamped, why), (Vec::<&String>::new(), true, false, Some(unfinished)), "a server takes the dir for one laid out by hand");
        assert_eq!(differing(&held(&dir), &files_of(&bucket, &after)), Vec::<String>::new());
    }

    /// The dir of a decode into a region dir (transport::decode_into_dir) of
    /// a process that is gone, killed while it put the unit's files in place.
    const KILLED_DECODES_DIR: &str = ".transport.9.0";

    // A download killed while the decode of a unit put the unit's files in
    // place leaves the decode's dir, holding the files they replaced, which
    // the next decode into the dir puts back. The next download finishes it
    // before it reads the dir: a file put back once the download listed the
    // files to remove would stay, under the stamp. Poi tier all, then a
    // download of major killed once its poi_records.bin went in over all's;
    // then a switch to no POIs in admin-minimal, which decodes units, and in
    // no-addresses, which fetches nothing. Then the switch to no-addresses
    // once more, the kill come before major's file went in and the ledger
    // lost since: no poi_records.bin is in the dir but the one the decode's
    // dir holds, and the download lists only the files in the dir under the
    // build's names. Each leaves its selection only.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_download_finishes_what_a_killed_decode_left_before_it_lists_the_files_to_remove() {
        let mut components = test_bucket::template_components();
        // Keep the no-fetch recovery case independent of per-tier search files.
        for (key, component) in components.as_object_mut().unwrap() {
            if key.starts_with("chains.") {
                *component = serde_json::json!({});
            }
        }
        let bucket = test_bucket::serve(components).await;
        let (all, major) = (sel("europe", "no-addresses", "simplified", "all"), sel("europe", "no-addresses", "simplified", "major"));
        let ours = files_of(&bucket, &major)["poi_records.bin"].clone();
        assert_ne!(files_of(&bucket, &all)["poi_records.bin"], ours);
        let mut got = Vec::new();
        for (mode, lost) in [("admin-minimal", false), ("no-addresses", false), ("no-addresses", true)] {
            let after = sel("europe", mode, "simplified", "none");
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &all, root.path()).await.unwrap();
            // What the download of major left: the ledger naming the pois
            // unit's files unknown, no stamp, and the decode's dir holding
            // all's poi_records.bin, major's in its place; or none in its
            // place, the ledger lost.
            let ledger = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap();
            std::fs::write(dir.join(FILE_LEDGER), format!("{ledger}poi_records.bin -\npoi_vertices.bin -\n")).unwrap();
            std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
            std::fs::create_dir(dir.join(KILLED_DECODES_DIR)).unwrap();
            std::fs::rename(dir.join("poi_records.bin"), dir.join(KILLED_DECODES_DIR).join(".earlier.poi_records.bin")).unwrap();
            if lost {
                std::fs::remove_file(dir.join(FILE_LEDGER)).unwrap();
            } else {
                std::fs::write(dir.join("poi_records.bin"), &ours).unwrap();
            }
            let served = bucket.files_served();

            download(&bucket, &after, root.path()).await.unwrap();

            let left = dir.join(KILLED_DECODES_DIR).exists();
            let differ = if left { Vec::new() } else { differing(&held(&dir), &files_of(&bucket, &after)) };
            got.push((mode, lost, bucket.files_served() > served, left, differ));
        }
        assert_eq!(got, [("admin-minimal", false, true, false, Vec::new()), ("no-addresses", false, false, false, Vec::new()),
                         ("no-addresses", true, true, false, Vec::new())]);
    }

    // A killed decode's dir that can't be finished, which would put a file
    // back once finished, fails the download before it writes anything: the
    // dir stays as it was, stamped. Here a directory is where the file goes.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_download_fails_before_it_writes_while_a_killed_decodes_dir_cant_be_finished() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (before, after) = (sel("europe", "admin", "simplified", "major"), sel("europe", "admin-minimal", "simplified", "none"));
        let root = ScratchDir::new();
        let dir = root.path().join("europe");
        download(&bucket, &before, root.path()).await.unwrap();
        let was = held(&dir);
        std::fs::create_dir_all(dir.join(KILLED_DECODES_DIR)).unwrap();
        std::fs::write(dir.join(KILLED_DECODES_DIR).join(".earlier.notes.txt"), "a file a member replaced").unwrap();
        std::fs::create_dir(dir.join("notes.txt")).unwrap();
        let served = bucket.files_served();

        let got = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());

        assert_eq!(got, Err(format!("I/O error: {} can't be finished (Is a directory (os error 21)): it would put back notes.txt", dir.join(KILLED_DECODES_DIR).display())));
        assert_eq!(bucket.files_served(), served);
        std::fs::remove_dir(dir.join("notes.txt")).unwrap();
        std::fs::remove_dir_all(dir.join(KILLED_DECODES_DIR)).unwrap();
        assert_eq!(differing(&held(&dir), &was), Vec::<String>::new());
    }

    // A last line a kill cut short says nothing of its file, though it names
    // the file's sha256: the file is fetched again, and the next lines go
    // after an unknown line for it, not onto it.
    #[tokio::test]
    async fn a_ledgers_last_line_cut_short_leaves_its_file_unknown() {
        use std::io::Write;
        let s = sel("europe", "admin", "simplified", "major");
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let root = ScratchDir::new();
        download(&bucket, &s, root.path()).await.unwrap();
        let dir = root.path().join("europe");
        // A download killed as it wrote poi_cells.bin's line, its stamp gone;
        // admin_cells.bin lost since.
        std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
        let sha256 = &bucket.manifest.files["europe/poi/major/poi_cells.bin"].sha256;
        write!(std::fs::OpenOptions::new().append(true).open(dir.join(FILE_LEDGER)).unwrap(), "poi_cells.bin {sha256}").unwrap();
        std::fs::remove_file(dir.join("admin_cells.bin")).unwrap();
        let served = bucket.files_served();
        STOP_ONCE_FETCHED.set(Some("europe/admin/admin_cells.bin"));

        let stopped = download(&bucket, &s, root.path()).await;
        let lines = ledger_lines(&dir, &["admin_cells.bin", "poi_cells.bin"]);
        download(&bucket, &s, root.path()).await.unwrap();

        assert!(stopped.is_err());
        assert_eq!(lines, ["admin_cells.bin -", "poi_cells.bin -"]);
        assert_eq!(bucket.files_served() - served, 3);
        assert!(held(&dir) == files_of(&bucket, &s));
    }

    // A last line a kill cut short before the space after its name (at the
    // water dir's name, just past its slash, inside a file's name or at its
    // end) may hold a part of a name only, and names no file: a retry, and a
    // switch to no water, go through, the water dir left a dir and a file of
    // another's at the cut's name kept, and the line goes with the ledger's
    // rewrite. A download stopped once it wrote lines after the cut one
    // leaves it naming none either.
    #[tokio::test]
    async fn a_ledgers_last_line_cut_short_at_the_water_dirs_name_names_no_file() {
        use std::io::Write;
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let water_all = wet("europe", "admin", "simplified", "none", "all");
        for after in [water_all.clone(), sel("europe", "admin", "simplified", "none")] {
            for cut in ["water", "water/", "water/arc_", "water/arc_index.bin"] {
                let root = ScratchDir::new();
                let dir = root.path().join("europe");
                download(&bucket, &water_all, root.path()).await.unwrap();
                std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
                write!(std::fs::OpenOptions::new().append(true).open(dir.join(FILE_LEDGER)).unwrap(), "{cut}").unwrap();
                std::fs::write(dir.join("water/arc_"), "an operator's notes").unwrap();
                std::fs::remove_file(dir.join("admin_cells.bin")).unwrap();
                STOP_ONCE_FETCHED.set(Some("europe/admin/admin_cells.bin"));

                let stopped = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());
                let kept = std::fs::read_to_string(dir.join("water/arc_")).ok();
                let got = download(&bucket, &after, root.path()).await.map_err(|e| e.to_string());

                let case = format!("water {}, cut at {cut:?}", after.water);
                assert_eq!(stopped, Err("I/O error: stopped once europe/admin/admin_cells.bin was in place".to_string()), "{case}");
                assert_eq!((kept.as_deref(), got), (Some("an operator's notes"), Ok(())), "{case}");
                let mut want = files_of(&bucket, &after);
                want.insert("water/arc_".into(), b"an operator's notes".to_vec());
                assert_eq!(differing(&held(&dir), &want), Vec::<String>::new(), "{case}");
            }
        }
    }

    // A file the selection doesn't take that is a dir, not a file, can't be
    // removed: the download fails naming it, and leaves no stamp, so that no
    // server loads a dir the water layer's open would refuse. Here a dir at
    // water/admin_cells.bin, named by the ledger, and the same where the dir
    // has no ledger (laid out by hand), on a switch to no water.
    #[tokio::test]
    async fn a_dir_at_the_place_of_a_file_the_selection_doesnt_take_fails_the_download() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let none = sel("europe", "admin", "simplified", "none");
        for ledger in [true, false] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            download(&bucket, &wet("europe", "admin", "simplified", "none", "all"), root.path()).await.unwrap();
            if !ledger {
                std::fs::remove_file(dir.join(FILE_LEDGER)).unwrap();
            }
            std::fs::remove_file(dir.join("water/admin_cells.bin")).unwrap();
            std::fs::create_dir(dir.join("water/admin_cells.bin")).unwrap();

            let got = download(&bucket, &none, root.path()).await.map_err(|e| e.to_string());

            let at = dir.join("water/admin_cells.bin");
            let removing = format!("I/O error: remove {}: ", at.display());
            assert!(got.as_ref().is_err_and(|e| e.starts_with(&removing)), "ledger {ledger}: {got:?}");
            assert!(!dir.join(BUILD_STAMP).exists(), "ledger {ledger}");
            assert!(at.is_dir(), "ledger {ledger}");
        }
    }

    // A stamp names the bucket and the selection a download left: its text
    // gives them back, for the region of its dir. Text of another form (a
    // date alone, a line out of place or missing, a bucket with a newline in
    // it) names none.
    #[test]
    fn a_stamp_names_the_bucket_and_the_selection_of_its_download() {
        let s = wet("europe", "full", "exact", "major", "all-exact");
        let text = stamp_text("2026-01-01", "http://bucket/geocoder", &s);

        assert_eq!(text, "2026-01-01\nbase_url http://bucket/geocoder\nmode full\nquality exact\npoi_tier major\nwater all-exact\nnames all\n");
        assert_eq!(stamped_source(&text, "europe"), Some(("http://bucket/geocoder".to_string(), s.clone())));
        let swapped = text.replace("mode full\nquality exact", "quality exact\nmode full");
        let cut = text.trim_end_matches("names all\n").to_string();
        for other in ["2026-01-01".to_string(), swapped, cut, stamp_text("2026-01-01", "http://bucket\nmode admin", &s)] {
            assert_eq!(stamped_source(&other, "europe"), None, "{other:?}");
        }
    }

    // A bucket that serves objects of other bytes gives the true objects'
    // sizes in its manifest, as a bucket serving those does: the sizes of
    // what it serves once mended. Here a unit and a file's .zst, each
    // served with bytes after its own.
    #[tokio::test]
    async fn a_tampered_buckets_manifest_gives_the_sizes_of_what_it_serves_once_mended() {
        const UNIT: &str = "europe/water/all/simplified/arcs.tt.zst";
        const FILE: &str = "europe/admin/admin_cells.bin";
        let tampered = test_bucket::serve_tampered(test_bucket::template_components(), |path, bytes| {
            if path == UNIT || path == format!("{FILE}.zst") {
                bytes.extend_from_slice(b"and more");
            }
        }).await;
        let true_one = test_bucket::serve(test_bucket::template_components()).await;

        let sizes = |b: &TestBucket| (b.manifest.units[UNIT].size, b.manifest.files[FILE].size_zst);
        assert_eq!(sizes(&tampered), sizes(&true_one));
    }

    // A complete download leaves the ledger a line a file, each naming the
    // build's sha256, however many lines it held, and the stamp.
    #[tokio::test]
    async fn a_complete_download_leaves_the_ledger_a_line_a_file_and_the_stamp() {
        let s = sel("europe", "admin", "simplified", "major");
        let (failing, bucket) = (failing_at(FAILING_UNIT).await, test_bucket::serve(test_bucket::template_components()).await);
        let root = ScratchDir::new();
        older_build(&bucket, &s, root.path());
        assert!(download(&failing, &s, root.path()).await.is_err());
        let dir = root.path().join("europe");
        let lines = std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap().lines().count();

        download(&bucket, &s, root.path()).await.unwrap();

        let want = files_of(&bucket, &s);
        assert!(lines > want.len(), "{lines}");
        assert_eq!(std::fs::read_to_string(dir.join(FILE_LEDGER)).unwrap(), String::from_utf8(want[FILE_LEDGER].clone()).unwrap());
        assert_eq!(std::fs::read_to_string(dir.join(BUILD_STAMP)).unwrap(), stamp_text(test_bucket::DATE, &bucket.url, &s));
    }

    // A unit with one bad byte, in a file's bytes (decoded, of another
    // sha256) or in its stream (refused), fails its download, leaving none of
    // its files and no .tmp.
    #[tokio::test]
    async fn a_unit_with_one_bad_byte_fails_its_download_and_leaves_none_of_its_files() {
        let s = sel("europe", "admin", "simplified", "none");
        for (unit, at_end, why) in [
            ("europe/quality/simplified/admin_polygons.tt.zst", true, "admin_polygons.bin's sha256 is "),
            ("europe/admin/places.tt.zst", false, "a unit of transport version "),
        ] {
            let bucket = test_bucket::serve_tampered(test_bucket::template_components(), |path, bytes| {
                if path == unit {
                    let at = if at_end { bytes.len() - 1 } else { 5 };
                    bytes[at] ^= 0x10;
                }
            }).await;
            let root = ScratchDir::new();

            let got = download(&bucket, &s, root.path()).await.map_err(|e| e.to_string());

            let error = got.unwrap_err();
            assert!(error.starts_with(&format!("transport unit {unit}: transport: {why}")), "{error}");
            let left = held(&root.path().join("europe"));
            for f in &bucket.manifest.units[unit].files {
                assert!(!left.contains_key(basename(f)), "{unit}: {f} left");
            }
            assert!(left.keys().all(|n| !n.ends_with(".tmp")), "{unit}: {:?}", left.keys().collect::<Vec<_>>());
        }
    }

    // Downloads into a region dir go one at a time, those of other processes
    // too (a second server on the data dir, say): they share the dir's temp
    // names, ledger and stamp. One waits while another holds the dir's
    // download lock, fetching and writing nothing; reads the dir only once it
    // holds the lock, so that it finds what the other put there meanwhile
    // (here the whole selection, and it fetches nothing); and holds the lock
    // to its end: a try at it from another open fails each time the download
    // tells its progress.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_download_waits_while_another_holds_the_dirs_download_lock_and_then_holds_it() {
        let s = sel("europe", "admin", "simplified", "major");
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let (root, whole) = (ScratchDir::new(), ScratchDir::new());
        download(&bucket, &s, whole.path()).await.unwrap();
        let all = bucket.files_served();
        let dir = root.path().join("europe");
        std::fs::create_dir_all(&dir).unwrap();
        // Another open of the file: its lock is another's, as another process's would be.
        let other = std::fs::File::create(dir.join(DOWNLOAD_LOCK)).unwrap();
        other.lock().unwrap();
        let (client, free) = (reqwest::Client::new(), std::sync::Mutex::new(Vec::new()));
        let waiting = download_region(&client, &bucket.url, &bucket.manifest, &s, root.path(), |_| {
            free.lock().unwrap().push(std::fs::File::open(dir.join(DOWNLOAD_LOCK)).unwrap().try_lock().is_ok());
        });
        tokio::pin!(waiting);

        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut waiting).await.ok().map(|r| r.map_err(|e| e.to_string()));
        let (served, names) = (bucket.files_served(), held(&dir).into_keys().collect::<Vec<_>>());
        for (name, bytes) in held(&whole.path().join("europe")) {
            if name != DOWNLOAD_LOCK {
                let path = dir.join(name);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, bytes).unwrap();
            }
        }
        drop(other);
        let late = match early {
            Some(_) => None,
            None => Some(waiting.await.map(drop).map_err(|e| e.to_string())),
        };

        assert_eq!(early, None, "done while the lock was held");
        assert_eq!((served, names), (all, vec![DOWNLOAD_LOCK.to_string()]));
        assert_eq!(late, Some(Ok(())));
        assert_eq!(bucket.files_served(), all);
        assert!(held(&dir) == files_of(&bucket, &s));
        let free = free.lock().unwrap();
        assert!(free.len() > 2 && !free.contains(&true), "{free:?}");
    }

    /// Runs `f` as a server of the user of uid `uid` and group `gid`, of the
    /// group `shared` too, would under `umask`: on a thread whose file
    /// system ids, groups and umask are those (its own, unshared), given a
    /// runtime whose threads, started by it, take them too. As root only.
    #[cfg(target_os = "linux")]
    fn as_user<T: Send>(uid: u32, gid: u32, shared: u32, umask: libc::mode_t, f: impl FnOnce(&tokio::runtime::Runtime) -> T + Send) -> T {
        let become_user = move || unsafe {
            let groups = [shared];
            assert_eq!(libc::syscall(libc::SYS_setgroups, 1, groups.as_ptr()), 0);
            libc::syscall(libc::SYS_setfsgid, gid);
            libc::syscall(libc::SYS_setfsuid, uid);
            // Each returns the id it had: the second call tells the first took.
            assert_eq!((libc::syscall(libc::SYS_setfsgid, gid), libc::syscall(libc::SYS_setfsuid, uid)), (gid as libc::c_long, uid as libc::c_long));
        };
        std::thread::scope(|s| {
            s.spawn(|| {
                assert_eq!(unsafe { libc::unshare(libc::CLONE_FS) }, 0);
                unsafe { libc::umask(umask) };
                become_user();
                let rt = tokio::runtime::Builder::new_current_thread().enable_all().on_thread_start(become_user).build().unwrap();
                f(&rt)
            })
            .join()
            .unwrap()
        })
    }

    // Servers of several users can each download into one data dir where
    // each can write every file and dir the others' downloads make in it
    // (README). Two users, each of a group of their own and both of a third,
    // take turns in a data dir of that group with the setgid bit: A
    // downloads a selection, B switches the dir to another, A back to the
    // first, and B to the other again once kills of A's downloads left a
    // decode's dir and the temp files of the ledger and the stamp. Each has
    // a umask of 002: each download goes through, and the dir ends as B's
    // selection leaves it. Under a umask of 022, the region's dir made
    // group-writable by hand, B can't append to the ledger A made, nor
    // finish A's decode, and its downloads fail, naming the file and the
    // dir. Run as root, the downloads run as the users (as_user); else the
    // test can't be another user, and ends.
    #[cfg(target_os = "linux")]
    #[test]
    fn downloads_of_two_users_into_one_dir_go_through_where_each_has_umask_002() {
        use std::os::unix::fs::PermissionsExt;
        const SHARED: u32 = 65530;
        const A: (u32, u32) = (65531, 65531);
        const B: (u32, u32) = (65532, 65532);
        if unsafe { libc::geteuid() } != 0 {
            return;
        }
        let rt = tokio::runtime::Runtime::new().unwrap();
        let bucket = rt.block_on(test_bucket::serve(test_bucket::template_components()));
        let (major, none) = (sel("europe", "admin", "simplified", "major"), sel("europe", "admin", "simplified", "none"));
        let mut got = Vec::new();
        for umask in [0o022, 0o002] {
            let root = ScratchDir::new();
            let dir = root.path().join("europe");
            std::os::unix::fs::chown(root.path(), None, Some(SHARED)).unwrap();
            std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o2775)).unwrap();
            if umask == 0o022 {
                std::fs::create_dir(&dir).unwrap();
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o2775)).unwrap();
            }
            let run = |(uid, gid): (u32, u32), s: &RegionSelection| {
                let got = as_user(uid, gid, SHARED, umask, |rt| rt.block_on(download(&bucket, s, root.path())));
                got.map_err(|e| e.to_string().replace(&dir.display().to_string(), "<dir>"))
            };
            let mut turns = vec![run(A, &major), run(B, &none), run(A, &major)];
            // A's download of major killed once its pois decode put
            // poi_records.bin in (a_download_finishes_what_a_killed_decode_left_before_it_lists_the_files_to_remove),
            // and kills of others as they wrote the ledger and the stamp.
            as_user(A.0, A.1, SHARED, umask, |_| {
                let mut ledger = std::fs::OpenOptions::new().append(true).open(dir.join(FILE_LEDGER)).unwrap();
                std::io::Write::write_all(&mut ledger, b"poi_records.bin -\npoi_vertices.bin -\n").unwrap();
                std::fs::remove_file(dir.join(BUILD_STAMP)).unwrap();
                std::fs::create_dir(dir.join(KILLED_DECODES_DIR)).unwrap();
                std::fs::rename(dir.join("poi_records.bin"), dir.join(KILLED_DECODES_DIR).join(".earlier.poi_records.bin")).unwrap();
                std::fs::write(dir.join("poi_records.bin"), b"a member").unwrap();
                for name in [FILE_LEDGER, BUILD_STAMP] {
                    std::fs::write(dir.join(format!("{name}.tmp")), b"cut short").unwrap();
                }
            });
            turns.push(run(B, &none));
            let differ = if turns.iter().all(Result::is_ok) { differing(&held(&dir), &files_of(&bucket, &none)) } else { Vec::new() };
            got.push((umask, turns, differ));
        }
        let refused = vec![
            Ok(()),
            Err("I/O error: write <dir>/.file_sha256: Permission denied (os error 13)".to_string()),
            Ok(()),
            Err("I/O error: <dir>/.transport.9.0 can't be finished (Permission denied (os error 13)): it would put back poi_records.bin".to_string()),
        ];
        assert_eq!(got, [(0o022, refused, Vec::new()), (0o002, vec![Ok(()), Ok(()), Ok(()), Ok(())], Vec::new())]);
    }

    // Before a byte is fetched: a unit of another transport version, or one
    // holding a file the selection doesn't take, which its decode would
    // write beside the selection's.
    #[tokio::test]
    async fn a_unit_this_build_cant_take_is_refused_before_fetching_a_file() {
        let bucket = test_bucket::serve(test_bucket::template_components()).await;
        let s = wet("europe", "admin", "simplified", "none", "all");
        let unit = "europe/admin/places.tt.zst";
        for (change, error) in [
            (Box::new(|u: &mut UnitEntry| u.transport_version = TRANSPORT_VERSION + 1) as Box<dyn Fn(&mut UnitEntry)>,
             format!("transport unit {unit}: a unit of transport version {}: this build reads version {TRANSPORT_VERSION} only",
                     TRANSPORT_VERSION + 1)),
            (Box::new(|u: &mut UnitEntry| u.files.push("europe/full/street_ways.bin".into())),
             format!("transport unit {unit}: holds europe/full/street_ways.bin, which the selection doesn't take")),
            (Box::new(|u: &mut UnitEntry| u.files.push("europe/water/all/simplified/admin_cells.bin".into())),
             format!("transport unit {unit}: its files go in more than one dir")),
        ] {
            let mut manifest = bucket.manifest.clone();
            change(manifest.units.get_mut(unit).unwrap());
            let root = ScratchDir::new();

            let got = download_region(&reqwest::Client::new(), &bucket.url, &manifest, &s, root.path(), |_| {}).await.map_err(|e| e.to_string());

            assert_eq!(got, Err(error));
        }
        assert_eq!(bucket.files_served(), 0);
    }

    // compress_index.py publishes a unit for each dir holding all its files,
    // and a download decodes all of them: every selection takes all of a
    // unit's files in a dir or none.
    #[test]
    fn template_selections_take_all_of_a_units_files_or_none() {
        let (v, c) = template();
        for s in template_selections(&v) {
            let paths: BTreeSet<String> = resolve_files(&c, &s).unwrap().paths.into_iter().collect();
            let dirs: BTreeSet<&str> = paths.iter().map(|p| p.rsplit_once('/').unwrap().0).collect();
            for dir in dirs {
                for u in v["transport"]["units"].as_array().unwrap() {
                    let files: Vec<String> = u["files"].as_array().unwrap().iter().map(|f| format!("{dir}/{}", f.as_str().unwrap())).collect();
                    let taken = files.iter().filter(|f| paths.contains(*f)).count();
                    assert!(taken == 0 || taken == files.len(), "{s:?}: {taken} of {files:?}");
                }
            }
        }
    }

    #[test]
    fn download_error_display_strings() {
        assert_eq!(DownloadError::Http("boom".into()).to_string(), "HTTP error: boom");
        assert_eq!(DownloadError::Io("nope".into()).to_string(), "I/O error: nope");
        assert_eq!(
            DownloadError::HashMismatch {
                path: "a/b.bin".into(),
                expected: "deadbeef".into(),
                got: "cafef00d".into(),
            }.to_string(),
            "sha256 mismatch on a/b.bin: expected deadbeef, got cafef00d"
        );
        assert_eq!(
            DownloadError::NotInManifest("x.bin".into()).to_string(),
            "file not in manifest: x.bin"
        );
        assert_eq!(
            DownloadError::Decompress("bad frame".into()).to_string(),
            "zstd decompress: bad frame"
        );
        assert_eq!(
            DownloadError::UnknownRegion("atlantis".into()).to_string(),
            "unknown region: atlantis"
        );
        assert_eq!(
            DownloadError::NotOffered { axis: "quality", value: "q2.5".into(), offered: vec!["exact".into(), "simplified".into()] }.to_string(),
            "this build has no quality \"q2.5\"; it offers quality: exact, simplified"
        );
        assert_eq!(
            DownloadError::NotOffered { axis: "mode", value: "full".into(), offered: Vec::new() }.to_string(),
            "this build has no mode \"full\"; it offers mode: (none)"
        );
        assert_eq!(
            DownloadError::MissingComponent("dir.admin-minimal".into()).to_string(),
            "the manifest names component \"dir.admin-minimal\" but does not define it"
        );
        assert_eq!(
            DownloadError::BadDir { component: "water.all".into(), dir: "../up".into() }.to_string(),
            "the manifest's component \"water.all\" puts its files in \"../up\", which is no dir of the region's"
        );
        assert_eq!(
            DownloadError::Transport("europe/admin/places.tt.zst: transport: the unit ends early, past byte 12".into()).to_string(),
            "transport unit europe/admin/places.tt.zst: transport: the unit ends early, past byte 12"
        );
        assert_eq!(
            DownloadError::Size("europe/admin_cells.bin runs past its 12 bytes".into()).to_string(),
            "wrong size: europe/admin_cells.bin runs past its 12 bytes"
        );
    }
}
