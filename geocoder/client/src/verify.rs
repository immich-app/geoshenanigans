use crate::{
    constants::{SEARCH_DIR, SHA256_HEX_LEN, STAMP},
    plan::Stamp,
    resolve::{relative, Manifest, SelectionFiles},
    stage::invalid,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufRead, BufReader, Write},
    path::Path,
};

pub fn valid_hash(hash: &str) -> bool {
    hash.len() == SHA256_HEX_LEN && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Serialize, Deserialize)]
pub struct Generation {
    #[serde(flatten)]
    pub stamp: Stamp,
    pub files: BTreeMap<String, String>,
    /// Publisher path to installed name, including optional members present on this date.
    pub sources: BTreeMap<String, String>,
}
fn sync(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}
fn inspect(
    root: &Path,
    dir: &Path,
    spec: &SelectionFiles,
    hashes: &mut BTreeMap<String, String>,
) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let name = path
            .strip_prefix(root)
            .unwrap()
            .to_str()
            .ok_or_else(|| invalid("invalid UTF-8 filename"))?;
        let ty = entry.file_type()?;
        if ty.is_dir() {
            inspect(root, &path, spec, hashes)?;
            continue;
        }
        let local_index = name.starts_with(&format!("{SEARCH_DIR}/"));
        if !ty.is_file() || (!spec.files.contains_key(name) && !local_index) {
            return Err(invalid(format!("unexpected file {name}")));
        }
        let mut file = fs::File::open(&path)?;
        let mut digest = Sha256::new();
        let size = file.metadata()?.len();
        let mut reader = BufReader::new(&mut file);
        loop {
            let chunk = reader.fill_buf()?;
            if chunk.is_empty() {
                break;
            }
            digest.update(chunk);
            let consumed = chunk.len();
            reader.consume(consumed);
        }
        let hash = hex::encode(digest.finalize());
        if let Some(expected) = spec.files.get(name) {
            if size != expected.size || !hash.eq_ignore_ascii_case(&expected.sha256) {
                return Err(invalid(format!("hash or size mismatch for {name}")));
            }
        }
        file.sync_all()?;
        hashes.insert(name.into(), hash);
    }
    sync(dir)
}

pub fn verify(stage: &Path, spec: &SelectionFiles) -> io::Result<BTreeMap<String, String>> {
    let mut hashes = BTreeMap::new();
    inspect(stage, stage, spec, &mut hashes)?;
    for name in spec.files.keys() {
        if !hashes.contains_key(name) {
            return Err(invalid(format!("missing file {name}")));
        }
    }
    Ok(hashes)
}

/// The caller holds the dataset writer lock. Its opener validates both engines and smoke points.
pub fn publish(
    root: &Path,
    stage: &Path,
    name: &str,
    stamp: &Stamp,
    manifest: &Manifest,
    shipped: bool,
    test_open: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    if !relative(name) || name.contains('/') {
        return Err(invalid("invalid generation name"));
    }
    let staging = root.join("staging");
    if !stage.canonicalize()?.starts_with(staging.canonicalize()?) {
        return Err(invalid("outside staging"));
    }
    let generations = root.join("generations");
    fs::create_dir_all(&generations)?;
    let dest = generations.join(name);
    if dest.try_exists()? {
        return Err(invalid("generation already exists"));
    }
    let build = &manifest.config.build;
    if build.date != stamp.build_date
        || build.version != Some(stamp.build_version)
        || build.patch_version != Some(stamp.patch_version)
    {
        return Err(invalid("stamp differs from manifest"));
    }
    let spec = manifest
        .resolve(&stamp.selection, shipped)
        .map_err(invalid)?;
    let files = verify(stage, &spec)?;
    let sources = spec
        .files
        .iter()
        .map(|(dest, f)| (f.source.clone(), dest.clone()))
        .collect();
    test_open(stage)?;
    let mut written = fs::File::create_new(stage.join(STAMP))?;
    serde_json::to_writer(
        &mut written,
        &Generation {
            stamp: stamp.clone(),
            files,
            sources,
        },
    )?;
    written.sync_all()?;
    sync(stage)?;
    let mut pointer = tempfile::NamedTempFile::new_in(root)?;
    writeln!(pointer, "{name}")?;
    pointer.as_file().sync_all()?;
    fs::rename(stage, &dest)?;
    sync(&generations)?;
    sync(stage.parent().unwrap())?;
    pointer.persist(root.join("current"))?;
    sync(root)
}

pub fn read_stamp(dir: &Path) -> io::Result<Generation> {
    Ok(serde_json::from_reader(fs::File::open(dir.join(STAMP))?)?)
}
