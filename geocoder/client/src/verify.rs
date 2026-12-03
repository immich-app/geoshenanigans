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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VerifiedFile {
    pub sha256: String,
    pub size: u64,
}
pub type VerifiedFiles = BTreeMap<String, VerifiedFile>;

#[derive(Serialize, Deserialize)]
pub struct Generation {
    #[serde(flatten)]
    pub stamp: Stamp,
    pub files: VerifiedFiles,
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
    saved: Option<&Generation>,
    hashes: &mut VerifiedFiles,
    durable: bool,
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
        if name == STAMP && ty.is_file() {
            continue;
        }
        if ty.is_dir() {
            inspect(root, &path, spec, saved, hashes, durable)?;
            continue;
        }
        let local_index = name.starts_with(&format!("{SEARCH_DIR}/"));
        let stamped = saved.is_some_and(|generation| generation.files.contains_key(name));
        if !ty.is_file() || (!spec.files.contains_key(name) && !local_index && !stamped) {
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
        if durable {
            file.sync_all()?;
        }
        hashes.insert(name.into(), VerifiedFile { sha256: hash, size });
    }
    if durable {
        sync(dir)?;
    }
    Ok(())
}

pub fn verify(stage: &Path, spec: &SelectionFiles) -> io::Result<BTreeMap<String, String>> {
    Ok(verified_files(stage, spec)?
        .into_iter()
        .map(|(name, f)| (name, f.sha256))
        .collect())
}

fn verified_files(stage: &Path, spec: &SelectionFiles) -> io::Result<VerifiedFiles> {
    let saved = optional_stamp(stage)?;
    check_files(stage, spec, saved.as_ref(), true)
}

/// Re-read all serving bytes against the required stamp. The generation is already durable.
pub fn audit(dir: &Path) -> io::Result<Stamp> {
    let saved = read_stamp(dir)?;
    check_files(dir, &SelectionFiles::default(), Some(&saved), false)?;
    Ok(saved.stamp)
}

fn check_files(
    stage: &Path,
    spec: &SelectionFiles,
    saved: Option<&Generation>,
    durable: bool,
) -> io::Result<VerifiedFiles> {
    let mut hashes = BTreeMap::new();
    inspect(stage, stage, spec, saved, &mut hashes, durable)?;
    for name in spec.files.keys() {
        if !hashes.contains_key(name) {
            return Err(invalid(format!("missing file {name}")));
        }
    }
    if let Some(generation) = saved {
        if generation.files != hashes {
            return Err(invalid("file hashes differ from the generation stamp"));
        }
    }
    Ok(hashes)
}

fn directory_exists(path: &Path) -> io::Result<bool> {
    match path.symlink_metadata() {
        Ok(entry) if entry.is_dir() => Ok(true),
        Ok(_) => Err(invalid(format!("expected directory at {}", path.display()))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Hold the database dataset lock and root directory flock through publication.
/// Use a unique name for each publication and reuse it only to retry that publication.
/// A mismatched non-current destination is replaced during recovery. Supply the names
/// retained for lagging workers until cleanup has confirmed their release.
#[allow(clippy::too_many_arguments)]
pub fn publish(
    root: &Path,
    stage: &Path,
    name: &str,
    stamp: &Stamp,
    manifest: &Manifest,
    shipped: bool,
    retained_names: &[String],
    mut test_open: impl FnMut(&Path, &VerifiedFiles) -> io::Result<()>,
) -> io::Result<()> {
    if !relative(name) || name.contains('/') {
        return Err(invalid("invalid generation name"));
    }
    let staging = root.join("staging");
    let relative_stage = stage
        .strip_prefix(&staging)
        .map_err(|_| invalid("outside staging"))?;
    if relative_stage.components().next().is_none() {
        return Err(invalid("expected a generation inside staging"));
    }
    let mut parent = staging.clone();
    let mut stage_exists = directory_exists(&parent)?;
    for component in relative_stage.components() {
        let std::path::Component::Normal(name) = component else {
            return Err(invalid("outside staging"));
        };
        parent.push(name);
        stage_exists = directory_exists(&parent)?;
    }
    let generations = root.join("generations");
    fs::create_dir_all(&generations)?;
    directory_exists(&generations)?;
    let dest = generations.join(name);
    let installed = directory_exists(&dest)?;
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

    let sources = spec
        .files
        .iter()
        .map(|(dest, f)| (f.source.clone(), dest.clone()))
        .collect();
    let mut reuse = false;
    if installed {
        let check = (|| {
            let saved = read_stamp(&dest)?;
            if &saved.stamp != stamp || saved.sources != sources {
                return Err(invalid("installed generation differs from request"));
            }
            let files = verified_files(&dest, &spec)?;
            test_open(&dest, &files)
        })();
        match check {
            Ok(()) => {
                reuse = true;
                if stage_exists {
                    fs::remove_dir_all(stage)?;
                    sync(stage.parent().unwrap())?;
                }
            }
            Err(error) => {
                if !stage_exists {
                    return Err(error);
                }
                match fs::read_to_string(root.join("current")) {
                    Ok(pointer) if pointer.trim_end() == name => return Err(error),
                    Ok(pointer)
                        if relative(pointer.trim_end()) && !pointer.trim_end().contains('/') =>
                    {
                        ()
                    }
                    Ok(_) => return Err(invalid("invalid current generation name")),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                    Err(e) => return Err(e),
                }
            }
        }
    }
    if !reuse {
        if retained_names.iter().any(|retained| retained == name) {
            return Err(invalid("generation name is retained for a worker"));
        }
        let files = verified_files(stage, &spec)?;
        test_open(stage, &files)?;
        write_stamp(stage, |out| {
            Ok(serde_json::to_writer(
                out,
                &Generation {
                    stamp: stamp.clone(),
                    files,
                    sources,
                },
            )?)
        })?;
        sync(stage)?;
        if installed {
            // Keep the orphan until its replacement is verified and durable.
            fs::remove_dir_all(&dest)?;
        }
        fs::rename(stage, &dest)?;
        sync(stage.parent().unwrap())?;
    }
    sync(&generations)?;
    let mut pointer = tempfile::NamedTempFile::new_in(root)?;
    writeln!(pointer, "{name}")?;
    pointer.as_file().sync_all()?;
    pointer.persist(root.join("current"))?;
    sync(root)
}

pub fn read_stamp(dir: &Path) -> io::Result<Generation> {
    let path = dir.join(STAMP);
    if !path.symlink_metadata()?.is_file() {
        return Err(invalid("generation stamp must be a regular file"));
    }
    Ok(serde_json::from_reader(fs::File::open(path)?)?)
}

pub fn optional_stamp(dir: &Path) -> io::Result<Option<Generation>> {
    match read_stamp(dir) {
        Ok(stamp) => Ok(Some(stamp)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn write_stamp(
    stage: &Path,
    write: impl FnOnce(&mut fs::File) -> io::Result<()>,
) -> io::Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(
        stage
            .parent()
            .ok_or_else(|| invalid("missing staging parent"))?,
    )?;
    write(tmp.as_file_mut())?;
    tmp.as_file().sync_all()?;
    tmp.persist(stage.join(STAMP))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn interrupted_stamp_write_leaves_a_verifiable_stage() {
        const ENV: &str = "GEOCODER_STAMP_CRASH_STAGE";
        if let Some(stage) = std::env::var_os(ENV) {
            write_stamp(Path::new(&stage), |out| {
                out.write_all(b"{")?;
                std::process::exit(23);
            })
            .unwrap();
        }
        let root = tempfile::tempdir().unwrap();
        let stage = root.path().join("staging");
        fs::create_dir(&stage).unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "verify::tests::interrupted_stamp_write_leaves_a_verifiable_stage",
            ])
            .env(ENV, &stage)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(23));
        verify(&stage, &SelectionFiles::default()).unwrap();
        write_stamp(&stage, |out| out.write_all(b"complete")).unwrap();
        assert_eq!(fs::read(stage.join(STAMP)).unwrap(), b"complete");
    }
}
