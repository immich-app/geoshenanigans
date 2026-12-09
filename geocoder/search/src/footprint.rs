//! Publisher measurements of a single device build in a fresh directory.
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};

struct Measurement {
    scratch: PathBuf,
    peak: Mutex<io::Result<u64>>,
    merges: Mutex<Vec<String>>,
}

// Only the publisher's one-build CLI process installs a measurement.
static MEASUREMENT: OnceLock<Measurement> = OnceLock::new();

/// Runs one publisher measurement. A reused directory could skip the build or count obsolete files.
pub fn measure(
    out: &Path,
    build: impl FnOnce(&Path) -> Result<(), String>,
) -> io::Result<(u64, u64)> {
    fs::create_dir(out)?;
    let scratch = out
        .canonicalize()?
        .join(crate::constants::BUILD_SCRATCH_DIR);
    MEASUREMENT
        .set(Measurement {
            scratch,
            peak: Mutex::new(Ok(0)),
            merges: Mutex::new(Vec::new()),
        })
        .map_err(|_| io::Error::other("already measuring a device build"))?;
    build(out).map_err(io::Error::other)?;
    let mut installed = 0;
    for entry in fs::read_dir(out)? {
        let file = entry?.metadata()?;
        if !file.is_file() {
            return Err(io::Error::other("unexpected directory in device index"));
        }
        installed += file.len();
    }
    let guard = MEASUREMENT.get().unwrap().peak.lock().unwrap();
    let peak = guard
        .as_ref()
        .copied()
        .map_err(|e| io::Error::other(e.to_string()))?;
    Ok((installed, peak))
}

/// Records a sort's merge plan for the measurement's report: the runs it spilled, against the
/// merge's fan-in, and the passes and rewritten bytes they took.
pub(crate) fn merged(tag: &str, runs: usize, fan_in: usize, passes: usize, rewritten: u64) {
    if let Some(m) = MEASUREMENT.get() {
        let plan = format!("sort {tag}: {runs} runs (fan-in {fan_in}), {passes} passes, {rewritten} bytes rewritten");
        m.merges.lock().unwrap().push(plan);
    }
}

/// The merge plans of the measured build's sorts, in the order they merged.
pub fn merge_plans() -> Vec<String> {
    MEASUREMENT
        .get()
        .map_or_else(Vec::new, |m| m.merges.lock().unwrap().clone())
}

/// Scratch files grow between releases. Observe just before releasing runs, temporary columns,
/// prefix files and the final scratch directory, so even a short-lived peak is accounted for.
pub(crate) fn before_release() {
    if let Some(m) = MEASUREMENT.get() {
        let mut peak = m.peak.lock().unwrap();
        if let Ok(previous) = *peak {
            *peak = live_bytes(&m.scratch).map(|bytes| previous.max(bytes));
        }
    }
}

#[cfg(target_os = "linux")]
fn live_bytes(root: &Path) -> io::Result<u64> {
    use std::collections::HashSet;
    use std::os::unix::fs::MetadataExt;
    let mut bytes = 0;
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_dir() {
                dirs.push(entry.path());
            } else if meta.is_file() {
                bytes += meta.len();
            }
        }
    }
    // tempfile_in creates unlinked inodes. Multiple readers of one inode still occupy it once.
    let mut seen = HashSet::new();
    for fd in fs::read_dir("/proc/self/fd")? {
        let path = fd?.path();
        let target = match fs::read_link(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            target => target?,
        };
        if target.starts_with(root) {
            let meta = fs::metadata(path)?;
            if meta.is_file() && meta.nlink() == 0 && seen.insert((meta.dev(), meta.ino())) {
                bytes += meta.len();
            }
        }
    }
    Ok(bytes)
}

#[cfg(not(target_os = "linux"))]
fn live_bytes(_: &Path) -> io::Result<u64> {
    Err(io::Error::other(
        "device scratch measurement requires Linux procfs",
    ))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn scratch_includes_anonymous_files_once_and_excludes_the_staged_index() {
        let root = tempfile::tempdir().unwrap();
        let scratch = root.path().join(".scratch");
        std::fs::create_dir(&scratch).unwrap();
        let mut unnamed = tempfile::tempfile_in(&scratch).unwrap();
        unnamed.write_all(b"abc").unwrap();
        let _duplicate = unnamed.try_clone().unwrap();
        let run = scratch.join("run");
        std::fs::write(&run, b"hello").unwrap();
        let _reader = std::fs::File::open(run).unwrap();
        std::fs::write(root.path().join("places.imp"), b"installed").unwrap();
        assert_eq!(live_bytes(&scratch).unwrap(), 8);
        drop(unnamed);
        drop(_duplicate);
        assert_eq!(live_bytes(&scratch).unwrap(), 5);
    }
}
