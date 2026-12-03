//! Apply one directory in the short-lived patch child. The codecs use process-wide state.
use std::{
    ffi::{c_char, c_int, CString},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};
use std::{fs, io};
use zstd_sys as _;

unsafe extern "C" {
    fn geocoder_patch_main(argc: c_int, argv: *mut *mut c_char) -> c_int;
}

pub fn apply(
    old: &Path,
    patch: &Path,
    out: &Path,
    threads: bool,
    scratch: &Path,
) -> Result<(), String> {
    static USED: AtomicBool = AtomicBool::new(false);
    if USED.load(Ordering::SeqCst) {
        return Err("start a new patch child for each directory".into());
    }
    let work = output_directory(out).map_err(|e| e.to_string())?;
    let mut args = vec![
        Path::new("geocoder-patch"),
        old,
        patch,
        Path::new("-o"),
        work.path(),
        Path::new("--scratch"),
        scratch,
    ];
    if threads {
        args.push(Path::new("--threads"))
    }
    let args: Vec<_> = args
        .iter()
        .map(|p| CString::new(p.as_os_str().as_encoded_bytes()).map_err(|e| e.to_string()))
        .collect::<Result<_, _>>()?;
    let mut argv: Vec<_> = args.iter().map(|s| s.as_ptr().cast_mut()).collect();
    argv.push(std::ptr::null_mut());
    if USED.swap(true, Ordering::SeqCst) {
        return Err("start a new patch child for each directory".into());
    }
    // The command only reads argv, and catches C++ exceptions before returning.
    let rc = unsafe { geocoder_patch_main(args.len() as c_int, argv.as_mut_ptr()) };
    if rc == 0 {
        fs::rename(work.path(), out).map_err(|e| e.to_string())
    } else {
        Err(format!(
            "patch failed for {} (status {rc})",
            patch.display()
        ))
    }
}

// Keep a killed decoder's partial files outside the requested destination.
fn output_directory(out: &Path) -> io::Result<tempfile::TempDir> {
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    match out.symlink_metadata() {
        Ok(m) if m.is_dir() && fs::read_dir(out)?.next().is_none() => (),
        Ok(_) => {
            return Err(io::Error::other(
                "patch output must be absent or an empty directory",
            ))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    tempfile::Builder::new()
        .prefix(".geocoder-patch-output-")
        .tempdir_in(parent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_output_can_be_retried_and_existing_data_is_protected() {
        const ENV: &str = "GEOCODER_PATCH_CRASH_OUTPUT";
        if let Some(out) = std::env::var_os(ENV) {
            let pending = output_directory(Path::new(&out)).unwrap();
            fs::write(pending.path().join("member"), b"partial").unwrap();
            std::process::exit(24);
        }
        let root = tempfile::tempdir().unwrap();
        let out = root.path().join("nested/variant");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "patch::tests::interrupted_output_can_be_retried_and_existing_data_is_protected",
            ])
            .env(ENV, &out)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(24));
        assert!(!out.exists());
        fs::create_dir(&out).unwrap();
        let retry = output_directory(&out).unwrap();
        fs::write(retry.path().join("member"), b"complete").unwrap();
        fs::rename(retry.path(), &out).unwrap();
        assert!(output_directory(&out).is_err());
        assert_eq!(fs::read(out.join("member")).unwrap(), b"complete");
        #[cfg(unix)]
        {
            let link = root.path().join("link");
            std::os::unix::fs::symlink(&out, &link).unwrap();
            assert!(output_directory(&link).is_err());
        }
    }
}
