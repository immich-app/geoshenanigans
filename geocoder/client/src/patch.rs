//! Apply one directory in the short-lived patch child. The codecs use process-wide state.
use std::{
    ffi::{c_char, c_int, CString},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};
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
    let mut args = vec![
        Path::new("geocoder-patch"),
        old,
        patch,
        Path::new("-o"),
        out,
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
        Ok(())
    } else {
        Err(format!(
            "patch failed for {} (status {rc})",
            patch.display()
        ))
    }
}
