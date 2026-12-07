//! A failed worker must still settle the JS deferred that owns its threadsafe function.
use napi::{Error, Result};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, JoinHandle};

pub fn start<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<JoinHandle<T>> {
    Builder::new()
        .spawn(work)
        .map_err(|e| Error::from_reason(format!("could not start worker: {e}")))
}

/// Called only inside a dedicated short-lived thread (`start`'s: an audit's, a background place
/// search open's), whose priority it sets alone on Linux; the threads it starts inherit it.
pub fn background_priority() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        // Linux applies PRIO_PROCESS with who=0 to the calling thread.
        const IDLE_NICE: libc::c_int = 19;
        if unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, IDLE_NICE) } != 0 {
            return Err(Error::from_reason(std::io::Error::last_os_error().to_string()));
        }
    }
    #[cfg(target_os = "macos")]
    {
        let rc = unsafe { libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_BACKGROUND, 0) };
        if rc != 0 {
            return Err(Error::from_reason(std::io::Error::from_raw_os_error(rc).to_string()));
        }
    }
    Ok(())
}

pub fn guarded<T>(work: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|payload| {
        let message = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("unknown panic");
        Err(Error::from_reason(format!("worker panicked: {message}")))
    })
}

pub fn dispatch<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static, complete: impl FnOnce(Result<T>) + Send + 'static) {
    let completion = Arc::new(Mutex::new(Some(complete)));
    let running = completion.clone();
    let started = start(move || {
        let complete = running.lock().unwrap().take().unwrap();
        complete(guarded(work));
    });
    if let Err(error) = started {
        let complete = completion.lock().unwrap().take().unwrap();
        complete(Err(error));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    #[cfg(target_os = "linux")]
    fn the_audit_thread_runs_at_background_priority() {
        start(|| {
            background_priority().unwrap();
            assert_eq!(unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) }, 19);
        }).unwrap().join().unwrap();
    }

    #[test]
    fn panic_with_owned_or_opaque_payload_is_reported() {
        let owned = guarded::<()>(|| std::panic::panic_any(String::from("engine failed"))).unwrap_err();
        assert_eq!(owned.reason, "worker panicked: engine failed");
        let opaque = guarded::<()>(|| std::panic::panic_any(())).unwrap_err();
        assert_eq!(opaque.reason, "worker panicked: unknown panic");
    }

    #[test]
    fn panic_in_worker_delivers_an_error_to_its_completion() {
        let (send, receive) = mpsc::channel();
        dispatch(
            || -> Result<()> { panic!("invalid index") },
            move |result| send.send(result).unwrap(),
        );
        let error = receive.recv().unwrap().unwrap_err();
        assert!(error.reason.contains("panicked"));
        assert!(error.reason.contains("invalid index"));
    }
}
