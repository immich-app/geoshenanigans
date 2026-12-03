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
