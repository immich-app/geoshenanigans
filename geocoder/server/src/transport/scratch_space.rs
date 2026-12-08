//! The publisher charges each append-only scratch file's final size for its entire lifetime.
//! A sealed run still occupies disk until its path is dropped by its last reader.
use std::cell::RefCell;
use std::io;
use std::path::Path;
use std::rc::Rc;

const ALLOCATION_BLOCK: u64 = 64 << 10;

#[derive(Default)]
struct Trace {
    changes: Vec<i128>,
    error: Option<io::Error>,
}

type Recorder = Rc<RefCell<Trace>>;
thread_local! { static ACTIVE: RefCell<Option<Recorder>> = const { RefCell::new(None) }; }

pub(super) struct Lifetime {
    recorder: Recorder,
    opened: usize,
}

impl Lifetime {
    pub fn start() -> Option<Self> {
        let recorder = ACTIVE.with_borrow(Clone::clone)?;
        let opened = {
            let mut trace = recorder.borrow_mut();
            let opened = trace.changes.len();
            trace.changes.push(0);
            opened
        };
        Some(Self { recorder, opened })
    }

    pub fn finish(&self, path: &Path) {
        let mut trace = self.recorder.borrow_mut();
        match path.metadata() {
            Ok(stat) => {
                let bytes = i128::from(stat.len().div_ceil(ALLOCATION_BLOCK)) * i128::from(ALLOCATION_BLOCK);
                trace.changes[self.opened] = bytes;
                trace.changes.push(-bytes);
            }
            Err(e) => trace.error = Some(e),
        }
    }
}

pub(super) fn measure<T>(work: impl FnOnce() -> io::Result<T>) -> io::Result<(T, u64)> {
    struct Restore(Option<Recorder>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ACTIVE.set(self.0.take());
        }
    }
    let recorder = Recorder::default();
    let _restore = Restore(ACTIVE.replace(Some(recorder.clone())));
    let result = work()?;
    let trace = recorder.take();
    if let Some(error) = trace.error { return Err(error); }
    let (mut live, mut peak) = (0, 0);
    for change in trace.changes {
        live += change;
        peak = peak.max(live);
    }
    let peak = u64::try_from(peak).map_err(|_| io::Error::other("scratch size exceeds u64"))?;
    Ok((result, peak))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{scratch_dir::ScratchDir, transport::container::ScratchTable};

    #[test]
    fn sealed_files_stay_charged_and_disjoint_files_share_space() {
        let dir = ScratchDir::new();
        let (_, peak) = measure(|| {
            let make = |bytes| -> io::Result<_> {
                let mut t = ScratchTable::create(dir.path(), "names")?;
                t.put(&vec![1; bytes])?;
                t.seal()
            };
            let first = make(1)?;
            let second = make(ALLOCATION_BLOCK as usize + 1)?;
            drop((first, second));
            drop(make(1)?);
            Ok(())
        }).unwrap();
        assert_eq!(peak, 3 * ALLOCATION_BLOCK);
        let (((), inner), outer) = measure(|| measure(|| Ok(()))).unwrap();
        assert_eq!((inner, outer), (0, 0));
        assert_eq!(measure(|| Ok(())).unwrap().1, 0);
    }

    #[test]
    fn a_missing_scratch_table_cannot_produce_a_partial_bound() {
        let dir = ScratchDir::new();
        let error = measure(|| {
            let table = ScratchTable::create(dir.path(), "names")?;
            let path = std::fs::read_dir(dir.path())?.next().unwrap()?.path();
            // Close the writer first so deletion is permitted on Windows as well.
            let path_guard = table.seal()?;
            std::fs::remove_file(path)?;
            drop(path_guard);
            Ok(())
        }).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(measure(|| Ok(())).unwrap().1, 0);
    }

}
