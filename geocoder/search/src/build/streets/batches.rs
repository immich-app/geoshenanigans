use super::*;
use std::{ops::Range, sync::mpsc::sync_channel};

/// Keep each worker's boundary and spelling caches warm. A bounded channel per
/// worker lets the writer assign group and number IDs in source row order.
pub(super) fn scan<S, T: Send>(
    count: u32,
    workers: usize,
    init: impl Fn() -> io::Result<S> + Sync,
    read: impl Fn(&mut S, Range<u32>) -> io::Result<Vec<T>> + Sync,
    mut consume: impl FnMut(T) -> io::Result<()>,
) -> io::Result<()> {
    if count == 0 {
        return Ok(());
    }
    let batches = count.div_ceil(ADDRESS_BATCH_ROWS) as usize;
    let workers = workers.min(batches);
    let range = |i: usize| {
        let first = i as u32 * ADDRESS_BATCH_ROWS;
        first..count.min(first.saturating_add(ADDRESS_BATCH_ROWS))
    };
    if workers <= 1 {
        let mut state = init()?;
        for i in 0..batches {
            for row in read(&mut state, range(i))? {
                consume(row)?;
            }
        }
        return Ok(());
    }
    std::thread::scope(|scope| {
        let mut rx = Vec::new();
        for i in 0..workers {
            let (tx, channel) = sync_channel(0);
            rx.push(channel);
            let (init, read) = (&init, &read);
            scope.spawn(move || {
                let mut state = match init() {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        return;
                    }
                };
                for n in (i..batches).step_by(workers) {
                    let batch = read(&mut state, range(n));
                    let failed = batch.is_err();
                    if tx.send(batch).is_err() || failed {
                        break;
                    }
                }
            });
        }
        for b in 0..batches {
            let rows = rx[b % workers].recv().map_err(|e| invalid(e.to_string()))??;
            for row in rows {
                consume(row)?;
            }
        }
        Ok(())
    })
}
