//! One notification per eligible file generation, row group and missing
//! projection. The cache holds compact physical columns before widening.

use crate::io_cache::{DecodedKey, Scope};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};
use tokio::sync::watch;

type Key = (Scope, DecodedKey, Vec<usize>);

/// Scans that may wait on one leader. A waiter costs a channel receiver;
/// past this a scan decodes the chunks itself. At 32, 64 concurrent cold
/// scans of one row group decoded it 8 times instead of once (STAB-1).
const WAITERS: usize = 256;
/// Chunk sets decoding at once with a shared turn.
const ACTIVE_FILLS: usize = 256;
static ACTIVE: LazyLock<Mutex<HashMap<Key, watch::Sender<()>>>> = LazyLock::new(Mutex::default);

pub(super) enum Turn {
    Read(Leader),
    Wait(watch::Receiver<()>),
}

pub(super) struct Leader(Key);

impl Drop for Leader {
    fn drop(&mut self) {
        // Closing the channel wakes every waiter, including on cancellation.
        let signal = ACTIVE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
        drop(signal);
    }
}

pub(super) fn claim(scope: Scope, chunk: DecodedKey, columns: &[usize]) -> Option<Turn> {
    if columns.len() > 128 {
        return None;
    }
    let key = (scope, chunk, columns.to_vec());
    let mut active = ACTIVE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(signal) = active.get(&key) {
        return (signal.receiver_count() < WAITERS).then(|| Turn::Wait(signal.subscribe()));
    }
    if active.len() >= ACTIVE_FILLS {
        return None;
    }
    let (signal, _) = watch::channel(());
    active.insert(key.clone(), signal);
    Some(Turn::Read(Leader(key)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io_cache::scope;
    use iceberg::io::StorageConfig;
    use std::sync::Arc;

    #[tokio::test]
    async fn a_cancelled_leader_releases_only_its_own_waiters() {
        let credential = |name| scope(&StorageConfig::new().with_prop("profile", name));
        let key = (Arc::from("memory://overlap/test"), 42, 0, 0, 1);
        let read = || claim(credential("first"), key.clone(), &[0, 1]).unwrap();
        let Turn::Read(first) = read() else {
            panic!("first request must lead")
        };
        let Turn::Wait(mut waiter) = read() else {
            panic!("identical projection must wait")
        };
        let Turn::Read(other) = claim(credential("second"), key.clone(), &[0, 1]).unwrap() else {
            panic!("different credential waited")
        };
        let Turn::Read(projection) = claim(credential("first"), key.clone(), &[0]).unwrap() else {
            panic!("different projection waited")
        };
        let guards: Vec<_> = (0..WAITERS - 1).map(|_| read()).collect();
        assert!(claim(credential("first"), key.clone(), &[0, 1]).is_none());
        drop(guards);
        let handle = tokio::spawn(async move {
            let _guard = first;
            std::future::pending::<()>().await
        });
        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        assert!(waiter.changed().await.is_err());
        assert!(matches!(read(), Turn::Read(_)));
        drop((other, projection));
    }
}
