//! Coordination for the decoded reader's default footer options only.
//! A generation uniquely identifies a registered path and size. No path,
//! credential, reader, or strong metadata reference lives in the map.

use super::{ParquetMetaData, Scope};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};
use tokio::sync::watch;

type Key = (Scope, u64, Option<usize>);
type Signal = watch::Sender<Weak<ParquetMetaData>>;
static ACTIVE: LazyLock<Mutex<HashMap<Key, Option<Signal>>>> = LazyLock::new(Mutex::default);

pub(crate) enum Turn {
    Hit(Arc<ParquetMetaData>),
    Read(Leader),
    Wait(watch::Receiver<Weak<ParquetMetaData>>),
}

pub(crate) struct Leader(Key, Option<Weak<ParquetMetaData>>);

impl Leader {
    pub(crate) fn published(&mut self, metadata: &Arc<ParquetMetaData>) {
        self.1 = Some(Arc::downgrade(metadata));
    }
}

impl Drop for Leader {
    fn drop(&mut self) {
        // Closing without a result lets each waiter retry on its own reader.
        let signal = ACTIVE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0)
            .flatten();
        if let (Some(signal), Some(metadata)) = (signal, self.1.take()) {
            let _ = signal.send(metadata);
        }
    }
}

pub(super) fn claim(scope: Scope, generation: u64, hint: Option<usize>) -> Option<Turn> {
    let key = (scope, generation, hint);
    let mut active = ACTIVE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(slot) = active.get_mut(&key) {
        let signal = slot.get_or_insert_with(|| watch::channel(Weak::new()).0);
        return (signal.receiver_count() < 32).then(|| Turn::Wait(signal.subscribe()));
    }
    if active.len() >= 256 {
        return None;
    }
    active.insert(key, None);
    Some(Turn::Read(Leader(key, None)))
}
