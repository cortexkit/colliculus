use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

#[derive(Clone, Default)]
pub(super) struct TaskGates {
    entries: Arc<Mutex<HashMap<String, Weak<Entry>>>>,
}

struct Entry {
    id: String,
    gates: TaskGates,
    lock: Arc<AsyncMutex<()>>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        let mut entries = self.gates.entries.lock().unwrap();
        // An acquirer may already have replaced this entry after its last owner left.
        if entries
            .get(&self.id)
            .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
        {
            entries.remove(&self.id);
        }
    }
}

pub(super) struct TaskGuard {
    // Drop the mutex guard before releasing our reference to the entry.
    _guard: OwnedMutexGuard<()>,
    _entry: Arc<Entry>,
}

impl TaskGates {
    pub(super) async fn lock(&self, id: &str) -> TaskGuard {
        let entry = {
            let mut entries = self.entries.lock().unwrap();
            if let Some(entry) = entries.get(id).and_then(Weak::upgrade) {
                entry
            } else {
                let entry = Arc::new(Entry {
                    id: id.to_owned(),
                    gates: self.clone(),
                    lock: Arc::default(),
                });
                entries.insert(id.to_owned(), Arc::downgrade(&entry));
                entry
            }
        };
        let guard = entry.lock.clone().lock_owned().await;
        TaskGuard {
            _guard: guard,
            _entry: entry,
        }
    }

    #[cfg(test)]
    pub(in crate::service) fn is_empty(&self) -> bool {
        self.entries.lock().unwrap().is_empty()
    }
}
