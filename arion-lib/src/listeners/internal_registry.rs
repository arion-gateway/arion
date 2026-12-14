// Copyright 2025 The kmesh Authors
// Copyright 2026 The arion-gateway Authors
//
// Modified by arion-gateway Authors.
//
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
//

use crate::clusters::cached_watch::{CachedWatch, CachedWatcher};
use crate::listeners::metadata::DownstreamConnectionMetadata;
use crate::runtime_context::get_runtime_id;
use crate::transport::AsyncInstrumentedStream;
use arion_interner::InternedStr;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::sync::mpsc;
use tracing::debug;
use triomphe::Arc;

pub struct InternalConnection {
    pub stream: AsyncInstrumentedStream,
    pub downstream_metadata: Arc<DownstreamConnectionMetadata>,
    pub start_instant: Instant,
}

type ListenersMap = BTreeMap<usize, BTreeMap<InternedStr, (u64, mpsc::Sender<InternalConnection>)>>;

static INTERNAL_LISTENERS_MAP: CachedWatch<ListenersMap> = CachedWatch::new(ListenersMap::new());
static NEXT_REGISTRATION_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static LISTENERS_MAP_CACHE: RefCell<CachedWatcher<'static, ListenersMap>> =
        RefCell::new(INTERNAL_LISTENERS_MAP.watcher());
}

pub fn register(name: InternedStr, sender: mpsc::Sender<InternalConnection>) -> u64 {
    let runtime_id = get_runtime_id();
    let registration_id = NEXT_REGISTRATION_ID.fetch_add(1, Ordering::Relaxed);
    INTERNAL_LISTENERS_MAP.update(|listeners| {
        let runtime_listeners = listeners.entry(runtime_id).or_default();
        if runtime_listeners.insert(name, (registration_id, sender)).is_some() {
            debug!("Internal listener '{name}' was already registered for runtime {runtime_id}, replacing it");
        }
        debug!("Registered internal listener '{name}' for runtime {runtime_id}");
    });
    registration_id
}

pub fn unregister(name: &str, registration_id: u64) {
    let runtime_id = get_runtime_id();
    INTERNAL_LISTENERS_MAP.update(|listeners| {
        if let Some(runtime_listeners) = listeners.get_mut(&runtime_id)
            && runtime_listeners.get(name).is_some_and(|(id, _)| *id == registration_id)
        {
            runtime_listeners.remove(name);
            debug!("Unregistered internal listener '{name}' for runtime {runtime_id}");
            return;
        }
        debug!(
            "Skipped unregistering internal listener '{name}' for runtime {runtime_id} (already replaced or absent)"
        );
    });
}

pub fn get_connection_sender_for_listener(name: &str) -> Option<mpsc::Sender<InternalConnection>> {
    let runtime_id = get_runtime_id();
    LISTENERS_MAP_CACHE.with_borrow_mut(|watcher| {
        watcher
            .cached_or_latest()
            .get(&runtime_id)
            .and_then(|runtime_listeners| runtime_listeners.get(name).map(|(_, tx)| tx.clone()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unregister_old_generation_does_not_remove_replacement() {
        let name: InternedStr = "internal_drain_replace_test".into();
        let (tx1, _rx1) = mpsc::channel(1);
        let (tx2, _rx2) = mpsc::channel(1);

        let id1 = register(name, tx1);
        let id2 = register(name, tx2.clone());

        unregister(name.as_str(), id1);
        let current = get_connection_sender_for_listener(name.as_str()).expect("replacement must remain registered");
        assert!(current.same_channel(&tx2));

        unregister(name.as_str(), id2);
        assert!(get_connection_sender_for_listener(name.as_str()).is_none());
    }
}
