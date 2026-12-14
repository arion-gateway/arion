// Copyright 2026 The arion-gateway Authors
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

use tokio_util::{sync::CancellationToken, task::TaskTracker};

/// Coordinates graceful connection draining and hard deadline shutdown for a listener generation.
#[derive(Debug, Clone, Default)]
pub struct DrainHandle {
    drain: CancellationToken,
    force_close: CancellationToken,
    connections: TaskTracker,
}

impl DrainHandle {
    pub fn start_drain(&self) {
        self.drain.cancel();
    }

    pub fn force_close(&self) {
        self.force_close.cancel();
    }

    pub async fn draining(&self) {
        self.drain.cancelled().await;
    }

    pub async fn wait_idle(&self) {
        self.connections.close();
        self.connections.wait().await;
    }

    pub fn active(&self) -> usize {
        self.connections.len()
    }

    /// Spawns a tracked connection task that is cancelled when `force_close` fires.
    pub fn spawn_connection<F>(&self, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let force_close = self.force_close.clone();
        self.connections.spawn(async move {
            tokio::select! {
                biased;
                () = force_close.cancelled() => {},
                () = fut => {},
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;

    use pingora_timeout::fast_timeout::fast_timeout;

    use super::*;

    #[tokio::test]
    async fn wait_idle_completes_when_tracked_connection_finishes_gracefully() {
        let handle = DrainHandle::default();
        let drained = Arc::new(AtomicBool::new(false));

        let conn_handle = handle.clone();
        let conn_drained = Arc::clone(&drained);
        handle.spawn_connection(async move {
            conn_handle.draining().await;
            conn_drained.store(true, Ordering::SeqCst);
        });

        assert_eq!(handle.active(), 1);
        handle.start_drain();
        fast_timeout(Duration::from_secs(1), handle.wait_idle()).await.unwrap();
        assert!(drained.load(Ordering::SeqCst));
        assert_eq!(handle.active(), 0);
    }

    #[tokio::test]
    async fn force_close_cancels_stalled_connection() {
        let handle = DrainHandle::default();
        let dropped = Arc::new(AtomicBool::new(false));

        let dropped_flag = Arc::clone(&dropped);
        handle.spawn_connection(async move {
            scopeguard::defer! {
                dropped_flag.store(true, Ordering::SeqCst);
            }
            std::future::pending::<()>().await;
        });

        handle.start_drain();
        assert!(fast_timeout(Duration::from_millis(50), handle.wait_idle()).await.is_err());

        handle.force_close();
        fast_timeout(Duration::from_secs(1), handle.wait_idle()).await.unwrap();
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(handle.active(), 0);
    }
}
