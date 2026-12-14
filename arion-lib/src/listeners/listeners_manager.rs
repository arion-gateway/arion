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

use std::{collections::BTreeMap, time::Duration};

use arion_interner::InternedStr;
use pingora_timeout::fast_timeout::fast_timeout;
use smol_str::SmolStr;
use tokio::{
    sync::{Notify, broadcast, mpsc},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use triomphe::Arc;

use arion_configuration::config::{
    Listener as ListenerConfig, network_filters::http_connection_manager::RouteConfiguration,
    runtime::DEFAULT_DRAIN_TIME_S,
};

use super::{
    drain::DrainHandle,
    listener::{Listener, ListenerFactory},
};
use crate::{ConfigDump, Result, secrets::TransportSecret};

#[derive(Debug, Clone)]
pub enum ListenerConfigurationChange {
    Added(Box<(ListenerFactory, ListenerConfig)>),
    Removed(SmolStr),
    TlsContextChanged((SmolStr, TransportSecret)),
    GetConfiguration(mpsc::Sender<ConfigDump>),
    DrainListeners { graceful: bool },
}

#[derive(Clone)]
pub enum RouteConfigurationChange {
    Added((SmolStr, RouteConfiguration), Option<Arc<Notify>>),
    Removed(SmolStr, Option<Arc<Notify>>),
}

impl std::fmt::Debug for RouteConfigurationChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Added((id, route), _) => f.debug_tuple("Added").field(id).field(route).finish(),
            Self::Removed(id, _) => f.debug_tuple("Removed").field(id).finish(),
        }
    }
}
#[derive(Debug, Clone)]
pub enum TlsContextChange {
    Updated((SmolStr, TransportSecret)),
}

struct ListenerInfo {
    handle: abort_on_drop::ChildTask<()>,
    listener_conf: ListenerConfig,
    drain: DrainHandle,
}
impl ListenerInfo {
    fn new(handle: tokio::task::JoinHandle<()>, listener_conf: ListenerConfig, drain: DrainHandle) -> Self {
        Self { handle: handle.into(), listener_conf, drain }
    }
}

pub struct ListenersManager {
    configuration_channel: mpsc::Receiver<ListenerConfigurationChange>,
    route_configuration_channel: mpsc::Receiver<RouteConfigurationChange>,
    listener_handles: BTreeMap<InternedStr, ListenerInfo>,
    drain_time: Duration,
    shutdown: CancellationToken,
    drain_tasks: JoinSet<()>,
    is_draining: bool,
}

impl ListenersManager {
    pub fn new(
        configuration_channel: mpsc::Receiver<ListenerConfigurationChange>,
        route_configuration_channel: mpsc::Receiver<RouteConfigurationChange>,
    ) -> Self {
        ListenersManager {
            configuration_channel,
            route_configuration_channel,
            listener_handles: BTreeMap::new(),
            drain_time: Duration::from_secs(DEFAULT_DRAIN_TIME_S),
            shutdown: CancellationToken::new(),
            drain_tasks: JoinSet::new(),
            is_draining: false,
        }
    }

    #[must_use]
    pub fn with_drain_time(mut self, drain_time: Duration) -> Self {
        self.drain_time = drain_time;
        self
    }

    #[must_use]
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }

    pub async fn start(mut self) -> Result<()> {
        let (tx_secret_updates, _) = broadcast::channel(16);
        let (tx_route_updates, _) = broadcast::channel(16);

        loop {
            tokio::select! {
                () = self.shutdown.cancelled() => {
                    info!("Listeners manager shutting down, draining active listeners");
                    self.drain_all_listeners(self.drain_time);
                    break;
                },
                Some(_) = self.drain_tasks.join_next() => {},
                Some(listener_configuration_change) = self.configuration_channel.recv() => {
                    match listener_configuration_change {
                        ListenerConfigurationChange::Added(boxed) => {
                            let (factory, listener_conf) = *boxed;
                            let listener = factory.clone()
                                .into_listener(tx_route_updates.subscribe(), tx_secret_updates.subscribe())?;
                            if let Err(e) = self.start_listener(listener, listener_conf) {
                                warn!("Failed to start listener: {e}");
                            }
                        }
                        ListenerConfigurationChange::Removed(listener_name) => {
                            let _ = self.stop_listener(&listener_name).ok();
                        },
                        ListenerConfigurationChange::TlsContextChanged((secret_id, secret)) => {
                            info!("Got tls secret update {secret_id}");
                            let res = tx_secret_updates.send(TlsContextChange::Updated((secret_id, secret)));
                            if let Err(e) = res{
                                warn!("Internal problem when updating a secret: {e}");
                            }
                        },
                        ListenerConfigurationChange::GetConfiguration(config_dump_tx) => {
                            let listeners: Vec<ListenerConfig> = self.listener_handles
                                .values()
                                .map(|info| info.listener_conf.clone())
                                .collect();
                            let dump = ConfigDump { listeners: Some(listeners), ..Default::default() };
                            if let Err(e) = config_dump_tx.send(dump).await {
                                warn!("Could not deliver the configuration dump, the requester is gone: {e}");
                            }
                        },
                        ListenerConfigurationChange::DrainListeners { graceful } => {
                            self.is_draining = true;
                            let drain_time = if graceful { self.drain_time } else { Duration::ZERO };
                            info!("Draining all listeners (graceful={graceful}, timeout={drain_time:?})");
                            self.drain_all_listeners(drain_time);
                        },
                    }
                },
                Some(route_configuration_change) = self.route_configuration_channel.recv() => {
                    // routes could be CachedWatch instead, as they are evaluated lazily
                    let res = tx_route_updates.send(route_configuration_change);
                    if let Err(tokio::sync::broadcast::error::SendError(change)) = res {
                        warn!("No listeners subscribed to route updates, dropping update");
                        match change {
                            RouteConfigurationChange::Added(_, Some(notify)) | RouteConfigurationChange::Removed(_, Some(notify)) => notify.notify_one(),
                            _ => {}
                        }
                    }
                },
                else => {
                    warn!("All listener manager channels are closed...exiting");
                    return Err("All listener manager channels are closed...exiting".into());
                }
            }
        }

        while self.drain_tasks.join_next().await.is_some() {}
        Ok(())
    }

    pub fn start_listener(&mut self, listener: Listener, listener_conf: ListenerConfig) -> Result<()> {
        let listener_name = listener.get_name();
        if self.is_draining {
            debug!("Proxy is draining, ignoring listener {listener_name} start");
            return Ok(());
        }
        if self
            .listener_handles
            .get(&listener_name)
            .is_some_and(|old| !old.handle.is_finished() && old.listener_conf == listener_conf)
        {
            debug!("Listener {listener_name} configuration unchanged, skipping restart");
            return Ok(());
        }
        if let Some((addr, dev)) = listener.get_socket() {
            info!("Starting Listener {} at {addr} (bind device:{})", listener_name, dev.is_some());
        } else {
            info!("Starting Internal listener {}", listener_name);
        }
        let drain = DrainHandle::default();
        let listener_drain = drain.clone();
        let join_handle = tokio::spawn(async move {
            if let Err(error) = listener.start(listener_drain).await {
                warn!("Listener {listener_name} exited: {error}");
            }
        });
        if let Some(old) =
            self.listener_handles.insert(listener_name, ListenerInfo::new(join_handle, listener_conf, drain))
        {
            debug!("Listener {listener_name} replaced, draining previous generation");
            self.drain_listener(listener_name, old, self.drain_time);
        }

        Ok(())
    }

    pub fn stop_listener(&mut self, listener_name: &str) -> Result<()> {
        if let Some((name, info)) = self.listener_handles.remove_entry(listener_name) {
            info!("{name} : Draining and stopping");
            self.drain_listener(name, info, self.drain_time);
        }

        Ok(())
    }

    fn drain_all_listeners(&mut self, drain_time: Duration) {
        let active = std::mem::take(&mut self.listener_handles);
        for (name, info) in active {
            self.drain_listener(name, info, drain_time);
        }
    }

    fn drain_listener(&mut self, name: InternedStr, old: ListenerInfo, drain_time: Duration) {
        self.drain_tasks.spawn(async move {
            old.drain.start_drain();
            let _ = old.handle.await;
            if !drain_time.is_zero() {
                if fast_timeout(drain_time, old.drain.wait_idle()).await.is_ok() {
                    return;
                }
                warn!("{name}: drain deadline hit, force-closing {} connection(s)", old.drain.active());
            }
            old.drain.force_close();
            old.drain.wait_idle().await;
        });
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        net::{IpAddr, Ipv4Addr, SocketAddr},
    };

    use super::*;
    use crate::{ConversionContext, SecretManager};
    use arion_configuration::config::{Listener as ListenerConfig, listener::ListenerType};
    use arion_data_plane_api::{
        decode::from_yaml, envoy_data_plane_api::envoy::config::listener::v3::Listener as EnvoyListener,
    };

    fn test_listener_config(name: &'static str, port: u16) -> ListenerConfig {
        ListenerConfig {
            name: name.into(),
            listener_type: ListenerType::Socket {
                address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
                bind_device: None,
            },
            filter_chains: HashMap::default(),
            with_tls_inspector: false,
            proxy_protocol_config: None,
            listener_local_rate_limit_config: None,
            tcp_backlog_size: 128,
            access_log: vec![],
        }
    }

    fn http_direct_listener(port: u16, body: &str, slow_cluster: Option<&str>) -> (ListenerFactory, ListenerConfig) {
        let slow_route = slow_cluster.map_or_else(String::new, |cluster| {
            format!("                  - match: {{ prefix: \"/slow\" }}\n                    route: {{ cluster: {cluster} }}\n")
        });
        let yaml = format!(
            r#"
name: http_drain_test
address:
  socket_address: {{ address: 127.0.0.1, port_value: {port} }}
filter_chains:
  - name: fc
    filters:
      - name: envoy.filters.network.http_connection_manager
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
          codec_type: HTTP1
          stat_prefix: http
          http_filters:
            - name: envoy.filters.http.router
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router
          route_config:
            name: routes
            virtual_hosts:
              - name: vh
                domains: ["*"]
                routes:
{slow_route}                  - match: {{ prefix: "/" }}
                    direct_response: {{ status: 200, body: {{ inline_string: "{body}" }} }}
"#
        );
        let envoy: EnvoyListener = from_yaml(&yaml).unwrap();
        let conf = ListenerConfig::try_from(envoy).unwrap();
        let factory =
            ListenerFactory::try_from(ConversionContext::new((conf.clone(), &SecretManager::default()))).unwrap();
        (factory, conf)
    }

    async fn spawn_gated_upstream(
        cluster_name: &'static str,
    ) -> (Arc<Notify>, Arc<Notify>, tokio::task::JoinHandle<()>) {
        use crate::{PartialClusterType, clusters::clusters_manager::add_cluster};
        use arion_configuration::config::Cluster as ClusterConfig;
        use arion_data_plane_api::envoy_data_plane_api::envoy::config::cluster::v3::Cluster as EnvoyCluster;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_port = upstream.local_addr().unwrap().port();
        let req_arrived = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let arrived_tx = Arc::clone(&req_arrived);
        let release_rx = Arc::clone(&release_resp);
        let task = tokio::spawn(async move {
            let (mut sock, _) = upstream.accept().await.unwrap();
            let mut req_buf = [0u8; 512];
            let _ = sock.read(&mut req_buf).await.unwrap();
            arrived_tx.notify_one();
            release_rx.notified().await;
            let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndone").await;
        });

        let cluster_yaml = format!(
            r"
name: {cluster_name}
type: STATIC
load_assignment:
  cluster_name: {cluster_name}
  endpoints:
    - lb_endpoints:
        - endpoint:
            address:
              socket_address: {{ address: 127.0.0.1, port_value: {upstream_port} }}
"
        );
        let envoy_cluster: EnvoyCluster = from_yaml(&cluster_yaml).unwrap();
        let cluster_conf = ClusterConfig::try_from(envoy_cluster).unwrap();
        add_cluster(PartialClusterType::try_from((Box::new(cluster_conf), &SecretManager::default())).unwrap())
            .unwrap();
        (req_arrived, release_resp, task)
    }

    #[tokio::test]
    async fn start_listener_replaces_when_config_changes() {
        let chan = 10;
        let name = "testlistener";

        let (_conf_tx, conf_rx) = mpsc::channel(chan);
        let (_route_tx, route_rx) = mpsc::channel(chan);
        let mut man = ListenersManager::new(conf_rx, route_rx);

        let (routeb_tx1, routeb_rx) = broadcast::channel(chan);
        let (_secb_tx1, secb_rx) = broadcast::channel(chan);
        let l1 = Listener::test_listener(name, routeb_rx, secb_rx);
        man.start_listener(l1, test_listener_config(name, 1234)).unwrap();
        routeb_tx1.send(RouteConfigurationChange::Removed("n/a".into(), None)).unwrap();
        tokio::task::yield_now().await;

        let (routeb_tx2, routeb_rx) = broadcast::channel(chan);
        let (_secb_tx2, secb_rx) = broadcast::channel(chan);
        let l2 = Listener::test_listener(name, routeb_rx, secb_rx);
        man.start_listener(l2, test_listener_config(name, 1235)).unwrap();
        routeb_tx2.send(RouteConfigurationChange::Removed("n/a".into(), None)).unwrap();

        // Wait for the replaced generation's drain task to finish stopping its accept loop
        while man.drain_tasks.join_next().await.is_some() {}

        // Old listener exited and dropped its receiver
        routeb_tx1.send(RouteConfigurationChange::Removed("n/a".into(), None)).unwrap_err();
    }

    #[tokio::test]
    async fn start_listener_skips_unchanged_config_unless_exited() {
        let chan = 10;
        let name = "testlistener";

        let (_conf_tx, conf_rx) = mpsc::channel(chan);
        let (_route_tx, route_rx) = mpsc::channel(chan);
        let mut man = ListenersManager::new(conf_rx, route_rx);

        let (routeb_tx1, routeb_rx) = broadcast::channel(chan);
        let (secb_tx1, secb_rx) = broadcast::channel(chan);
        let l1 = Listener::test_listener(name, routeb_rx, secb_rx);
        let conf = test_listener_config(name, 1234);
        man.start_listener(l1, conf.clone()).unwrap();

        let (routeb_tx2, routeb_rx) = broadcast::channel(chan);
        let (_secb_tx2, secb_rx) = broadcast::channel(chan);
        let l2 = Listener::test_listener(name, routeb_rx, secb_rx);
        man.start_listener(l2, conf.clone()).unwrap();
        tokio::task::yield_now().await;

        // First listener stayed alive; second was dropped without spawning
        assert!(routeb_tx1.send(RouteConfigurationChange::Removed("n/a".into(), None)).is_ok());
        assert!(routeb_tx2.send(RouteConfigurationChange::Removed("n/a".into(), None)).is_err());
        assert!(man.drain_tasks.is_empty());

        // If the active listener exits unexpectedly, re-pushing the same config restarts it
        drop(routeb_tx1);
        drop(secb_tx1);
        fast_timeout(Duration::from_secs(1), async {
            while !man.listener_handles.get(name).unwrap().handle.is_finished() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();

        let (routeb_tx3, routeb_rx) = broadcast::channel(chan);
        let (_secb_tx3, secb_rx) = broadcast::channel(chan);
        man.start_listener(Listener::test_listener(name, routeb_rx, secb_rx), conf).unwrap();
        assert!(routeb_tx3.send(RouteConfigurationChange::Removed("n/a".into(), None)).is_ok());
    }

    #[tokio::test]
    async fn shutdown_token_drains_and_exits_cleanly() {
        let (conf_tx, conf_rx) = mpsc::channel(10);
        let (_route_tx, route_rx) = mpsc::channel::<RouteConfigurationChange>(10);
        let shutdown = CancellationToken::new();

        let mut man = ListenersManager::new(conf_rx, route_rx)
            .with_drain_time(Duration::from_secs(1))
            .with_shutdown(shutdown.clone());
        let (routeb_tx, routeb_rx) = broadcast::channel(10);
        let (_secb_tx, secb_rx) = broadcast::channel(10);
        man.start_listener(Listener::test_listener("l1", routeb_rx, secb_rx), test_listener_config("l1", 0)).unwrap();

        let manager = tokio::spawn(man.start());
        shutdown.cancel();

        let res = fast_timeout(Duration::from_secs(2), manager).await.unwrap().unwrap();
        assert!(res.is_ok());
        assert!(routeb_tx.send(RouteConfigurationChange::Removed("n/a".into(), None)).is_err());
        drop(conf_tx);
    }

    #[tokio::test]
    async fn drain_listeners_drains_active_and_ignores_subsequent_adds() {
        let (conf_tx, conf_rx) = mpsc::channel(10);
        let (_route_tx, route_rx) = mpsc::channel::<RouteConfigurationChange>(10);
        let shutdown = CancellationToken::new();

        let mut man = ListenersManager::new(conf_rx, route_rx)
            .with_drain_time(Duration::from_secs(1))
            .with_shutdown(shutdown.clone());
        let (routeb_tx, routeb_rx) = broadcast::channel(10);
        let (_secb_tx, secb_rx) = broadcast::channel(10);
        man.start_listener(Listener::test_listener("l1", routeb_rx, secb_rx), test_listener_config("l1", 0)).unwrap();

        let manager = tokio::spawn(man.start());
        conf_tx.send(ListenerConfigurationChange::DrainListeners { graceful: true }).await.unwrap();

        // Subsequent Added updates must be ignored once drained (sticky drain state).
        conf_tx
            .send(ListenerConfigurationChange::Added(Box::new(http_direct_listener(0, "late", None))))
            .await
            .unwrap();

        let (dump_tx, mut dump_rx) = mpsc::channel(1);
        conf_tx.send(ListenerConfigurationChange::GetConfiguration(dump_tx)).await.unwrap();
        let dump = fast_timeout(Duration::from_secs(1), dump_rx.recv()).await.unwrap().unwrap();
        assert_eq!(dump.listeners.unwrap(), Vec::new());

        fast_timeout(Duration::from_secs(1), async {
            while routeb_tx.send(RouteConfigurationChange::Removed("n/a".into(), None)).is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        shutdown.cancel();
        assert!(fast_timeout(Duration::from_secs(1), manager).await.unwrap().unwrap().is_ok());
    }

    /// A `GetConfiguration` reply that cannot be delivered - because the requesting admin
    /// endpoint has already returned, or timed out - must not stop the manager. This used to
    /// propagate the `SendError` with `?`, which took down the whole proxy runtime: the admin
    /// endpoints fan a *clone* of the reply sender out to every runtime but only read one reply,
    /// so with more than one runtime every request left an undeliverable reply behind.
    #[tokio::test]
    async fn get_configuration_survives_a_closed_reply_channel() {
        let (conf_tx, conf_rx) = mpsc::channel(10);
        let (_route_tx, route_rx) = mpsc::channel::<RouteConfigurationChange>(10);
        let manager = tokio::spawn(ListenersManager::new(conf_rx, route_rx).start());

        // a reply channel whose receiver is gone before the manager gets to answer
        let (dump_tx, dump_rx) = mpsc::channel::<ConfigDump>(1);
        drop(dump_rx);
        conf_tx.send(ListenerConfigurationChange::GetConfiguration(dump_tx)).await.unwrap();

        // the manager must still be serving: prove it by asking again on a live channel
        let (dump_tx, mut dump_rx) = mpsc::channel::<ConfigDump>(1);
        conf_tx.send(ListenerConfigurationChange::GetConfiguration(dump_tx)).await.unwrap();
        // a manager that exited would have dropped this sender, closing the channel
        let dump = dump_rx.recv().await;

        assert!(dump.is_some(), "listeners manager stopped answering after an undeliverable reply");
        assert!(!manager.is_finished(), "listeners manager exited over a closed reply channel");
        manager.abort();
    }

    #[tokio::test]
    async fn http1_graceful_drain_completes_inflight_and_closes_idle_keepalive() {
        use crate::clusters::clusters_manager::remove_cluster;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cluster_name = "drain_test_slow_upstream";
        let (req_arrived, release_resp, upstream_task) = spawn_gated_upstream(cluster_name).await;
        scopeguard::defer! {
            let _ = remove_cluster(cluster_name);
        }

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let (v1_factory, v1_conf) = http_direct_listener(addr.port(), "v1", Some(cluster_name));

        let (conf_tx, conf_rx) = mpsc::channel(10);
        let (_route_tx, route_rx) = mpsc::channel::<RouteConfigurationChange>(10);
        let shutdown = CancellationToken::new();
        // Long drain time (10s): only graceful_shutdown() can close the idle connection within 1s.
        let manager = tokio::spawn(
            ListenersManager::new(conf_rx, route_rx)
                .with_drain_time(Duration::from_secs(10))
                .with_shutdown(shutdown.clone())
                .start(),
        );

        conf_tx.send(ListenerConfigurationChange::Added(Box::new((v1_factory, v1_conf)))).await.unwrap();

        // 1. Establish an idle keep-alive connection on v1.
        let mut idle = fast_timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(s) = tokio::net::TcpStream::connect(addr).await {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        idle.write_all(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n").await.unwrap();
        let mut buf = [0u8; 512];
        let n = fast_timeout(Duration::from_secs(2), idle.read(&mut buf)).await.unwrap().unwrap();
        assert!(std::str::from_utf8(&buf[..n]).unwrap().contains("v1"));

        // 2. Start an in-flight request on v1 and wait until the upstream has received it.
        let mut inflight = tokio::net::TcpStream::connect(addr).await.unwrap();
        inflight.write_all(b"GET /slow HTTP/1.1\r\nHost: test\r\n\r\n").await.unwrap();
        fast_timeout(Duration::from_secs(2), req_arrived.notified()).await.unwrap();

        // 3. Replace v1 with v2: idle keep-alive must close immediately (long before the 10s deadline).
        conf_tx
            .send(ListenerConfigurationChange::Added(Box::new(http_direct_listener(addr.port(), "v2", None))))
            .await
            .unwrap();
        let eof = fast_timeout(Duration::from_secs(1), idle.read(&mut buf)).await.unwrap().unwrap();
        assert_eq!(eof, 0, "idle keep-alive connection must close gracefully before drain deadline");

        // 4. New connections hit v2 while v1's in-flight request is still open.
        let mut client_v2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        client_v2.write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n").await.unwrap();
        let n = fast_timeout(Duration::from_secs(2), client_v2.read(&mut buf)).await.unwrap().unwrap();
        assert!(std::str::from_utf8(&buf[..n]).unwrap().contains("v2"));

        // 5. Release the in-flight request: it must complete with 200 OK, Connection: close, then EOF.
        release_resp.notify_one();
        let mut response = Vec::new();
        fast_timeout(Duration::from_secs(2), inflight.read_to_end(&mut response)).await.unwrap().unwrap();
        let resp_str = std::str::from_utf8(&response).unwrap();
        assert!(resp_str.contains("200 OK") && resp_str.contains("done"), "unexpected response: {resp_str}");
        assert!(
            resp_str.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close during drain, got: {resp_str}"
        );

        upstream_task.await.unwrap();
        shutdown.cancel();
        assert!(fast_timeout(Duration::from_secs(2), manager).await.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn http1_stalled_connection_force_closes_at_drain_deadline() {
        use crate::clusters::clusters_manager::remove_cluster;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cluster_name = "drain_test_stalled_upstream";
        let (req_arrived, _release_resp, upstream_task) = spawn_gated_upstream(cluster_name).await;
        scopeguard::defer! {
            upstream_task.abort();
            let _ = remove_cluster(cluster_name);
        }

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let (conf_tx, conf_rx) = mpsc::channel(10);
        let (_route_tx, route_rx) = mpsc::channel::<RouteConfigurationChange>(10);
        let shutdown = CancellationToken::new();
        let manager = tokio::spawn(
            ListenersManager::new(conf_rx, route_rx)
                .with_drain_time(Duration::from_millis(200))
                .with_shutdown(shutdown.clone())
                .start(),
        );

        conf_tx
            .send(ListenerConfigurationChange::Added(Box::new(http_direct_listener(
                addr.port(),
                "ok",
                Some(cluster_name),
            ))))
            .await
            .unwrap();

        let mut stalled = fast_timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(s) = tokio::net::TcpStream::connect(addr).await {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        stalled.write_all(b"GET /slow HTTP/1.1\r\nHost: test\r\n\r\n").await.unwrap();
        fast_timeout(Duration::from_secs(2), req_arrived.notified()).await.unwrap();

        conf_tx.send(ListenerConfigurationChange::DrainListeners { graceful: true }).await.unwrap();

        // Must stay open before the 200ms drain deadline elapses.
        let mut buf = [0u8; 64];
        assert!(
            fast_timeout(Duration::from_millis(60), stalled.read(&mut buf)).await.is_err(),
            "stalled connection closed before drain deadline"
        );

        // Must be force-closed once the deadline fires.
        let closed = fast_timeout(Duration::from_secs(1), stalled.read(&mut buf)).await.unwrap();
        assert!(matches!(closed, Ok(0) | Err(_)), "expected stalled connection to be force-closed");

        shutdown.cancel();
        assert!(fast_timeout(Duration::from_secs(2), manager).await.unwrap().unwrap().is_ok());
    }
}
