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

use crate::{
    admin::start_admin_server,
    core_affinity,
    runtime::{self, RuntimeId},
    xds_configurator::XdsConfigurationHandler,
};
use arion_configuration::config::{
    Bootstrap, bootstrap::Node, log::AccessLogConfig, metrics::MetricsConfig, runtime::Affinity, timezone::TimeZone,
};
use arion_stats::{ProxyState, set_proxy_state};
use futures::future::join_all;

#[cfg(feature = "tracing")]
use {
    arion_configuration::config::network_filters::tracing::{TracingConfig, TracingKey},
    std::collections::HashMap,
};

use tokio::{sync::mpsc::Sender, task::JoinSet};

#[cfg(feature = "access-log")]
use arion_lib::access_log::{AccessLogHeaders, start_access_loggers, update_configuration};

use anyhow::{Context, Result};
use arion_lib::{
    CancellationToken, ConfigurationReceivers, ConfigurationSenders, ListenerConfigurationChange, PartialClusterType,
    SecretManager, build_listener_factories, clusters::cluster::ClusterType, get_secrets_and_clusters,
    new_configuration_channel, runtime_config,
};
#[cfg(feature = "metrics")]
use arion_metrics::{OtelExporterConfig, metrics::init_global_metrics, wait_for_metrics_setup};

use parking_lot::RwLock;
use std::{
    sync::Arc as StdArc,
    thread::{self, JoinHandle},
    time::Duration,
};
use triomphe::Arc;

use tracing::{debug, info, warn};

pub fn run_arion(
    bootstrap: Bootstrap,
    metrics: Option<MetricsConfig>,
    access_log_config: Option<AccessLogConfig>,
    timezone: Option<TimeZone>,
) -> Result<()> {
    debug!("Starting on thread {:?}", std::thread::current().name());
    // launch the runtimes...
    launch_runtimes(bootstrap, metrics, access_log_config, timezone)?;
    Ok(())
}

fn calculate_num_threads_per_runtime(num_cpus: usize, num_runtimes: usize) -> Result<usize> {
    let avail_cpus = core_affinity::get_avail_core_num()?;
    if num_cpus > avail_cpus {
        return Err(anyhow::anyhow!(
            "The number of CPUs ({num_cpus}) exceeds those available for this process ({avail_cpus})"
        ));
    }

    let threads = num_cpus / num_runtimes;
    if threads == 0 {
        return Err(anyhow::anyhow!(
            "The number of runtimes greater than the number of cpus ({num_cpus} < {num_runtimes})"
        ));
    }

    if !num_cpus.is_multiple_of(num_runtimes) {
        return Err(anyhow::anyhow!(
            "The number of CPUs ({num_cpus}) is not a multiple of the number of runtimes ({num_runtimes})",
        ));
    }

    Ok(threads)
}

#[derive(Debug, Clone)]
struct ServiceInfo {
    bootstrap: Bootstrap,
    node: Node,
    configuration_senders: Vec<ConfigurationSenders>,
    secret_manager: Arc<RwLock<SecretManager>>,
    listener_factories: Vec<arion_lib::ListenerFactory>,
    clusters: Vec<arion_lib::PartialClusterType>,
    ads_cluster_names: Vec<String>,
    #[cfg(feature = "access-log")]
    access_log_config: Option<AccessLogConfig>,
    #[cfg(feature = "tracing")]
    tracing: HashMap<TracingKey, TracingConfig>,
    #[cfg(feature = "metrics")]
    otel_exporters: Vec<OtelExporterConfig>,
    timezone: Option<TimeZone>,
}

type SenderGuards = Vec<ConfigurationSenders>;

#[allow(clippy::needless_pass_by_value)]
fn launch_runtimes(
    bootstrap: Bootstrap,
    #[allow(unused_variables)] metrics_config: Option<MetricsConfig>,
    _access_log_config: Option<AccessLogConfig>,
    timezone: Option<TimeZone>,
) -> Result<SenderGuards> {
    let rt_config = runtime_config();
    let num_runtimes = rt_config.num_runtimes();
    let num_cpus = rt_config.num_cpus();
    let drain_time = rt_config.drain_time();
    let proxy_shutdown = CancellationToken::new();
    let services_shutdown = CancellationToken::new();

    // build the XDS configuration channels...
    //

    let (config_senders, config_receivers): (Vec<ConfigurationSenders>, Vec<ConfigurationReceivers>) =
        (0..num_runtimes).map(|_| new_configuration_channel(100)).collect::<Vec<_>>().into_iter().unzip();

    // keep a copy of the senders to avoid them being dropped if no services are configured...
    //

    let sender_guards = config_senders.clone();

    // launch services runtime...
    //

    #[cfg(feature = "metrics")]
    let otel_exporters = OtelExporterConfig::extract_from_bootstrap(&bootstrap);

    #[cfg(feature = "tracing")]
    let tracing = bootstrap
        .static_resources
        .listeners
        .iter()
        .flat_map(arion_configuration::config::Listener::get_tracing_configurations)
        .collect::<HashMap<_, _>>();

    // The xDS runtime always runs - this is necessary for initialization even if we do not
    // use dynamic updates from remote xDS servers. The decision on whether dynamic updates
    // are used is based on:
    // - The bootstrap loader from arion-data-plane-api gets the list of cluster names used
    //   in dynamic_resources/ads_config (for grpc_services)
    // - resolve ads clusters into endpoints, to be used as xDS address
    // TODO: the xDS client could receive updates for endpoints too i.e. dynamic clusters. We
    // should replace this with passing a configuration receiver. For now endpoints from
    // static clusters.

    let ads_cluster_names: Vec<String> = bootstrap.get_ads_configs().iter().map(ToString::to_string).collect();
    let node = bootstrap.node.clone().unwrap_or_else(|| Node { id: "".into(), cluster_id: "".into() });

    let (secret_manager, clusters) =
        get_secrets_and_clusters(&bootstrap).context("Failed to get secrets and clusters")?;
    let listener_factories = build_listener_factories(bootstrap.static_resources.listeners.clone(), &secret_manager)
        .context("failed to build listener factories")?;
    let secret_manager = Arc::new(RwLock::new(secret_manager));

    if listener_factories.is_empty() && ads_cluster_names.is_empty() {
        return Err(anyhow::anyhow!("No listeners and no ads clusters configured"));
    }

    #[allow(clippy::used_underscore_binding)]
    let service_info = ServiceInfo {
        node,
        configuration_senders: config_senders,
        secret_manager,
        listener_factories,
        bootstrap,
        clusters,
        ads_cluster_names,
        #[cfg(feature = "access-log")]
        access_log_config: _access_log_config,
        #[cfg(feature = "tracing")]
        tracing,
        #[cfg(feature = "metrics")]
        otel_exporters: otel_exporters.clone(),
        timezone,
    };

    info!("Launching Service runtime with {} threads", rt_config.num_service_threads.get());

    let services_handle = spawn_services_runtime_from_thread(
        "services",
        rt_config.num_service_threads.get() as usize,
        None,
        service_info,
        proxy_shutdown.clone(),
        services_shutdown.clone(),
    )?;

    #[cfg(feature = "metrics")]
    if !otel_exporters.is_empty() {
        info!("Waiting for metrics setup to complete...");
        wait_for_metrics_setup();
    }

    //////////////////////////////////////////////////////////////////////////////////////////
    // run the proxy runtimes...
    //

    let num_threads_per_runtime = calculate_num_threads_per_runtime(num_cpus, num_runtimes)
        .context("failed to calculate number of threads to use per runtime")?;

    #[cfg(feature = "metrics")]
    init_global_metrics(
        &otel_exporters,
        metrics_config.as_ref().unwrap_or(&MetricsConfig::default()),
        num_threads_per_runtime * num_runtimes,
    );

    info!("Launching {num_runtimes} Proxy runtime(s) with {num_threads_per_runtime} thread(s) each");

    let proxy_handles = (0..num_runtimes)
        .zip(config_receivers)
        .map(|(id, config_receivers)| {
            spawn_proxy_runtime_from_thread(
                "proxy",
                num_threads_per_runtime,
                RuntimeId(id),
                rt_config.affinity_strategy.clone(),
                config_receivers,
                drain_time,
                proxy_shutdown.clone(),
                #[cfg(feature = "metrics")]
                otel_exporters.clone(),
            )
        })
        .collect::<Result<Vec<_>>>()?;

    set_proxy_state(ProxyState::Live);

    // Wait for all proxy runtimes to finish draining before stopping the services runtime
    // (keeps /ready returning 503 and access loggers / metrics active during drain).
    for h in proxy_handles {
        if let Err(err) = h.join() {
            warn!("Closing proxy handler with error {err:?}");
        }
    }

    services_shutdown.cancel();
    if let Err(err) = services_handle.join() {
        warn!("Closing services handler with error {err:?}");
    }

    #[cfg(feature = "instrumentation")]
    {
        arion_lib::instrumentation::dump_instrumentation_counters()
    }

    Ok(sender_guards)
}

type RuntimeHandle = JoinHandle<Result<()>>;

#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
fn spawn_proxy_runtime_from_thread(
    thread_name: &'static str,
    num_threads: usize,
    runtime_id: RuntimeId,
    affinity_info: Option<Affinity>,
    configuration_receivers: ConfigurationReceivers,
    drain_time: Duration,
    shutdown: CancellationToken,
    #[cfg(feature = "metrics")] otel_exporters: Vec<OtelExporterConfig>,
) -> Result<RuntimeHandle> {
    let thread_name = build_thread_name(thread_name, Some(runtime_id));

    let handle: JoinHandle<Result<()>> = thread::Builder::new().name(thread_name.clone()).spawn(move || {
        #[cfg(feature = "metrics")]
        let rt =
            runtime::build_tokio_runtime(&thread_name, num_threads, Some(runtime_id), affinity_info, otel_exporters);
        #[cfg(not(feature = "metrics"))]
        let rt = runtime::build_tokio_runtime(&thread_name, num_threads, Some(runtime_id), affinity_info);

        rt.block_on(async {
            match start_proxy(configuration_receivers, drain_time, shutdown).await {
                Ok(()) => {
                    info!("Proxy Runtime terminated!");
                    Ok(())
                },
                Err(err) => {
                    tracing::error!("Proxy Runtime terminated with error: {err:?}");
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    std::process::exit(1);
                },
            }
        })
    })?;
    Ok(handle)
}

#[allow(clippy::too_many_arguments)]
fn spawn_services_runtime_from_thread(
    thread_name: &'static str,
    num_threads: usize,
    affinity_info: Option<Affinity>,
    service_info: ServiceInfo,
    proxy_shutdown: CancellationToken,
    services_shutdown: CancellationToken,
) -> Result<RuntimeHandle> {
    let thread_name = build_thread_name(thread_name, None);

    let rt_handle = thread::Builder::new().name(thread_name.clone()).spawn(move || {
        #[cfg(feature = "metrics")]
        let rt = runtime::build_tokio_runtime(&thread_name, num_threads, None, affinity_info, vec![]);
        #[cfg(not(feature = "metrics"))]
        let rt = runtime::build_tokio_runtime(&thread_name, num_threads, None, affinity_info);

        rt.block_on(async {
            tokio::spawn(async move {
                wait_for_shutdown_signal().await;
                info!("Shutdown signal received, draining listeners");
                set_proxy_state(ProxyState::Draining);
                proxy_shutdown.cancel();

                wait_for_shutdown_signal().await;
                warn!("Second shutdown signal received, exiting immediately");
                std::process::exit(1);
            });

            tokio::select! {
                result = spawn_services(service_info) => {
                    if let Err(err) = result {
                        tracing::error!("Error in services runtime: {err:?}");
                        std::thread::sleep(std::time::Duration::from_millis(100));
                        std::process::exit(1);
                    }
                    // Keep the signal watcher alive until all proxy runtimes have exited.
                    services_shutdown.cancelled().await;
                }
                () = services_shutdown.cancelled() => {}
            }
            info!("Service Runtime terminated!");
            Ok(())
        })
    })?;

    Ok(rt_handle)
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = sigterm.recv() => {},
                }
            },
            Err(err) => {
                warn!("Failed to install SIGTERM handler: {err}");
                _ = tokio::signal::ctrl_c().await;
            },
        }
    }
    #[cfg(not(unix))]
    {
        _ = tokio::signal::ctrl_c().await;
    }
}

#[inline]
fn build_thread_name(thread_name: &'static str, runtime_id: Option<RuntimeId>) -> String {
    if let Some(id) = runtime_id { format!("{thread_name}_RT{id}") } else { thread_name.to_owned() }
}

async fn spawn_services(info: ServiceInfo) -> Result<()> {
    let ServiceInfo {
        bootstrap,
        node,
        configuration_senders,
        secret_manager,
        listener_factories,
        clusters,
        ads_cluster_names,
        #[cfg(feature = "access-log")]
        access_log_config,
        #[cfg(feature = "tracing")]
        tracing,
        #[cfg(feature = "metrics")]
            otel_exporters: exporters,
        timezone,
    } = info;
    let mut set: JoinSet<Result<()>> = JoinSet::new();

    // spawn XSD configuration service...
    let configuration_senders_clone = configuration_senders.clone();
    let bootstrap_clone = bootstrap.clone();
    let secret_manager_clone = Arc::clone(&secret_manager);
    set.spawn(async move {
        // ADS cluster must be in the registry before connect() can resolve it.
        // Static MCP TDS listeners may already have queued registrations; MCP
        // xDS handler initialization drains those registrations when ADS exists.
        let initial_clusters = register_initial_clusters(clusters)?;

        let xds_connect = XdsConfigurationHandler::connect(&node, ads_cluster_names).await?;
        let mcp_handler = xds_connect
            .as_ref()
            .map(|(_, sub_mgr, _)| arion_lib::mcp_xds_handler::init_mcp_xds_handler(StdArc::clone(sub_mgr)));

        push_initial_listeners(bootstrap_clone, listener_factories, configuration_senders_clone.clone()).await?;

        if let Some((client, _sub_mgr, _worker_task)) = xds_connect {
            let mut xds_handler = XdsConfigurationHandler::new(secret_manager_clone, configuration_senders_clone);
            if let Some(mcp_handler) = mcp_handler {
                xds_handler = xds_handler.with_extension_handlers(vec![mcp_handler]);
            }
            _ = xds_handler.run_loop(initial_clusters, client).await;
        }
        Ok(())
    });

    // spawn access loggers service...
    #[cfg(feature = "access-log")]
    if let Some(conf) = access_log_config {
        let listeners = bootstrap.static_resources.listeners.clone();
        set.spawn(async move {
            let handles = start_access_loggers(
                conf.num_instances.get(),
                conf.queue_length.get(),
                conf.log_rotation.map(|x| x.0),
                conf.log_max_size,
                conf.max_log_files.get(),
                conf.blocking,
                AccessLogHeaders {
                    incoming_request_header: conf.incoming_request_header.clone(),
                    ext_proc_request_header: conf.ext_proc_request_header.clone(),
                    upstream_request_header: conf.upstream_request_header.clone(),
                    incoming_response_header: conf.incoming_response_header.clone(),
                    ext_proc_response_header: conf.ext_proc_response_header.clone(),
                    downstream_response_header: conf.downstream_response_header.clone(),
                    wasm_header: conf.wasm_header.clone(),
                },
            );

            info!("Access loggers started with {} instances", conf.num_instances);

            for (target, access_log_config) in listeners
                .iter()
                .flat_map(arion_configuration::config::Listener::all_access_log_configs)
                .collect::<Vec<_>>()
            {
                _ = update_configuration(target.into(), access_log_config).await;
            }

            handles.join_all().await;
            Ok(())
        });
    }

    // spawn timezone handler
    if let Some(tz) = timezone {
        // Initialize timezone cache so that tracing_manager can use it
        arion_lib::timezone::init_tz_cache(&mut set, &tz)?;
    }

    // spawn admin interface task
    if bootstrap.admin.is_some() {
        set.spawn(async move {
            _ = start_admin_server(bootstrap, configuration_senders, secret_manager).await;
            Ok(())
        });
    }

    // spawn metrics exporter...
    #[cfg(feature = "metrics")]
    if exporters.is_empty() {
        info!("OTEL metrics: stats_sink not configured (skipped)");
    } else {
        arion_metrics::otel_launch_exporter(&exporters).await.map_err(|e| anyhow::anyhow!("{e}"))?;
    }

    // spawn tracing exporters...
    #[cfg(feature = "tracing")]
    if tracing.is_empty() {
        info!("OTEL tracing: no tracers configured (skipped)");
    } else {
        arion_tracing::otel_update_tracers(tracing)?;
    }

    set.join_all().await;
    Ok(())
}

fn register_initial_clusters(clusters: Vec<PartialClusterType>) -> Result<Vec<ClusterType>> {
    clusters
        .into_iter()
        .map(arion_lib::clusters::add_cluster)
        .collect::<arion_lib::Result<Vec<_>>>()
        .map_err(anyhow::Error::from)
}

async fn push_initial_listeners(
    bootstrap: Bootstrap,
    listeners: Vec<arion_lib::ListenerFactory>,
    configuration_senders: Vec<ConfigurationSenders>,
) -> Result<()> {
    let listeners_tx: Vec<_> = configuration_senders
        .into_iter()
        .map(|ConfigurationSenders { listener_configuration_sender, .. }| listener_configuration_sender)
        .collect();

    for (listener, listener_conf) in listeners.iter().zip(bootstrap.static_resources.listeners) {
        let _ = join_all(listeners_tx.iter().map(|listener_tx: &Sender<ListenerConfigurationChange>| {
            listener_tx.send(ListenerConfigurationChange::Added(Box::new((listener.clone(), listener_conf.clone()))))
        }))
        .await
        .into_iter()
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(Into::<anyhow::Error>::into)?;
    }

    Ok(())
}

async fn start_proxy(
    configuration_receivers: ConfigurationReceivers,
    drain_time: Duration,
    shutdown: CancellationToken,
) -> Result<()> {
    arion_lib::start_listener_manager(configuration_receivers, drain_time, shutdown).await?;
    Ok(())
}
