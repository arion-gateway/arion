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

use super::{
    drain::DrainHandle,
    http_connection_manager::{AlpnCodecs, HttpConnectionManager, HttpConnectionManagerBuilder},
    tcp_proxy::{TcpProxy, TcpProxyBuilder},
};
use crate::{
    AsyncInstrumentedStream, ConversionContext, Error, Result,
    event_error::DownstreamError,
    listeners::{
        metadata::{ConnMeta, DownstreamConnectionMetadata, DownstreamMetadata},
        rate_limiter::{
            connection_limit::{ConnectionGuard, NetworkConnectionLimit},
            global_rate_limiter::NetworkGlobalRateLimit,
        },
    },
    secrets::{TlsConfigurator, WantsToBuildServer},
    utils::instrumented_stream::HasMetrics,
};
use arion_configuration::config::{
    listener::{FilterChain as FilterChainConfig, MainFilter},
    network_filters::{
        ConnectionLimit as ConnectionLimitConfig, NetworkGlobalRateLimit as NetworkGlobalRateLimitConfig,
        http_connection_manager::CodecType,
        network_rbac::{NetworkContext, NetworkRbac},
    },
};
use arion_interner::InternedStr;
use hyper::{Request, body::Incoming, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as HyperServerBuilder;

#[cfg(feature = "metrics")]
use {crate::get_shard_id, opentelemetry::KeyValue};

#[cfg(feature = "metrics")]
use arion_metrics::metrics::{filters, http, tcp, tls};

use crate::{with_histogram, with_metric};

use rustls::{ServerConfig, server::Acceptor};
use scopeguard::defer;
use smallvec::SmallVec;
use smol_str::SmolStr;
use std::sync::Arc as StdArc;
use tracing::{debug, warn};
use triomphe::Arc;

#[derive(Debug, Clone)]
pub struct FilterchainType {
    pub config: Filterchain,
    pub handler: ConnectionHandler,
}

#[derive(Debug, Clone)]
pub enum ConnectionHandler {
    Http(Arc<HttpConnectionManager>),
    Tcp(TcpProxy),
}

#[derive(Debug, Clone)]
pub struct Filterchain {
    pub name: SmolStr,
    pub rbac_filters: Vec<NetworkRbac>,
    pub tls_configurator: Option<TlsConfigurator<ServerConfig, WantsToBuildServer>>,
    pub network_global_rate_limit: Option<NetworkGlobalRateLimit>,
    pub network_connection_limit: Option<NetworkConnectionLimit>,
}

#[derive(Debug, Clone)]
pub enum MainFilterBuilder {
    Http(Box<HttpConnectionManagerBuilder>),
    Tcp(TcpProxyBuilder),
}

impl TryFrom<ConversionContext<'_, MainFilter>> for MainFilterBuilder {
    type Error = crate::Error;
    fn try_from(ctx: ConversionContext<MainFilter>) -> Result<Self> {
        let ConversionContext { envoy_object: main_filter, secret_manager } = ctx;
        match main_filter {
            MainFilter::Http(http) => Ok(Self::Http(Box::new(HttpConnectionManagerBuilder::try_from(
                ConversionContext::new((http, secret_manager)),
            )?))),
            MainFilter::Tcp(tcp) => Ok(Self::Tcp(tcp.into())),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FilterchainBuilder {
    name: SmolStr,
    filterchain_id: u64,
    listener_name: Option<InternedStr>,
    main_filter: MainFilterBuilder,
    rbac_filters: Vec<NetworkRbac>,
    network_global_rate_limit: Option<NetworkGlobalRateLimitConfig>,
    network_connection_limit: Option<ConnectionLimitConfig>,
    tls_configurator: Option<TlsConfigurator<ServerConfig, WantsToBuildServer>>,
}

impl FilterchainBuilder {
    pub fn with_listener_name(self, name: InternedStr) -> Self {
        FilterchainBuilder { listener_name: Some(name), ..self }
    }

    pub fn build(self) -> Result<FilterchainType> {
        let listener_name = self.listener_name.ok_or("listener name is not set")?;
        let filterchain_name = self.name;
        let network_global_rate_limit =
            self.network_global_rate_limit.map(NetworkGlobalRateLimit::try_from).transpose()?;
        let network_connection_limit = self
            .network_connection_limit
            .map(|cl| NetworkConnectionLimit::from((listener_name, self.filterchain_id, cl)));
        let downstream_tls = self.tls_configurator.is_some();
        let config = Filterchain {
            name: filterchain_name,
            tls_configurator: self.tls_configurator,
            rbac_filters: self.rbac_filters,
            network_global_rate_limit,
            network_connection_limit,
        };
        let handler = match self.main_filter {
            MainFilterBuilder::Http(http_connection_manager) => ConnectionHandler::Http(Arc::new(
                http_connection_manager
                    .with_listener_name(listener_name)
                    .with_filterchain_id(self.filterchain_id)
                    .with_downstream_tls(downstream_tls)
                    .build()?,
            )),
            MainFilterBuilder::Tcp(tcp_proxy) => ConnectionHandler::Tcp(
                tcp_proxy.with_listener_name(listener_name).with_filterchain_id(self.filterchain_id).build(),
            ),
        };
        Ok(FilterchainType { config, handler })
    }
}

impl TryFrom<ConversionContext<'_, FilterChainConfig>> for FilterchainBuilder {
    type Error = Error;
    fn try_from(ctx: ConversionContext<FilterChainConfig>) -> std::result::Result<Self, Self::Error> {
        let ConversionContext { envoy_object: filter_chain, secret_manager } = ctx;
        let main_filter = ConversionContext::new((filter_chain.terminal_filter, secret_manager)).try_into()?;
        let tls_config = filter_chain.tls_config;
        let rbac_filters = filter_chain.rbac;
        let network_global_rate_limit = filter_chain.network_global_rate_limit;
        let network_connection_limit = filter_chain.network_connection_limit;
        let tls_configurator =
            tls_config.map(|tls_config| TlsConfigurator::try_from((tls_config, secret_manager))).transpose()?;
        Ok(FilterchainBuilder {
            name: filter_chain.name,
            filterchain_id: filter_chain.id,
            listener_name: None,
            main_filter,
            rbac_filters,
            network_global_rate_limit,
            network_connection_limit,
            tls_configurator,
        })
    }
}

impl FilterchainType {
    pub fn filter_chain(&self) -> &Filterchain {
        &self.config
    }

    pub fn apply_rbac(
        &self,
        stream: AsyncInstrumentedStream,
        connection_metadata: &DownstreamConnectionMetadata,
        server_name: Option<&str>,
    ) -> Option<AsyncInstrumentedStream> {
        let rbac_filters = &self.filter_chain().rbac_filters;
        if rbac_filters.is_empty() {
            return Some(stream);
        }
        let network_context =
            NetworkContext::new(connection_metadata.local_address(), connection_metadata.peer_address(), server_name);
        for rbac in rbac_filters {
            let (permitted, _) = rbac.is_permitted(&network_context);
            if !permitted {
                return None;
            }
        }
        Some(stream)
    }

    pub async fn apply_connection_limit(&self) -> Result<Option<ConnectionGuard>> {
        let Some(limiter) = &self.config.network_connection_limit else {
            return Ok(None);
        };
        limiter.check().await.map(Some)
    }

    pub async fn apply_network_rate_limit(
        &self,
        sni: Option<&SmolStr>,
        #[allow(unused_variables)] listener_name: InternedStr,
    ) -> Result<()> {
        let Some(rate_limit) = &self.config.network_global_rate_limit else {
            return Ok(());
        };
        match rate_limit.check(sni).await {
            Ok(()) => {
                #[cfg(feature = "metrics")]
                with_metric!(
                    filters::CONNECTION_RATE_LIMIT,
                    add,
                    1,
                    get_shard_id!(),
                    &[
                        KeyValue::new("listener", listener_name.as_str()),
                        KeyValue::new("filter", rate_limit.stat_prefix.as_str()),
                        KeyValue::new("result", filters::EVENT_OK)
                    ]
                );
                Ok(())
            },
            Err(e) => {
                #[cfg(feature = "metrics")]
                with_metric!(
                    filters::CONNECTION_RATE_LIMIT,
                    add,
                    1,
                    get_shard_id!(),
                    &[
                        KeyValue::new("listener", listener_name.as_str()),
                        KeyValue::new("filter", rate_limit.stat_prefix.as_str()),
                        KeyValue::new("result", filters::EVENT_RATE_LIMITED)
                    ]
                );
                Err(e)
            },
        }
    }

    #[allow(clippy::used_underscore_binding)]
    #[allow(clippy::too_many_lines)]
    pub async fn start_filterchain(
        &self,
        stream: AsyncInstrumentedStream,
        metadata: Arc<DownstreamMetadata>,
        #[allow(unused_variables)] start_instant: std::time::Instant,
        drain: DrainHandle,
    ) -> Result<()> {
        #[cfg(feature = "metrics")]
        let shard_id = get_shard_id!();
        let Self { config, handler } = self;
        match handler {
            ConnectionHandler::Http(http_connection_manager) => {
                let listener_name = metadata.listener_name;
                with_metric!(
                    http::DOWNSTREAM_CX_TOTAL,
                    add,
                    1,
                    shard_id,
                    &[KeyValue::new("listener", listener_name.as_str())]
                );
                with_metric!(
                    http::DOWNSTREAM_CX_ACTIVE,
                    add,
                    1,
                    shard_id,
                    &[KeyValue::new("listener", listener_name.as_str())]
                );
                defer! {
                    with_metric!(http::DOWNSTREAM_CX_DESTROY, add, 1, shard_id, &[KeyValue::new("listener", listener_name.as_str())]);
                    with_metric!(http::DOWNSTREAM_CX_ACTIVE, sub, 1, shard_id, &[KeyValue::new("listener", listener_name.as_str())]);
                    with_histogram!(http::DOWNSTREAM_CX_LENGTH_MS, record,
                        u64::try_from(start_instant.elapsed().as_millis()).unwrap_or(u64::MAX),
                        shard_id, &[KeyValue::new("listener", listener_name.as_str())]);
                }

                // codec type as given in the listener, not alpn
                let codec_type = http_connection_manager.codec_type;
                let tls_config = config.tls_configurator.as_ref().map(TlsConfigurator::server_config);

                let (stream, selected_codec) = if let Some(tls_config) = tls_config {
                    let (stream, negotiated) =
                        start_tls(http_connection_manager.listener_name, stream, tls_config, Some(codec_type)).await?;
                    with_metric!(
                        tls::HANDSHAKES,
                        add,
                        1,
                        shard_id,
                        &[KeyValue::new("listener", listener_name.as_str())]
                    );

                    // if we negotiated a protocol over ALPN, use that instead of the configured CodecType.
                    // since we use codec_type to determine our alpn response, we will never negotiate a protocol not covered by codec_type
                    // if we change our config to support setting the alpn protocols from the TlsContext, we should
                    // update this code to make sure it doesn't do anything _too_ weird.
                    let selected_codec = match negotiated {
                        Some(AlpnCodecs::Http2) => CodecType::Http2,
                        Some(AlpnCodecs::Http1) => CodecType::Http1,
                        None => codec_type,
                    };
                    (stream, selected_codec)
                } else {
                    // without TLS no negotiation possible at this point
                    // perhaps we want to preserve auto here and do an upgrade handshake, but that's pretty messy in the code
                    // and only useful in the cases where the listener is not using TLS.
                    // any deployment that does not want to do TLS to downstream, is probably already in the private network
                    // and would prefer prior-knowledge http2
                    (stream, codec_type)
                };

                debug!("{listener_name} tried to negotiate {codec_type:?}, got {selected_codec:?}");
                let mut hyper_server = HyperServerBuilder::new(TokioExecutor::new());
                {
                    let mut http1 = hyper_server.http1();
                    http1.writev(false)
                };
                hyper_server.http2().adaptive_window(true);
                let stream_metrics = stream.shared_metrics();
                let stream = TokioIo::new(stream);
                hyper_server = match selected_codec {
                    CodecType::Http1 => hyper_server.http1_only(),
                    CodecType::Http2 => hyper_server.http2_only(),
                    CodecType::Auto => hyper_server,
                };
                let conn = ConnMeta::new(metadata, stream_metrics, drain.clone());
                let trans_svc = HttpConnectionManager::transaction_context_svc(http_connection_manager, conn);
                // `service_fn` keeps the per-request future monomorphized (stack-allocated,
                // polled in place): no `Box::pin` allocation on the hot path.
                // NOTE: the closure returns `handle_request`'s concrete future directly
                // instead of wrapping it in an `async move` block: an inferred async
                // block inside the closure creates an inference cycle with the generic
                // bounds below, pinning lifetimes and breaking `Send` of the connection
                // future. Returning the concrete future keeps all lifetimes determined.
                let svc = service_fn(move |req: Request<Incoming>| {
                    let svc = StdArc::clone(&trans_svc);
                    svc.handle_request(req)
                });
                let conn = hyper_server.serve_connection_with_upgrades(stream, svc);
                tokio::pin!(conn);
                let res = tokio::select! {
                    biased;
                    () = drain.draining() => {
                        conn.as_mut().graceful_shutdown();
                        conn.as_mut().await
                    }
                    res = conn.as_mut() => res,
                };
                res.inspect_err(|err| debug!("{listener_name} : HTTP connection error: {err}"))
                    .map_err(|e| Error::from(DownstreamError::from(e)))
            },
            ConnectionHandler::Tcp(tcp_proxy) => {
                with_metric!(
                    tcp::DOWNSTREAM_CX_TOTAL,
                    add,
                    1,
                    shard_id,
                    &[KeyValue::new("listener", metadata.listener_name.as_str())]
                );
                with_metric!(
                    tcp::DOWNSTREAM_CX_ACTIVE,
                    add,
                    1,
                    shard_id,
                    &[KeyValue::new("listener", metadata.listener_name.as_str())]
                );
                #[allow(unused_variables)]
                let listener_name = metadata.listener_name;
                defer! {
                    with_metric!(tcp::DOWNSTREAM_CX_DESTROY, add, 1, shard_id, &[KeyValue::new("listener", listener_name.as_str())]);
                    with_metric!(tcp::DOWNSTREAM_CX_ACTIVE, sub, 1, shard_id, &[KeyValue::new("listener", listener_name.as_str())]);
                    with_histogram!(tcp::DOWNSTREAM_CX_LENGTH_MS, record,
                        u64::try_from(start_instant.elapsed().as_millis()).unwrap_or(u64::MAX),
                        shard_id, &[KeyValue::new("listener", listener_name.as_str())]);
                }

                let listener_name = tcp_proxy.listener_name;
                let tls_config = config.tls_configurator.as_ref().map(TlsConfigurator::server_config);

                let (stream, _alpns) = if let Some(tls_config) = tls_config {
                    start_tls(listener_name, stream, tls_config, None).await?
                } else {
                    (stream, None)
                };

                debug!("Starting tcp proxy");
                let res = tcp_proxy.serve_connection(stream, metadata).await;
                debug!("TcpProxy closed {res:?}");
                res
            },
        }
    }
}

fn negotiate_codec_type<'a>(codec_type: CodecType, client_alpns: impl Iterator<Item = &'a [u8]>) -> Option<AlpnCodecs> {
    let client_alpns: SmallVec<[&[u8]; 4]> = client_alpns.collect();
    AlpnCodecs::from_codec(codec_type)
        .iter()
        .copied()
        .find(|desired_proto| client_alpns.contains(&desired_proto.as_ref()))
}

async fn start_tls(
    listener_name: InternedStr,
    stream: AsyncInstrumentedStream,
    config: StdArc<ServerConfig>,
    codec_type: Option<CodecType>,
) -> Result<(AsyncInstrumentedStream, Option<AlpnCodecs>)> {
    let acceptor = tokio_rustls::LazyConfigAcceptor::new(Acceptor::default(), Box::new(stream));
    tokio::pin!(acceptor);
    match acceptor.as_mut().await {
        Ok(accepted) => {
            let client_hello = accepted.client_hello();
            let server_name = client_hello.server_name().unwrap_or("No Address");
            debug!(
                "{listener_name} server_name {server_name} {codec_type:?} {:?}",
                client_hello
                    .alpn()
                    .map(|iter| iter.map(|i| String::from_utf8_lossy(i).into_owned()).collect::<Vec<String>>())
            );

            //note(hayley): here we use the CodecType (Http1, H2, Auto) to determine what alpn
            // we should offer. however, envoy also has a field commonTlsContext:  alpn_protocols: [h2,http/1.1]
            // in the TLS config. That one should probably take precedence.
            let (config, negotiated_codec_type) = match (codec_type, client_hello.alpn()) {
                (Some(desired), Some(offered)) => {
                    let mut config = ServerConfig::clone(&config);
                    if let Some(negotiated_codec_type) = negotiate_codec_type(desired, offered) {
                        debug!("{listener_name} Negotiated codec type {negotiated_codec_type:?}");
                        // note(hayley): do we need to dynamically set this? inspecting the offer vs. desired is useful to log and configure the hyper server
                        //  but maybe we should set this at the listener level and let rustls handle it the handshake.
                        //  since the spec says that rustls has to send a specific error if the client offers only unsupported alpn
                        config.alpn_protocols = vec![negotiated_codec_type.as_ref().to_owned()];
                        (StdArc::new(config), Some(negotiated_codec_type))
                    } else {
                        // this error message could be better but is a bit of a refactor to get the names
                        warn!("Couldn't agree on a common codec");
                        // set our alpn reply to all the protocols we tried so Rustls can gracefully reject the hello.
                        config.alpn_protocols = AlpnCodecs::from_codec(desired)
                            .iter()
                            .map(|alpn| alpn.as_ref().to_owned())
                            .collect::<Vec<_>>();
                        (StdArc::new(config), None)
                    }
                },
                (Some(desired), None) => {
                    warn!("Wanted to negotiate codec {desired:?} but client didn't offer any alpns");
                    // note(hayley):
                    //  the envoy docs state that ALPN is preferred when it is available, but if it is not
                    // protocol inference is used if the codec is set to auto
                    // since we pass in the Codec from the listener here, not the alpn config, we should accept this.
                    (config, None)
                },
                //nothing requested (i.e. tcp proxy), nothing offered
                //nothing requested, client offered alpn.
                (None, None | Some(_)) => (config, None),
            };
            let stream = accepted.into_stream(config).await.map_err(|e| format!("Can't accept {e:?}"))?;
            Ok((AsyncInstrumentedStream::server_tls(stream), negotiated_codec_type))
        },
        Err(err) => Err(format!("{listener_name} Can't start tls {err:?}").into()),
    }
}

#[cfg(test)]
mod tests {
    use arion_configuration::config::listener::{FilterChainMatch, MatchResult};
    use arion_data_plane_api::{
        decode::from_yaml, envoy_data_plane_api::envoy::config::listener::v3::FilterChainMatch as EnvoyFilterChainMatch,
    };
    use std::net::Ipv4Addr;

    #[test]
    fn filter_chain_match_empty_sni() {
        let m: EnvoyFilterChainMatch = from_yaml(
            r"
        server_names: []
        ",
        )
        .unwrap();
        let m: FilterChainMatch = m.try_into().unwrap();
        let dstport = 443;
        let sourceip = Ipv4Addr::LOCALHOST.into();
        let srcport = 33000;
        assert_eq!(m.matches_destination_ip(sourceip), MatchResult::NoRule);
        assert_eq!(m.matches_source_ip(sourceip), MatchResult::NoRule);
        assert_eq!(m.matches_destination_port(dstport), MatchResult::NoRule);
        assert_eq!(m.matches_source_port(srcport), MatchResult::NoRule);
        assert_eq!(m.matches_server_name("host.test"), MatchResult::NoRule);
    }

    #[test]
    fn filter_chain_match_ip_prefix() {
        let m: EnvoyFilterChainMatch =
            from_yaml("prefix_ranges: [{address_prefix: 192.168.0.0, prefix_len: 24}]").unwrap();
        let m: FilterChainMatch = m.try_into().unwrap();
        assert_eq!(m.matches_destination_ip(Ipv4Addr::new(192, 168, 0, 1).into()), MatchResult::Matched(8));
        assert_eq!(m.matches_destination_ip(Ipv4Addr::new(192, 168, 0, 255).into()), MatchResult::Matched(8));
        assert_eq!(m.matches_destination_ip(Ipv4Addr::new(192, 168, 1, 1).into()), MatchResult::FailedMatch);
        assert_eq!(m.matches_destination_ip(Ipv4Addr::new(172, 168, 0, 1).into()), MatchResult::FailedMatch);
        assert_eq!(m.matches_source_ip(Ipv4Addr::new(192, 168, 0, 1).into()), MatchResult::NoRule);
    }

    #[test]
    fn filter_chain_wildcards() {
        let m: EnvoyFilterChainMatch = from_yaml(
            "
        server_names: [host.test, \"*.wildcard\"]
        destination_port: 443
        source_ports: [3300]
        prefix_ranges: [{address_prefix: 127.0.0.1, prefix_len: 32}]
        ",
        )
        .unwrap();
        let m: FilterChainMatch = m.try_into().unwrap();

        assert_eq!(m.matches_server_name("host.test"), MatchResult::Matched(0));
        assert_eq!(m.matches_server_name(""), MatchResult::FailedMatch);

        assert_eq!(m.matches_server_name("wildcard"), MatchResult::FailedMatch);
        assert_eq!(m.matches_server_name("shost.test"), MatchResult::FailedMatch);
        assert_eq!(m.matches_server_name("s.host.test"), MatchResult::FailedMatch);
        assert_eq!(m.matches_server_name("notawildcard"), MatchResult::FailedMatch);

        assert_eq!(m.matches_server_name("a.wildcard"), MatchResult::Matched(1));
        assert_eq!(m.matches_server_name("1.a.wildcard"), MatchResult::Matched(2));
        assert_eq!(m.matches_server_name("*.wildcard"), MatchResult::Matched(1));
    }
}
