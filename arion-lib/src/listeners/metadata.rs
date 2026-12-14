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

use arion_interner::InternedStr;
use std::{collections::HashMap, net::SocketAddr};
use triomphe::Arc;

use arion_configuration::config::common::TlvType;
use smol_str::SmolStr;

use super::drain::DrainHandle;
use crate::utils::StreamMetrics;

#[derive(Debug, Clone)]
pub enum DownstreamConnectionMetadata {
    FromSocket {
        peer_address: SocketAddr,
        local_address: SocketAddr,
    },
    FromProxyProtocol {
        original_peer_address: SocketAddr,
        original_destination_address: SocketAddr,
        protocol: ppp::v2::Protocol,
        tlv_data: HashMap<TlvType, Vec<u8>>,
        proxy_peer_address: SocketAddr,
        proxy_local_address: SocketAddr,
    },
}

impl DownstreamConnectionMetadata {
    pub fn peer_address(&self) -> SocketAddr {
        match self {
            Self::FromSocket { peer_address, .. } => *peer_address,
            Self::FromProxyProtocol { original_peer_address, .. } => *original_peer_address,
        }
    }
    pub fn local_address(&self) -> SocketAddr {
        match self {
            Self::FromSocket { local_address, .. } => *local_address,
            Self::FromProxyProtocol { original_destination_address, .. } => *original_destination_address,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownstreamMetadata {
    pub connection: DownstreamConnectionMetadata,
    pub sni: Option<SmolStr>,
    pub listener_name: InternedStr,
}

impl DownstreamMetadata {
    #[inline]
    pub fn new<S>(connection: DownstreamConnectionMetadata, sni: Option<S>, listener_name: InternedStr) -> Self
    where
        S: Into<SmolStr>,
    {
        Self { connection, sni: sni.map(Into::into), listener_name }
    }
}

/// Connection/stream-scoped metadata shared for the lifetime of a downstream stream.
#[derive(Debug, Clone)]
pub struct ConnMeta {
    pub downstream: Arc<DownstreamMetadata>,
    pub(crate) stream_metrics: Arc<StreamMetrics>,
    pub(crate) drain: DrainHandle,
}

impl ConnMeta {
    #[inline]
    pub(crate) fn new(
        downstream: Arc<DownstreamMetadata>,
        stream_metrics: Arc<StreamMetrics>,
        drain: DrainHandle,
    ) -> Self {
        Self { downstream, stream_metrics, drain }
    }

    #[inline]
    pub fn downstream_peer_address(&self) -> SocketAddr {
        self.downstream.connection.peer_address()
    }

    #[inline]
    pub fn downstream_local_address(&self) -> SocketAddr {
        self.downstream.connection.local_address()
    }

    #[inline]
    pub fn listener_name(&self) -> InternedStr {
        self.downstream.listener_name
    }

    /// Socket addresses for access-log / header formatters.
    #[inline]
    pub fn downstream_socket_addr_context(&self) -> arion_format::context::SocketAddrContext {
        arion_format::context::SocketAddrContext {
            downstream_local_addr: Some(self.downstream_local_address()),
            downstream_peer_addr: Some(self.downstream_peer_address()),
            upstream_local_addr: None,
            upstream_peer_addr: None,
        }
    }
}

impl Default for ConnMeta {
    fn default() -> Self {
        let unspecified = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0);
        let downstream = Arc::new(DownstreamMetadata::new(
            DownstreamConnectionMetadata::FromSocket { peer_address: unspecified, local_address: unspecified },
            None::<&str>,
            "synthetic".into(),
        ));
        Self::new(downstream, Arc::new(StreamMetrics::default()), DrainHandle::default())
    }
}
