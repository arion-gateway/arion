// Copyright 2026 The arion-gateway Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use arion_lib::{ConfigurationSenders, ListenerConfigurationChange};
use arion_stats::{ProxyState, set_proxy_state};
use axum::extract::{Query, State};
use serde::Deserialize;
use tracing::warn;

use crate::admin::AdminState;

#[derive(Debug, Deserialize)]
pub struct DrainListenersQuery {
    graceful: Option<String>,
}

pub async fn drain_listeners_handler(
    State(admin_state): State<AdminState>,
    Query(query): Query<DrainListenersQuery>,
) -> &'static str {
    let graceful = query.graceful.is_some();
    set_proxy_state(ProxyState::Draining);

    for (id, ConfigurationSenders { listener_configuration_sender, .. }) in
        admin_state.configuration_senders.iter().enumerate()
    {
        if let Err(err) =
            listener_configuration_sender.send(ListenerConfigurationChange::DrainListeners { graceful }).await
        {
            warn!("Failed to deliver drain_listeners to proxy runtime {id}: {err}");
        }
    }

    "OK\n"
}
