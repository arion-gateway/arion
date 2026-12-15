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

use super::tls_configurator_builder::{TlsCryptoOptions, WantsToBuildClient, WantsToBuildServer};
use crate::{
    Result, SecretManager,
    secrets::{
        CertificateSecret, TransportSecret,
        secrets_manager::CertStore,
        tls_configurator::tls_configurator_builder::{SecretHolder, TlsContextBuilder},
    },
};
use arion_configuration::config::{
    cluster::{TlsConfig as TlsClientConfig, TlsSecret},
    listener::TlsConfig as TlsServerConfig,
    secret::{TlsCertificate as TlsCertificateConfig, TrustChainVerification},
    transport::{CommonTlsValidationContext, KeyExchangeGroup, Secrets, TlsParameters, TlsVersion},
};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::{CryptoProvider, aws_lc_rs},
    pki_types::{CertificateDer, PrivateKeyDer},
    version::{TLS12, TLS13},
};
use smol_str::SmolStr;
use std::{borrow::Cow, collections::HashMap, result::Result as StdResult, sync::Arc as StdArc};
use str_utils::ToLowercase;
use tracing::{debug, info, warn};

fn build_crypto_options(parameters: &TlsParameters) -> Result<TlsCryptoOptions> {
    let supported_versions = parameters
        .supported_version()
        .iter()
        .map(|version| match version {
            TlsVersion::TLSv1_2 => &TLS12,
            TlsVersion::TLSv1_3 => &TLS13,
        })
        .collect();

    let default_provider =
        CryptoProvider::get_default().ok_or_else(|| crate::Error::from("Unable to get rustls crypto provider"))?;
    let crypto_provider = if parameters.ecdh_curves.is_empty() {
        StdArc::clone(default_provider)
    } else {
        let mut provider = (**default_provider).clone();
        provider.kx_groups = parameters
            .ecdh_curves
            .iter()
            .map(|group| match group {
                KeyExchangeGroup::X25519MLKEM768 => aws_lc_rs::kx_group::X25519MLKEM768,
                KeyExchangeGroup::SecP256r1MLKEM768 => aws_lc_rs::kx_group::SECP256R1MLKEM768,
                KeyExchangeGroup::X25519 => aws_lc_rs::kx_group::X25519,
                KeyExchangeGroup::P256 => aws_lc_rs::kx_group::SECP256R1,
                KeyExchangeGroup::P384 => aws_lc_rs::kx_group::SECP384R1,
            })
            .collect();
        StdArc::new(provider)
    };

    Ok(TlsCryptoOptions { supported_versions, crypto_provider })
}

#[derive(Debug, Clone)]
pub struct ClientCert {
    pub key: StdArc<PrivateKeyDer<'static>>,
    pub certs: StdArc<Vec<CertificateDer<'static>>>,
}

impl From<CertificateSecret> for ClientCert {
    fn from(secret: CertificateSecret) -> Self {
        let CertificateSecret { key, certs, .. } = secret;
        ClientCert { key, certs }
    }
}

impl TryFrom<TransportSecret> for StdArc<RootCertStore> {
    type Error = crate::Error;
    fn try_from(value: TransportSecret) -> Result<Self> {
        match value {
            TransportSecret::ValidationContext(context) => {
                let cert_store = StdArc::unwrap_or_clone(context);
                Ok(cert_store.into())
            },
            TransportSecret::Certificate(_) => {
                Err("TransportSecret certificate is not supported for root cert store".into())
            },
        }
    }
}

impl TryFrom<TransportSecret> for ServerCert {
    type Error = crate::Error;
    fn try_from(value: TransportSecret) -> Result<Self> {
        match value {
            TransportSecret::Certificate(certificate) => {
                let certificate = StdArc::unwrap_or_clone(certificate);
                ServerCert::try_from(certificate)
            },
            TransportSecret::ValidationContext(_) => {
                Err("TransportSecret ValidationContext is not supported for server certificate".into())
            },
        }
    }
}

impl TryFrom<TransportSecret> for ClientCert {
    type Error = crate::Error;
    fn try_from(value: TransportSecret) -> Result<Self> {
        match value {
            TransportSecret::Certificate(certificate) => {
                let certificate = StdArc::unwrap_or_clone(certificate);
                Ok(ClientCert::from(certificate))
            },
            TransportSecret::ValidationContext(_) => {
                Err("TransportSecret ValidationContext is not supported for client certificate".into())
            },
        }
    }
}

impl TryFrom<CertificateSecret> for ServerCert {
    type Error = crate::Error;
    fn try_from(secret: CertificateSecret) -> Result<Self> {
        let CertificateSecret { name, key, certs, .. } = secret;
        Ok(ServerCert { name, key: StdArc::new(key.clone_key()), certs })
    }
}

impl TryFrom<Vec<TlsCertificateConfig>> for ClientCert {
    type Error = crate::Error;

    fn try_from(mut tls_certificates: Vec<TlsCertificateConfig>) -> Result<Self> {
        if tls_certificates.len() > 1 {
            return Err("Only one client certificate should be configured".into());
        }
        let certificate = tls_certificates.remove(0);
        ClientCert::try_from(certificate)
    }
}

impl TryFrom<TlsCertificateConfig> for ClientCert {
    type Error = crate::Error;

    fn try_from(certificate: TlsCertificateConfig) -> Result<Self> {
        let secret = CertificateSecret::try_from(&certificate)?;
        Ok(ClientCert::from(secret))
    }
}

#[derive(Clone)]
pub struct ServerCert {
    pub name: Option<SmolStr>,
    pub key: StdArc<PrivateKeyDer<'static>>,
    pub certs: StdArc<Vec<CertificateDer<'static>>>,
}

impl std::fmt::Debug for ServerCert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerCert")
            .field("key", &"Secret")
            .field("certs", &self.certs)
            .field("name", &self.name)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct TlsConfigurator<S: Clone, CtxType> {
    context_builder: TlsContextBuilder<CtxType>,
    config: StdArc<S>,
}

impl TlsConfigurator<ClientConfig, WantsToBuildClient> {
    pub fn uses_secret(&self, secret_id: &str) -> bool {
        let WantsToBuildClient { certificate_secret_id, validation_context_secret_id, .. } =
            &self.context_builder.state;
        [certificate_secret_id, validation_context_secret_id].into_iter().any(|id| id.as_deref() == Some(secret_id))
    }

    pub fn update(self, secret_id: &str, secret: &TransportSecret) -> Result<Self> {
        let TlsContextBuilder { state } = self.context_builder;
        let WantsToBuildClient {
            crypto,
            validation_context_secret_id,
            certificate_store,
            certificate_secret_id,
            trust_chain_verification,
            client_certificate,
            sni,
        } = state;
        let new_builder = match secret {
            TransportSecret::Certificate(certificate) => {
                if Some(secret_id) == certificate_secret_id.as_deref() {
                    let client_cert: ClientCert = certificate.as_ref().to_owned().into();
                    TlsContextBuilder::with_crypto(crypto)
                        .with_client_certificate_store(validation_context_secret_id, certificate_store)
                        .with_client_certificate(certificate_secret_id, StdArc::new(client_cert))
                        .with_sni(sni)
                        .with_trust_chain_verification(trust_chain_verification)
                } else {
                    let msg = format!("Secret name doesn't match {secret_id}  {:?}", certificate_secret_id.as_deref());
                    warn!("{msg}");
                    return Err(msg.into());
                }
            },
            TransportSecret::ValidationContext(cert_store) => {
                if Some(secret_id) == validation_context_secret_id.as_deref() {
                    let cert_store = cert_store.as_ref().clone().into();
                    let builder = TlsContextBuilder::with_crypto(crypto)
                        .with_client_certificate_store(validation_context_secret_id, cert_store);
                    if let Some(client_certificate) = client_certificate {
                        builder.with_client_certificate(certificate_secret_id, client_certificate)
                    } else {
                        builder.with_no_client_auth()
                    }
                    .with_sni(sni)
                    .with_trust_chain_verification(trust_chain_verification)
                } else {
                    let msg = format!("Secret name doesn't match {secret_id} {validation_context_secret_id:?}");
                    warn!("{msg}");
                    return Err(msg.into());
                }
            },
        };

        let new_config = new_builder.build()?;
        Ok(TlsConfigurator { context_builder: new_builder, config: StdArc::new(new_config) })
    }
}

impl TlsConfigurator<ServerConfig, WantsToBuildServer> {
    pub fn update(self, secret_id: &str, secret: &TransportSecret) -> Result<Self> {
        let TlsContextBuilder { state } = self.context_builder;
        let WantsToBuildServer {
            crypto,
            validation_context_secret_id,
            certificate_store,
            mut server_ids_and_certificates,
            require_client_cert,
            ticketer,
        } = state;
        let new_builder = match secret {
            TransportSecret::Certificate(certificate) => {
                if let Some(secret) = server_ids_and_certificates.iter_mut().find(|s| s.name == secret_id) {
                    let server_cert: ServerCert = certificate.as_ref().to_owned().try_into()?;
                    secret.server_cert = server_cert;

                    let builder = TlsContextBuilder::with_crypto(crypto);

                    if let Some(certificate_store) = certificate_store {
                        builder.with_server_certificate_store(validation_context_secret_id, certificate_store)
                    } else {
                        builder.with_no_client_auth()
                    }
                    .with_certificates(server_ids_and_certificates)
                    .with_client_authentication(require_client_cert)?
                    .with_ticketer(ticketer)
                } else {
                    let msg = format!("Can't find secret {secret_id}");
                    debug!("{msg}");
                    return Err(msg.into());
                }
            },
            TransportSecret::ValidationContext(cert_store) => {
                if Some(secret_id) == validation_context_secret_id.as_deref() {
                    let cert_store = StdArc::clone(&cert_store.store);
                    TlsContextBuilder::with_crypto(crypto)
                        .with_server_certificate_store(validation_context_secret_id, cert_store)
                        .with_certificates(server_ids_and_certificates)
                        .with_client_authentication(require_client_cert)?
                        .with_ticketer(ticketer)
                } else {
                    let msg = format!("Can't find secret {secret_id} {validation_context_secret_id:?}");
                    debug!("{msg}");
                    return Err(msg.into());
                }
            },
        };

        let new_config = new_builder.build()?;
        Ok(TlsConfigurator { context_builder: new_builder, config: StdArc::new(new_config) })
    }
}

impl TryFrom<(TlsServerConfig, &SecretManager)> for TlsConfigurator<ServerConfig, WantsToBuildServer> {
    type Error = crate::Error;
    fn try_from((config, secret_manager): (TlsServerConfig, &SecretManager)) -> StdResult<Self, Self::Error> {
        let require_client_cert = config.require_client_certificate;
        let common_context = config.common_tls_context;
        let crypto = build_crypto_options(&common_context.parameters)?;
        debug!("DownstreamTlsContext : Selected TLS versions {:?}", crypto.supported_versions);
        let (certificate_store_secret_id, certificate_store) =
            TlsConfigurator::create_certificate_store(secret_manager, common_context.validation_context)?;

        let certs_and_secret_ids = match common_context.secrets {
            Secrets::Certificates(certs) => {
                let mut certs_and_secret_ids = vec![];
                for certificate in certs {
                    certs_and_secret_ids.push(SecretHolder::new(
                        SmolStr::default(),
                        ServerCert::try_from(CertificateSecret::try_from(&certificate)?)?,
                    ));
                }
                certs_and_secret_ids
            },
            Secrets::SdsConfig(sds) => {
                let mut certs_and_secret_ids = vec![];
                for sds_config_name in sds {
                    if let Some(certificate) = secret_manager.get_certificate(&sds_config_name)? {
                        let server_cert: ServerCert = certificate.try_into()?;
                        let secret = SecretHolder::new(sds_config_name.clone(), server_cert);
                        if certs_and_secret_ids.contains(&secret) {
                            let msg = format!("DownstreamTlsContext : Duplicate secret name {sds_config_name}");
                            warn!("{msg}");
                            return Err(msg.into());
                        }
                        certs_and_secret_ids.push(secret);
                    }
                }
                certs_and_secret_ids
            },
        };

        let ctx_builder = TlsContextBuilder::with_crypto(crypto);
        let ctx_builder = if let Some(certificate_store) = certificate_store {
            ctx_builder.with_server_certificate_store(certificate_store_secret_id.map(SmolStr::into), certificate_store)
        } else {
            ctx_builder.with_no_client_auth()
        }
        .with_certificates(certs_and_secret_ids)
        .with_client_authentication(require_client_cert)?;

        let config = ctx_builder.build()?;

        Ok(TlsConfigurator::<ServerConfig, WantsToBuildServer> {
            context_builder: ctx_builder,
            config: StdArc::new(config),
        })
    }
}

impl TryFrom<(TlsClientConfig, &SecretManager)> for TlsConfigurator<ClientConfig, WantsToBuildClient> {
    type Error = crate::Error;

    fn try_from((context, secret_manager): (TlsClientConfig, &SecretManager)) -> StdResult<Self, Self::Error> {
        let sni = context.sni;
        let crypto = build_crypto_options(&context.parameters)?;
        debug!("UpstreamTlsContext : Selected TLS versions {:?}", crypto.supported_versions);

        let trust_chain_verification = match context.validation_context.as_ref() {
            Some(CommonTlsValidationContext::ValidationContext(validation_context)) => {
                validation_context.trust_chain_verification()
            },
            _ => TrustChainVerification::default(),
        };

        let (certificate_store_secret_id, certificate_store) =
            TlsConfigurator::create_certificate_store(secret_manager, context.validation_context)?;

        let (secret_id, client_certificate) = match context.secret {
            Some(TlsSecret::Certificate(cert)) => (None, Some(ClientCert::try_from(cert)?)),
            Some(TlsSecret::SdsConfig(sds_config_name)) => {
                let cert = secret_manager.get_certificate(&sds_config_name)?.map(ClientCert::try_from).transpose()?;
                (Some(sds_config_name), cert)
            },
            None => (None, None),
        };

        let Some(certificate_store) = certificate_store else {
            return Err("UpstreamContext : no TLS validation options found".into());
        };
        let ctx_builder = TlsContextBuilder::with_crypto(crypto)
            .with_client_certificate_store(certificate_store_secret_id.map(SmolStr::into), certificate_store);

        let ctx_builder = if let Some(client_certificate) = client_certificate {
            ctx_builder.with_client_certificate(secret_id.map(SmolStr::into), StdArc::new(client_certificate))
        } else {
            ctx_builder.with_no_client_auth()
        }
        .with_sni(sni)
        .with_trust_chain_verification(trust_chain_verification);

        let config = ctx_builder.build()?;

        Ok(TlsConfigurator::<ClientConfig, WantsToBuildClient> {
            context_builder: ctx_builder,
            config: StdArc::new(config),
        })
    }
}

impl TlsConfigurator<(), ()> {
    /// Create a certificate store from the provided configuration options
    ///
    /// Returns an sds secret id and a TLS certificate store. If no validation context
    /// is configured returns Ok((None, None))
    fn create_certificate_store(
        secret_manager: &SecretManager,
        validation_options: Option<CommonTlsValidationContext>,
    ) -> Result<(Option<SmolStr>, Option<StdArc<RootCertStore>>)> {
        match validation_options {
            Some(CommonTlsValidationContext::ValidationContext(validation_context)) => {
                Ok((None, Some(CertStore::try_from(&validation_context)?.into())))
            },
            Some(CommonTlsValidationContext::SdsConfig(sds_config_name)) => {
                if let Some(cert_store) = secret_manager.get_validation_context(&sds_config_name)? {
                    Ok((Some(sds_config_name.clone()), Some(cert_store.try_into()?)))
                } else {
                    Ok((Some(sds_config_name.clone()), Some(StdArc::new(RootCertStore::empty()))))
                }
            },
            None => Ok((None, None)),
        }
    }
}

impl TlsConfigurator<ServerConfig, WantsToBuildServer> {
    #[inline]
    pub fn server_config(&self) -> StdArc<ServerConfig> {
        StdArc::clone(&self.config)
    }

    pub fn into_inner(self) -> ServerConfig {
        (*self.config).clone()
    }
}

impl TlsConfigurator<ClientConfig, WantsToBuildClient> {
    pub fn into_inner(self) -> ClientConfig {
        (*self.config).clone()
    }
    pub fn sni(&self) -> &str {
        self.context_builder.state.sni.as_str()
    }
}

/// More relaxed version of `ResolvesServerCertUsingSni`
/// Allowing `ServerName` instead of `DNSNames`

#[derive(Debug)]
pub struct RelaxedResolvesServerCertUsingSni {
    by_name: HashMap<String, StdArc<rustls::sign::CertifiedKey>, ahash::RandomState>,
    by_wildcard: HashMap<String, StdArc<rustls::sign::CertifiedKey>, ahash::RandomState>,
    default_cert: Option<StdArc<rustls::sign::CertifiedKey>>,
}

impl RelaxedResolvesServerCertUsingSni {
    pub fn new() -> Self {
        Self {
            by_name: HashMap::with_hasher(ahash::RandomState::default()),
            by_wildcard: HashMap::with_hasher(ahash::RandomState::default()),
            default_cert: None,
        }
    }

    pub fn add(&mut self, name: &str, ck: StdArc<rustls::sign::CertifiedKey>) -> StdResult<(), rustls::Error> {
        let name = name.to_ascii_lowercase_cow();
        // 1. Check if it's a wildcard early on
        let is_wildcard = name.starts_with("*.");
        let base_domain = name.strip_prefix("*.").unwrap_or(&name);

        // 2. Create a valid DNS name for rustls validation.
        // If it's a wildcard like "*.example.com", we test if the cert covers "dummy.example.com"
        let test_name_str = if is_wildcard { Cow::Owned(format!("dummy.{base_domain}")) } else { name.clone() };

        let server_name = rustls::pki_types::ServerName::try_from(test_name_str.as_ref())
            .map_err(|_e| rustls::Error::General("Bad Server/DNS name".into()))?;

        // 3. Sanity check: verify the certificate actually covers the domain/wildcard
        ck.end_entity_cert()
            .and_then(rustls::server::ParsedCertificate::try_from)
            .and_then(|c| rustls::client::verify_server_name(&c, &server_name))?;

        if self.default_cert.is_none() {
            self.default_cert = Some(StdArc::clone(&ck));
        }

        // 4. Insert into the correct map

        let cert_id = {
            use std::hash::{DefaultHasher, Hash, Hasher};
            let mut hasher = DefaultHasher::new();
            ck.cert.hash(&mut hasher);
            hasher.finish()
        };

        info!(
            "ServerCert: adding certified key for server name {name} -> cert_id:{:x}, key:{:?}, ocsp:{:?}",
            cert_id, ck.key, ck.ocsp
        );
        if is_wildcard {
            self.by_wildcard.insert(base_domain.to_owned(), ck);
        } else {
            self.by_name.insert(name.into(), ck);
        }

        Ok(())
    }

    pub fn add_default(&mut self, ck: StdArc<rustls::sign::CertifiedKey>) {
        if self.default_cert.is_none() {
            self.default_cert = Some(ck);
        }
    }
}

impl rustls::server::ResolvesServerCert for RelaxedResolvesServerCertUsingSni {
    fn resolve(&self, client_hello: rustls::server::ClientHello) -> Option<StdArc<rustls::sign::CertifiedKey>> {
        debug!("Resolving certificate with server name: {:?}...", client_hello.server_name());

        if let Some(sni) = client_hello.server_name() {
            // 1. Exact match lookup
            if let Some(cert) = self.by_name.get(sni).cloned() {
                debug!("Matched full certificate: {cert:?}");
                return Some(cert);
            }

            // 2. Wildcard lookup with zero allocations
            if let Some((_, base_domain)) = sni.split_once('.')
                && let Some(cert) = self.by_wildcard.get(base_domain).cloned()
            {
                debug!("Matched with wildcard certificate: {cert:?}");
                return Some(cert);
            }
        }

        // Nicola: if sni is not specified in the client hello, or if it doesn't match any certificate,
        // including SAN with wildcards, we return the default certificate. This behavior is consistent
        // with envoy.
        // See full_scan_certs_on_sni_mismatch:
        // https://www.envoyproxy.io/docs/envoy/latest/api-v3/extensions/transport_sockets/tls/v3/tls.proto#envoy-v3-api-field-extensions-transport-sockets-tls-v3-downstreamtlscontext-full-scan-certs-on-sni-mismatch
        //
        debug!("Matched with wildcard certificate: {:?}", self.default_cert);
        self.default_cert.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secrets::no_cert_verification::NoCertificateVerification;
    use arion_configuration::config::{
        secret::{Secret, Type},
        transport::CommonTlsContext,
    };
    use rustls::{ClientConnection, ServerConnection, pki_types::ServerName};

    const SNI_TEST_CERTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../test_certs/sni-test");
    const WILDCARD: &str = "wildcard";
    // "*" and "*.org" only, like the Gateway API conformance certificates.
    const BARE_WILDCARD: &str = "wildcard-bare";
    const NO_DNS_SAN: &str = "no-dns-san";
    const SPECIFIC: &str = "specific";

    fn tls_certificate(name: &str) -> TlsCertificateConfig {
        serde_json::from_value(serde_json::json!({
            "certificate_chain": { "path": format!("{SNI_TEST_CERTS}/{name}.cert.pem") },
            "private_key": { "path": format!("{SNI_TEST_CERTS}/{name}.key.pem") },
        }))
        .unwrap()
    }

    fn certificate_name(name: &str) -> Option<SmolStr> {
        CertificateSecret::try_from(&tls_certificate(name)).unwrap().name
    }

    fn leaf_certificate(name: &str) -> CertificateDer<'static> {
        CertificateSecret::try_from(&tls_certificate(name)).unwrap().certs.first().unwrap().clone()
    }

    fn server_config(
        secrets: Secrets,
        secret_manager: &SecretManager,
    ) -> Result<TlsConfigurator<ServerConfig, WantsToBuildServer>> {
        // Fails when another test in this binary already installed it, which is fine.
        _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let common_tls_context =
            CommonTlsContext { parameters: TlsParameters::default(), secrets, validation_context: None };
        let config = TlsServerConfig { require_client_certificate: false, common_tls_context };
        TlsConfigurator::try_from((config, secret_manager))
    }

    fn server_config_with(names: &[&str]) -> StdArc<ServerConfig> {
        let certificates = names.iter().map(|name| tls_certificate(name)).collect();
        server_config(Secrets::Certificates(certificates), &SecretManager::new()).unwrap().server_config()
    }

    // An IP address as `server_name` sends no SNI.
    fn handshake_with_client(
        client_config: &StdArc<ClientConfig>,
        server_config: &StdArc<ServerConfig>,
        server_name: &str,
    ) -> ClientConnection {
        let server_name = ServerName::try_from(server_name.to_owned()).unwrap();
        let mut client = ClientConnection::new(StdArc::clone(client_config), server_name).unwrap();
        let mut server = ServerConnection::new(StdArc::clone(server_config)).unwrap();

        for _ in 0..8 {
            if !client.is_handshaking() && !server.is_handshaking() {
                break;
            }
            let mut to_server = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut to_server).unwrap();
            }
            let mut buf = to_server.as_slice();
            while !buf.is_empty() {
                server.read_tls(&mut buf).unwrap();
                server.process_new_packets().unwrap();
            }
            let mut to_client = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut to_client).unwrap();
            }
            let mut buf = to_client.as_slice();
            while !buf.is_empty() {
                client.read_tls(&mut buf).unwrap();
                client.process_new_packets().unwrap();
            }
        }
        assert!(!client.is_handshaking() && !server.is_handshaking(), "handshake did not complete");
        client
    }

    fn untrusted_client_config() -> StdArc<ClientConfig> {
        StdArc::new(
            ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(StdArc::new(NoCertificateVerification {}))
                .with_no_client_auth(),
        )
    }

    fn served_certificate(server_config: &StdArc<ServerConfig>, server_name: &str) -> CertificateDer<'static> {
        handshake_with_client(&untrusted_client_config(), server_config, server_name)
            .peer_certificates()
            .unwrap()
            .first()
            .unwrap()
            .clone()
            .into_owned()
    }

    #[test]
    fn certificate_name_is_its_non_wildcard_dns_name() {
        assert_eq!(certificate_name(SPECIFIC).as_deref(), Some("specific.example.com"));
        assert_eq!(certificate_name(WILDCARD), None);
        assert_eq!(certificate_name(BARE_WILDCARD), None);
        assert_eq!(certificate_name(NO_DNS_SAN), None);
    }

    #[test]
    fn listener_serves_certificate_without_non_wildcard_dns_name() {
        for name in [WILDCARD, BARE_WILDCARD, NO_DNS_SAN] {
            let config = server_config_with(&[name]);
            assert_eq!(served_certificate(&config, "foo.example.com"), leaf_certificate(name), "{name}");
            assert_eq!(served_certificate(&config, "other.test"), leaf_certificate(name), "{name}");
            assert_eq!(served_certificate(&config, "127.0.0.1"), leaf_certificate(name), "{name}");
        }
    }

    #[test]
    fn listener_selects_among_certificates_without_non_wildcard_dns_name() {
        let config = server_config_with(&[NO_DNS_SAN, WILDCARD, SPECIFIC]);
        assert_eq!(served_certificate(&config, "specific.example.com"), leaf_certificate(SPECIFIC));
        assert_eq!(served_certificate(&config, "foo.example.com"), leaf_certificate(WILDCARD));
        assert_eq!(served_certificate(&config, "other.test"), leaf_certificate(NO_DNS_SAN));
        assert_eq!(served_certificate(&config, "127.0.0.1"), leaf_certificate(NO_DNS_SAN));

        let config = server_config_with(&[WILDCARD, NO_DNS_SAN, SPECIFIC]);
        assert_eq!(served_certificate(&config, "other.test"), leaf_certificate(WILDCARD));
        assert_eq!(served_certificate(&config, "127.0.0.1"), leaf_certificate(WILDCARD));
    }

    #[test]
    fn listener_serves_sds_certificate_without_non_wildcard_dns_name() {
        let secret =
            |name: &str| Secret { name: "listener-cert".into(), kind: Type::TlsCertificate(tls_certificate(name)) };
        let mut secret_manager = SecretManager::new();
        let sds = || Secrets::SdsConfig(vec!["listener-cert".into()]);

        secret_manager.add(&secret(WILDCARD)).unwrap();
        let config = server_config(sds(), &secret_manager).unwrap();
        assert_eq!(served_certificate(&config.server_config(), "foo.example.com"), leaf_certificate(WILDCARD));

        for name in [SPECIFIC, NO_DNS_SAN, BARE_WILDCARD] {
            let config = server_config(sds(), &secret_manager).unwrap();
            let config = config.update("listener-cert", &secret_manager.add(&secret(name)).unwrap()).unwrap();
            assert_eq!(
                served_certificate(&config.server_config(), "foo.example.com"),
                leaf_certificate(name),
                "{name}"
            );
        }
    }

    #[test]
    fn default_tls13_and_ecdh_curves_across_listener_cluster_and_rotation() {
        _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let default_client = untrusted_client_config();
        let negotiate = |client: &StdArc<ClientConfig>, server: &StdArc<ServerConfig>| {
            let conn = handshake_with_client(client, server, "specific.example.com");
            (conn.protocol_version(), conn.negotiated_key_exchange_group().map(rustls::crypto::SupportedKxGroup::name))
        };

        let default_server = server_config_with(&[SPECIFIC]);
        assert_eq!(
            negotiate(&default_client, &default_server),
            (Some(rustls::ProtocolVersion::TLSv1_3), Some(rustls::NamedGroup::X25519MLKEM768))
        );

        // Listener allow-list override persists across SDS secret rotation.
        let secret =
            |name: &str| Secret { name: "listener-cert".into(), kind: Type::TlsCertificate(tls_certificate(name)) };
        let mut secret_manager = SecretManager::new();
        secret_manager.add(&secret(WILDCARD)).unwrap();
        let listener_cfg = TlsServerConfig {
            require_client_certificate: false,
            common_tls_context: CommonTlsContext {
                parameters: TlsParameters { ecdh_curves: vec![KeyExchangeGroup::X25519], ..TlsParameters::default() },
                secrets: Secrets::SdsConfig(vec!["listener-cert".into()]),
                validation_context: None,
            },
        };
        let configurator = TlsConfigurator::<ServerConfig, _>::try_from((listener_cfg, &secret_manager)).unwrap();
        assert_eq!(
            negotiate(&default_client, &configurator.server_config()),
            (Some(rustls::ProtocolVersion::TLSv1_3), Some(rustls::NamedGroup::X25519))
        );
        let rotated = configurator.update("listener-cert", &secret_manager.add(&secret(SPECIFIC)).unwrap()).unwrap();
        assert_eq!(
            negotiate(&default_client, &rotated.server_config()),
            (Some(rustls::ProtocolVersion::TLSv1_3), Some(rustls::NamedGroup::X25519))
        );

        // Cluster (upstream client) preference order selects P-256 against the default listener.
        let validation_ctx = serde_json::from_value(serde_json::json!({
            "trusted_ca": { "path": format!("{SNI_TEST_CERTS}/{SPECIFIC}.cert.pem") },
            "trust_chain_verification": "AcceptUntrusted",
        }))
        .unwrap();
        let upstream_cfg = TlsClientConfig {
            sni: "specific.example.com".into(),
            parameters: TlsParameters { ecdh_curves: vec![KeyExchangeGroup::P256], ..TlsParameters::default() },
            secret: None,
            validation_context: Some(CommonTlsValidationContext::ValidationContext(validation_ctx)),
        };
        let upstream_client = StdArc::new(
            TlsConfigurator::<ClientConfig, _>::try_from((upstream_cfg, &SecretManager::new())).unwrap().into_inner(),
        );
        assert_eq!(
            negotiate(&upstream_client, &default_server),
            (Some(rustls::ProtocolVersion::TLSv1_3), Some(rustls::NamedGroup::secp256r1))
        );
    }
}
