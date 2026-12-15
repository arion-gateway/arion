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

use super::secret::{TlsCertificate, ValidationContext};
use crate::config::{cluster, common::*};
use base64::Engine as _;
use serde::{
    Deserialize, Serialize,
    de::{self, MapAccess, Visitor},
    ser::SerializeStruct,
};
use smol_str::SmolStr;
use std::{
    ffi::{CStr, CString},
    str::FromStr,
};

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct BindDevice {
    /// A interface name as defined by linux `SO_BINDTODEVICE`
    interface: CString,
}

impl BindDevice {
    pub fn interface(&self) -> &CStr {
        &self.interface
    }
}

impl Serialize for BindDevice {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut serializer = serializer.serialize_struct("bind_device", 1)?;
        if let Ok(interface) = self.interface.to_str() {
            // we might want to loosen this restriction to allow non-ascii alphanumeric.
            // but we should always deny any char that has to be escaped to print in utf8
            if interface.chars().all(|c| c.is_ascii_alphanumeric()) {
                serializer.serialize_field("interface", &interface)?;
                return serializer.end();
            }
        }
        let iface_bytes = self.interface.to_bytes();
        let bytes = base64::engine::general_purpose::STANDARD.encode(iface_bytes);
        serializer.serialize_field("interface_bytes", &bytes)?;
        serializer.end()
    }
}

impl<'de> Deserialize<'de> for BindDevice {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Field {
            Interface,
            InterfaceBytes,
        }

        struct StructVisitor;

        impl<'de> Visitor<'de> for StructVisitor {
            type Value = BindDevice;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("struct BindDevice")
            }

            fn visit_map<V>(self, mut map: V) -> Result<BindDevice, V::Error>
            where
                V: MapAccess<'de>,
            {
                let mut bytes = None;
                while let Some(key) = map.next_key()? {
                    let string: String = map.next_value()?;
                    match key {
                        Field::Interface => {
                            if bytes.is_some() {
                                return Err(de::Error::duplicate_field("interface OR interface_bytes"));
                            }
                            bytes = Some(string.into_bytes());
                        },
                        Field::InterfaceBytes => {
                            if bytes.is_some() {
                                return Err(de::Error::duplicate_field("interface OR interface_bytes"));
                            }
                            bytes = Some(base64::engine::general_purpose::STANDARD.decode(&string).map_err(|e| {
                                de::Error::custom(format!("failed to decode interface_bytes as base64: {e}"))
                            })?);
                        },
                    }
                }
                let bytes = bytes.ok_or_else(|| de::Error::missing_field("interface OR interface_bytes"))?;

                BindDevice::try_from(bytes)
                    .map_err(|e| de::Error::custom(format!("failed to parse bind_interface: {e}")))
            }
        }

        const FIELDS: &[&str] = &["interface", "interface_bytes"];
        deserializer.deserialize_struct("BindDevice", FIELDS, StructVisitor)
    }
}

impl FromStr for BindDevice {
    type Err = GenericError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.as_bytes().to_vec().try_into()
    }
}

impl TryFrom<Vec<u8>> for BindDevice {
    type Error = GenericError;
    fn try_from(mut value: Vec<u8>) -> Result<Self, Self::Error> {
        const IFNAMSIZE: usize = 16;
        if value.last() != Some(&0u8) {
            // Append NULL if missing
            value.push(0);
        }

        let interface = std::ffi::CString::from_vec_with_nul(value)
            .map_err(|e| GenericError::from_msg_with_cause("failed to conver interface to CString", e))?;
        if interface.as_bytes_with_nul().len() > IFNAMSIZE {
            Err(GenericError::from_msg(format!(
                "invalid interface name {}. Maximum length ({IFNAMSIZE}) exceeded",
                interface.to_string_lossy()
            )))
        } else {
            Ok(Self { interface })
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommonTlsContext {
    #[serde(skip_serializing_if = "is_default", default)]
    pub parameters: TlsParameters,
    #[serde(flatten)]
    pub secrets: Secrets,
    #[serde(flatten)]
    #[serde(skip_serializing_if = "Option::is_none", default = "Default::default")]
    pub validation_context: Option<CommonTlsValidationContext>,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct TlsParameters {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub minimum_protocol_version: Option<TlsVersion>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub maximum_protocol_version: Option<TlsVersion>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub ecdh_curves: Vec<KeyExchangeGroup>,
}

impl<'de> Deserialize<'de> for TlsParameters {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Helper {
            #[serde(default)]
            minimum_protocol_version: Option<TlsVersion>,
            #[serde(default)]
            maximum_protocol_version: Option<TlsVersion>,
            #[serde(default)]
            ecdh_curves: Vec<String>,
        }
        let Helper { minimum_protocol_version, maximum_protocol_version, ecdh_curves } =
            Helper::deserialize(deserializer)?;
        let ecdh_curves = parse_ecdh_curves(&ecdh_curves).map_err(de::Error::custom)?;
        let params = Self { minimum_protocol_version, maximum_protocol_version, ecdh_curves };
        params.validate().map_err(de::Error::custom)?;
        Ok(params)
    }
}

fn parse_ecdh_curves(curves: &[String]) -> Result<Vec<KeyExchangeGroup>, GenericError> {
    let mut parsed = Vec::new();
    for curve in curves.iter().flat_map(|entry| entry.split(':')) {
        let group = curve.parse::<KeyExchangeGroup>().map_err(GenericError::from_msg)?;
        if !parsed.contains(&group) {
            parsed.push(group);
        }
    }
    Ok(parsed)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum KeyExchangeGroup {
    X25519MLKEM768,
    SecP256r1MLKEM768,
    X25519,
    #[serde(rename = "P-256", alias = "prime256v1", alias = "secp256r1")]
    P256,
    #[serde(rename = "P-384", alias = "secp384r1")]
    P384,
}

impl FromStr for KeyExchangeGroup {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "X25519MLKEM768" => Ok(Self::X25519MLKEM768),
            "SecP256r1MLKEM768" => Ok(Self::SecP256r1MLKEM768),
            "X25519" => Ok(Self::X25519),
            "P-256" | "prime256v1" | "secp256r1" => Ok(Self::P256),
            "P-384" | "secp384r1" => Ok(Self::P384),
            other => Err(format!("unsupported key exchange group \"{other}\"")),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TlsVersion {
    TLSv1_2,
    TLSv1_3,
}

impl TlsParameters {
    pub fn supported_version(&self) -> &'static [TlsVersion] {
        match (self.minimum_protocol_version, self.maximum_protocol_version) {
            (Some(TlsVersion::TLSv1_2) | None, Some(TlsVersion::TLSv1_2)) => &[TlsVersion::TLSv1_2],
            (Some(TlsVersion::TLSv1_2), _) => &[TlsVersion::TLSv1_2, TlsVersion::TLSv1_3],
            _ => &[TlsVersion::TLSv1_3],
        }
    }

    fn validate(&self) -> Result<(), GenericError> {
        if matches!(
            (self.minimum_protocol_version, self.maximum_protocol_version),
            (Some(TlsVersion::TLSv1_3), Some(TlsVersion::TLSv1_2))
        ) {
            return Err(GenericError::from_msg("minimum TLS version is newer than maximum TLS version"));
        }
        if self.maximum_protocol_version == Some(TlsVersion::TLSv1_2)
            && !self.ecdh_curves.is_empty()
            && self
                .ecdh_curves
                .iter()
                .all(|g| matches!(g, KeyExchangeGroup::X25519MLKEM768 | KeyExchangeGroup::SecP256r1MLKEM768))
        {
            return Err(GenericError::from_msg("post-quantum key exchange groups require TLS 1.3"));
        }
        Ok(())
    }
}

pub struct SdsConfig {
    pub name: SmolStr,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Secrets {
    #[serde(rename = "tls_certificates_sds")]
    SdsConfig(Vec<SmolStr>),
    #[serde(rename = "tls_certificates")]
    Certificates(Vec<TlsCertificate>),
}

impl Secrets {
    pub fn len(&self) -> usize {
        match self {
            Self::Certificates(v) => v.len(),
            Self::SdsConfig(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl From<Vec<SdsConfig>> for Secrets {
    fn from(value: Vec<SdsConfig>) -> Self {
        Self::SdsConfig(value.into_iter().map(|x| x.name).collect())
    }
}

impl From<Vec<TlsCertificate>> for Secrets {
    fn from(value: Vec<TlsCertificate>) -> Self {
        Self::Certificates(value)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CommonTlsValidationContext {
    #[serde(rename = "validation_context_sds")]
    SdsConfig(SmolStr),
    ValidationContext(ValidationContext),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum UpstreamTransportSocketConfig {
    Tls(cluster::TlsConfig),
    ProxyProtocol(UpstreamProxyProtocolConfig),
    RawBuffer,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpstreamProxyProtocolConfig {
    pub version: ProxyProtocolVersion,
    pub pass_through_tlvs: Option<ProxyProtocolPassThroughTlvs>,
    pub added_tlvs: Vec<TlvEntry>,
    pub inner_tls_config: Option<cluster::TlsConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProxyProtocolPassThroughTlvs {
    pub match_type: PassTlvMatchType,
    pub tlv_types: Vec<TlvType>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum PassTlvMatchType {
    #[default]
    IncludeAll,
    Include,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TlvEntry {
    pub tlv_type: TlvType,
    pub value: Vec<u8>,
}

#[cfg(feature = "envoy-conversions")]
pub(crate) use envoy_conversions::*;
#[cfg(feature = "envoy-conversions")]
mod envoy_conversions {
    #![allow(deprecated)]
    use super::{
        BindDevice, CommonTlsContext, CommonTlsValidationContext, PassTlvMatchType, ProxyProtocolPassThroughTlvs,
        SdsConfig, Secrets, TlsCertificate, TlsParameters, TlsVersion, TlvEntry, UpstreamProxyProtocolConfig,
        parse_ecdh_curves,
    };
    use crate::config::{cluster, common::*};
    use arion_data_plane_api::envoy_data_plane_api::{
        envoy::{
            config::core::v3::{
                ProxyProtocolConfig as EnvoyProxyProtocolConfig, ProxyProtocolPassThroughTlVs as EnvoyPassTlvs,
                SocketOption as EnvoySocketOption, TlvEntry as EnvoyTlvEntry,
                socket_option::Value as EnvoySocketOptionValue,
            },
            extensions::transport_sockets::{
                proxy_protocol::v3::ProxyProtocolUpstreamTransport as EnvoyProxyProtocolUpstreamTransport,
                raw_buffer::v3::RawBuffer as EnvoyRawBuffer,
                tls::v3::{
                    CommonTlsContext as EnvoyCommonTlsContext, DownstreamTlsContext as EnvoyDownstreamTlsContext,
                    SdsSecretConfig as EnvoySdsSecretConfig, TlsParameters as EnvoyTlsParameters,
                    UpstreamTlsContext as EnvoyUpstreamTlsContext,
                    common_tls_context::ValidationContextType as EnvoyValidationContextType,
                    tls_parameters::TlsProtocol as EnvoyTlsProtocol,
                },
            },
        },
        google::protobuf::Any,
        prost::Message,
    };
    use smol_str::SmolStr;

    impl BindDevice {
        const fn socket_option() -> (i64, i64) {
            (1, 25)
        }
    }

    impl TryFrom<EnvoySocketOption> for BindDevice {
        type Error = GenericError;
        fn try_from(value: EnvoySocketOption) -> Result<Self, Self::Error> {
            let EnvoySocketOption { description, level, name, state, value, r#type, ip_version } = value;
            unsupported_field!(state, r#type, ip_version)?;
            // this field is
            // > An optional name to give this socket option for debugging, etc.
            // > Uniqueness is not required and no special meaning is assumed.
            // so while we don't use it, there should be no harm in allowing it.
            let _ = description;
            if (level, name) == BindDevice::socket_option() {
                // max interface name w/NULL (see net/if.h)

                match required!(value)? {
                    EnvoySocketOptionValue::BufValue(name) => name.try_into(),
                    EnvoySocketOptionValue::IntValue(_) => Err(GenericError::unsupported_variant("IntValue")),
                }
                .with_node("value")
            } else {
                Err(GenericError::from_msg(format!(
                    "unsupported level/name pair \"({level}, {name})\". Only BindDevice \"{:?}\" is supported.",
                    Self::socket_option()
                )))
            }
        }
    }

    fn parse_tls_protocol(value: i32) -> Result<Option<TlsVersion>, GenericError> {
        match EnvoyTlsProtocol::from_i32(value) {
            Some(EnvoyTlsProtocol::TlsAuto) => Ok(None),
            Some(EnvoyTlsProtocol::TlSv12) => Ok(Some(TlsVersion::TLSv1_2)),
            Some(EnvoyTlsProtocol::TlSv13) => Ok(Some(TlsVersion::TLSv1_3)),
            Some(EnvoyTlsProtocol::TlSv10 | EnvoyTlsProtocol::TlSv11) => {
                Err(GenericError::from_msg("TLS 1.2 is the minimum supported version"))
            },
            None => Err(GenericError::unsupported_variant(format!("[unknown tls protocol variant {value}]"))),
        }
    }

    impl TryFrom<EnvoyTlsParameters> for TlsParameters {
        type Error = GenericError;
        fn try_from(value: EnvoyTlsParameters) -> Result<Self, Self::Error> {
            let EnvoyTlsParameters {
                tls_minimum_protocol_version,
                tls_maximum_protocol_version,
                cipher_suites,
                ecdh_curves,
                signature_algorithms,
                compliance_policies,
            } = value;
            unsupported_field!(
                // tls_minimum_protocol_version,
                // tls_maximum_protocol_version,
                cipher_suites,
                // ecdh_curves,
                signature_algorithms,
                compliance_policies
            )?;

            let params = Self {
                minimum_protocol_version: parse_tls_protocol(tls_minimum_protocol_version)
                    .with_node("tls_minimum_protocol_version")?,
                maximum_protocol_version: parse_tls_protocol(tls_maximum_protocol_version)
                    .with_node("tls_maximum_protocol_version")?,
                ecdh_curves: parse_ecdh_curves(&ecdh_curves).with_node("ecdh_curves")?,
            };
            params.validate()?;
            Ok(params)
        }
    }

    impl TryFrom<EnvoyCommonTlsContext> for CommonTlsContext {
        type Error = GenericError;
        fn try_from(value: EnvoyCommonTlsContext) -> Result<Self, Self::Error> {
            let EnvoyCommonTlsContext {
                tls_params,
                tls_certificates,
                tls_certificate_sds_secret_configs,
                tls_certificate_provider_instance,
                tls_certificate_certificate_provider,
                tls_certificate_certificate_provider_instance,
                alpn_protocols,
                custom_handshaker,
                key_log,
                validation_context_type,
                custom_tls_certificate_selector,
            } = value;
            unsupported_field!(
                // tls_params,
                // tls_certificates,
                // tls_certificate_sds_secret_configs,
                tls_certificate_provider_instance,
                tls_certificate_certificate_provider,
                tls_certificate_certificate_provider_instance,
                alpn_protocols,
                custom_handshaker,
                key_log, // validation_context_type
                custom_tls_certificate_selector
            )?;
            let parameters = tls_params.map(TlsParameters::try_from).transpose()?.unwrap_or_default();
            let certificates: Vec<TlsCertificate> = convert_vec!(tls_certificates)?;
            let tls_certificate_sds_secret_configs: Vec<SdsConfig> = convert_vec!(tls_certificate_sds_secret_configs)?;
            let secrets = match (tls_certificate_sds_secret_configs.len(), certificates.len()) {
                (0, 0) => Secrets::Certificates(Vec::new()),
                (_, 0) => Secrets::from(tls_certificate_sds_secret_configs),
                (0, _) => Secrets::from(certificates),
                (_, _) => {
                    return Err(GenericError::from_msg(
                        "Only one of tls_certificates OR tls_certificate_sds_secret_configs may be set",
                    ));
                },
            };
            let validation_context = validation_context_type.map(CommonTlsValidationContext::try_from).transpose()?;
            Ok(Self { parameters, secrets, validation_context })
        }
    }
    impl TryFrom<EnvoySdsSecretConfig> for SdsConfig {
        type Error = GenericError;
        fn try_from(value: EnvoySdsSecretConfig) -> Result<Self, Self::Error> {
            let EnvoySdsSecretConfig { name, sds_config } = value;
            let name: String = required!(name)?;
            unsupported_field!(sds_config).with_name(name.clone())?;
            Ok(Self { name: SmolStr::from(name) })
        }
    }

    impl TryFrom<EnvoyValidationContextType> for CommonTlsValidationContext {
        type Error = GenericError;
        fn try_from(value: EnvoyValidationContextType) -> Result<Self, Self::Error> {
            match value {
                EnvoyValidationContextType::ValidationContext(cert_validation_ctx) => {
                    cert_validation_ctx.try_into().map(Self::ValidationContext)
                },
                EnvoyValidationContextType::ValidationContextSdsSecretConfig(x) => {
                    SdsConfig::try_from(x).map(|sds| Self::SdsConfig(sds.name))
                },
                EnvoyValidationContextType::CombinedValidationContext(_) => {
                    Err(GenericError::unsupported_variant("CombinedValidationContext"))
                },
                EnvoyValidationContextType::ValidationContextCertificateProvider(_) => {
                    Err(GenericError::unsupported_variant("ValidationContextCertificateProvider"))
                },
                EnvoyValidationContextType::ValidationContextCertificateProviderInstance(_) => {
                    Err(GenericError::unsupported_variant("ValidationContextCertificateProviderInstance"))
                },
            }
        }
    }

    #[allow(clippy::large_enum_variant)]
    pub(crate) enum SupportedEnvoyTransportSocket {
        DownstreamTlsContext(EnvoyDownstreamTlsContext),
        UpstreamTlsContext(EnvoyUpstreamTlsContext),
        ProxyProtocolUpstreamTransport(EnvoyProxyProtocolUpstreamTransport),
        RawBuffer(EnvoyRawBuffer),
    }

    impl TryFrom<Any> for SupportedEnvoyTransportSocket {
        type Error = GenericError;
        fn try_from(typed_config: Any) -> Result<Self, Self::Error> {
            match typed_config.type_url.as_str() {
                "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext" => {
                    EnvoyDownstreamTlsContext::decode(typed_config.value.as_slice())
                        .map(SupportedEnvoyTransportSocket::DownstreamTlsContext)
                        .map_err(|e| {
                            GenericError::from_msg_with_cause(
                                format!("failed to parse protobuf for \"{}\"", typed_config.type_url),
                                e,
                            )
                        })
                },
                "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext" => {
                    EnvoyUpstreamTlsContext::decode(typed_config.value.as_slice())
                        .map(SupportedEnvoyTransportSocket::UpstreamTlsContext)
                        .map_err(|e| {
                            GenericError::from_msg_with_cause(
                                format!("failed to parse protobuf for \"{}\"", typed_config.type_url),
                                e,
                            )
                        })
                },
                "type.googleapis.com/envoy.extensions.transport_sockets.proxy_protocol.v3.ProxyProtocolUpstreamTransport" => {
                    EnvoyProxyProtocolUpstreamTransport::decode(typed_config.value.as_slice())
                        .map(SupportedEnvoyTransportSocket::ProxyProtocolUpstreamTransport)
                        .map_err(|e| {
                            GenericError::from_msg_with_cause(
                                format!("failed to parse protobuf for \"{}\"", typed_config.type_url),
                                e,
                            )
                        })
                },
                "type.googleapis.com/envoy.extensions.transport_sockets.raw_buffer.v3.RawBuffer" => {
                    EnvoyRawBuffer::decode(typed_config.value.as_slice())
                        .map(SupportedEnvoyTransportSocket::RawBuffer)
                        .map_err(|e| {
                            GenericError::from_msg_with_cause(
                                format!("failed to parse protobuf for \"{}\"", typed_config.type_url),
                                e,
                            )
                        })
                },
                s => Err(GenericError::unsupported_variant(s.to_owned())),
            }
        }
    }

    impl TryFrom<EnvoyProxyProtocolUpstreamTransport> for UpstreamProxyProtocolConfig {
        type Error = GenericError;
        fn try_from(envoy: EnvoyProxyProtocolUpstreamTransport) -> Result<Self, Self::Error> {
            let EnvoyProxyProtocolUpstreamTransport {
                config,
                transport_socket,
                allow_unspecified_address,
                tlv_as_pool_key,
            } = envoy;
            unsupported_field!(allow_unspecified_address, tlv_as_pool_key)?;

            let config = required!(config)?;
            let EnvoyProxyProtocolConfig { version, pass_through_tlvs, added_tlvs } = config;
            let version = match version {
                0 => ProxyProtocolVersion::V1,
                1 => ProxyProtocolVersion::V2,
                _ => return Err(GenericError::unsupported_variant(format!("proxy protocol version {version}"))),
            };
            let pass_through_tlvs = pass_through_tlvs.map(ProxyProtocolPassThroughTlvs::try_from).transpose()?;
            let added_tlvs: Vec<TlvEntry> = convert_vec!(added_tlvs)?;

            let inner_tls_config = if let Some(ts) = transport_socket {
                let config_type = ts.config_type.ok_or(GenericError::MissingField("config_type"))?;
                match config_type {
                    arion_data_plane_api::envoy_data_plane_api::envoy::config::core::v3::transport_socket::ConfigType::TypedConfig(any) => {
                        match SupportedEnvoyTransportSocket::try_from(any)? {
                            SupportedEnvoyTransportSocket::UpstreamTlsContext(tls) => {
                                Some(cluster::TlsConfig::try_from(tls)?)
                            },
                            SupportedEnvoyTransportSocket::RawBuffer(_) => None,
                            _ => {
                                return Err(GenericError::unsupported_variant(
                                    "Only TLS or RawBuffer transport sockets are supported as the inner transport_socket",
                                ));
                            },
                        }
                    },
                }
            } else {
                None
            };

            Ok(Self { version, pass_through_tlvs, added_tlvs, inner_tls_config })
        }
    }

    impl TryFrom<EnvoyPassTlvs> for ProxyProtocolPassThroughTlvs {
        type Error = GenericError;
        #[allow(clippy::cast_possible_truncation)]
        fn try_from(envoy: EnvoyPassTlvs) -> Result<Self, Self::Error> {
            let EnvoyPassTlvs { match_type, tlv_type } = envoy;
            let match_type = match match_type {
                0 => PassTlvMatchType::IncludeAll,
                1 => PassTlvMatchType::Include,
                _ => return Err(GenericError::unsupported_variant(format!("pass tlv match type {match_type}"))),
            };
            let tlv_types = tlv_type
                .into_iter()
                .map(|t| {
                    if t > 255 {
                        Err(GenericError::from_msg(format!("TLV type {t} is out of range (0-255)")))
                    } else {
                        Ok(TlvType::from(t as u8))
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Self { match_type, tlv_types })
        }
    }

    impl TryFrom<EnvoyTlvEntry> for TlvEntry {
        type Error = GenericError;
        #[allow(clippy::cast_possible_truncation)]
        fn try_from(envoy: EnvoyTlvEntry) -> Result<Self, Self::Error> {
            let EnvoyTlvEntry { r#type, value, format_string } = envoy;
            unsupported_field!(format_string)?;
            if r#type > 255 {
                return Err(GenericError::from_msg(format!("TLV type {type} is out of range (0-255)")));
            }
            Ok(Self { tlv_type: TlvType::from(r#type as u8), value })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyExchangeGroup, TlsParameters, TlsVersion};

    #[test]
    fn native_tls_parameters_validates_versions_and_ecdh_curves() {
        let defaults: TlsParameters = serde_yaml::from_str("{}").unwrap();
        assert_eq!(defaults.supported_version(), &[TlsVersion::TLSv1_3]);

        let max_only_12: TlsParameters = serde_yaml::from_str("maximum_protocol_version: TLSv1_2").unwrap();
        assert_eq!(max_only_12.supported_version(), &[TlsVersion::TLSv1_2]);

        let with_groups: TlsParameters =
            serde_yaml::from_str("ecdh_curves: [X25519MLKEM768:X25519, P-256, prime256v1]").unwrap();
        assert_eq!(
            with_groups.ecdh_curves,
            vec![KeyExchangeGroup::X25519MLKEM768, KeyExchangeGroup::X25519, KeyExchangeGroup::P256]
        );

        serde_yaml::from_str::<TlsParameters>("minimum_protocol_version: TLSv1_3\nmaximum_protocol_version: TLSv1_2")
            .unwrap_err();
        serde_yaml::from_str::<TlsParameters>("maximum_protocol_version: TLSv1_2\necdh_curves: [X25519MLKEM768]")
            .unwrap_err();
        serde_yaml::from_str::<TlsParameters>("ecdh_curves: [unknown]").unwrap_err();
    }

    #[cfg(feature = "envoy-conversions")]
    #[test]
    fn envoy_tls_parameters_handles_auto_max_only_and_ecdh_curves() {
        use arion_data_plane_api::envoy_data_plane_api::envoy::extensions::transport_sockets::tls::v3::{
            TlsParameters as EnvoyTlsParameters, tls_parameters::TlsProtocol as EnvoyTlsProtocol,
        };

        let auto = TlsParameters::try_from(EnvoyTlsParameters::default()).unwrap();
        assert_eq!(auto.supported_version(), &[TlsVersion::TLSv1_3]);

        let max_only_12 = TlsParameters::try_from(EnvoyTlsParameters {
            tls_maximum_protocol_version: EnvoyTlsProtocol::TlSv12 as i32,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(max_only_12.supported_version(), &[TlsVersion::TLSv1_2]);

        TlsParameters::try_from(EnvoyTlsParameters {
            tls_minimum_protocol_version: EnvoyTlsProtocol::TlSv13 as i32,
            tls_maximum_protocol_version: EnvoyTlsProtocol::TlSv12 as i32,
            ..Default::default()
        })
        .unwrap_err();

        let curves = TlsParameters::try_from(EnvoyTlsParameters {
            ecdh_curves: vec!["X25519MLKEM768:X25519".into(), "P-384".into(), "secp384r1".into()],
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            curves.ecdh_curves,
            vec![KeyExchangeGroup::X25519MLKEM768, KeyExchangeGroup::X25519, KeyExchangeGroup::P384]
        );

        TlsParameters::try_from(EnvoyTlsParameters {
            tls_maximum_protocol_version: EnvoyTlsProtocol::TlSv12 as i32,
            ecdh_curves: vec!["X25519MLKEM768".into()],
            ..Default::default()
        })
        .unwrap_err();

        TlsParameters::try_from(EnvoyTlsParameters { ecdh_curves: vec!["unknown".into()], ..Default::default() })
            .unwrap_err();
    }
}
