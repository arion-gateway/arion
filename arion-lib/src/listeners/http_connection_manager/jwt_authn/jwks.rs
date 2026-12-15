// Copyright 2025-2026 The arion-gateway Authors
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

use std::{collections::HashMap, str::FromStr, time::Instant};

use ahash::RandomState;
use arion_configuration::config::{
    cluster::ClusterSpecifier,
    network_filters::http_connection_manager::http_filters::jwt::{JwtProvider, RemoteJwks},
};
use http::{Method, StatusCode, request};
use http_body_util::BodyExt;
use jsonwebtoken::{Algorithm, AlgorithmFamily, DecodingKey, DecodingKeyKind, Validation, jwk::Jwk};
use tracing::error;
use triomphe::Arc;

use crate::{
    ArionRequestBody,
    clusters::{RoutingContext, RoutingPriority, clusters_manager},
    listeners::http_connection_manager::jwt_authn::{Kid, ValidationKey, error::JwkError},
};

pub fn parse_jwks(
    bytes: &[u8],
    provider: &JwtProvider,
) -> Result<HashMap<Kid, Arc<ValidationKey>, ahash::RandomState>, JwkError> {
    let jwks: serde_json::Value = serde_json::from_slice(bytes)?;
    let mut keys = HashMap::<Kid, Arc<ValidationKey>, ahash::RandomState>::default();
    if let Some(keys_array) = jwks.get("keys").and_then(|v| v.as_array()) {
        for key_value in keys_array {
            let jwk: Jwk = serde_json::from_str(&key_value.to_string())?;
            let kid = Kid(jwk.common.key_id.as_ref().ok_or(JwkError::MissingKeyId)?.into());
            let key_alg = jwk.common.key_algorithm.ok_or(JwkError::NoAlgInJwk)?;
            let alg = Algorithm::from_str(&key_alg.to_string())?;
            let decoding_key = DecodingKey::from_jwk(&jwk)?;
            validate_jwk_key(&decoding_key)?;
            let validation = build_validation(alg, provider);
            keys.insert(kid, Arc::new(ValidationKey { decoding_key, validation }));
        }
    } else {
        return Err(JwkError::MissingKeysArray);
    }

    Ok(keys)
}

pub async fn fetch_remote_jwks(
    remote: &RemoteJwks,
    provider_name: &str,
    provider_config: &JwtProvider,
) -> Result<HashMap<Kid, Arc<ValidationKey>, RandomState>, JwkError> {
    #[cfg(feature = "instrumentation")]
    let clock = quanta::Clock::new();

    let cluster_spec = ClusterSpecifier::Cluster(remote.http_uri.cluster.clone().into());

    let cluster_id = clusters_manager::resolve_cluster(&cluster_spec, None).ok_or(
        JwkError::ClusterResolutionFailed(cluster_spec.name().into())
    ).inspect_err(|err| error!(target: "jwt", "{provider_name}: failed to resolve cluster {} for jwks: {}", remote.http_uri.cluster, err))?;

    let http_service = clusters_manager::get_http_connection(&cluster_id, RoutingContext::None).
                            inspect_err(|err| error!(target: "jwt", "{provider_name}: failed to get http connection for cluster {}: {}", remote.http_uri.cluster, err))?;

    // prepare the request to send...
    let request = request::Builder::new().method(Method::GET).uri(&remote.http_uri.uri).body(ArionRequestBody::default()).
        inspect_err(|err| error!(target: "jwt", "{provider_name}: failed to build request for cluster {}: {}", remote.http_uri.cluster, err))?;

    // get the http channel to send the request
    let channel = http_service.channel();

    let start_time = Instant::now();
    let res = channel
        .send_request(
            request,
            Some(remote.http_uri.timeout),
            remote.retry_policy.as_ref(),
            RoutingPriority::Default,
            None,
            #[cfg(feature = "instrumentation")]
            &clock,
        )
        .await?;

    if res.status() != StatusCode::OK {
        return Err(JwkError::BadStatus(res.status()));
    }

    let mut body = res.into_body();
    body.timeout = Some(remote.http_uri.timeout.saturating_sub(start_time.elapsed()));
    let bytes = body.collect().await?.to_bytes();

    parse_jwks(&bytes, provider_config).inspect_err(|err| {
        error!(target: "jwt", "{provider_name}: failed to parse JWKS. Reason: {}", err);
    })
}

pub fn build_validation(alg: Algorithm, provider: &JwtProvider) -> Validation {
    let mut validation = Validation::new(alg);

    validation.leeway = u64::from(provider.clock_skew_seconds);
    validation.validate_exp = true;
    validation.validate_nbf = true;

    if !provider.issuer.is_empty() {
        validation.required_spec_claims.insert("iss".into());
        validation.set_issuer(std::slice::from_ref(&provider.issuer));
    }

    if provider.audiences.is_empty() {
        validation.validate_aud = false;
    } else {
        validation.required_spec_claims.insert("aud".into());
        validation.set_audience(&provider.audiences);
        validation.validate_aud = true;
    }

    validation
}

const MIN_RSA_MODULUS_BITS: usize = 2048;

fn validate_jwk_key(decoding_key: &DecodingKey) -> Result<(), JwkError> {
    if decoding_key.family() == AlgorithmFamily::Hmac {
        return Err(JwkError::SymmetricKeyNotAllowed);
    }
    if let DecodingKeyKind::RsaModulusExponent { n, .. } = decoding_key.kind() {
        let bits =
            n.iter().position(|&b| b != 0).map_or(0, |idx| (n.len() - idx) * 8 - (n[idx].leading_zeros() as usize));
        if bits < MIN_RSA_MODULUS_BITS {
            return Err(JwkError::WeakRsaKey(bits));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use arion_configuration::config::core::DataSource;
    use arion_configuration::config::network_filters::http_connection_manager::http_filters::jwt::JwksSourceSpecifier;
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    pub(in crate::listeners::http_connection_manager::jwt_authn) fn test_provider(
        issuer: &str,
        jwks: &str,
    ) -> JwtProvider {
        JwtProvider {
            issuer: issuer.into(),
            audiences: vec![],
            subjects: None,
            forward: false,
            from_headers: vec![],
            from_params: vec![],
            from_cookies: vec![],
            forward_payload_header: None,
            pad_forward_payload_header: false,
            payload_in_metadata: None,
            header_in_metadata: None,
            failed_status_in_metadata: None,
            clock_skew_seconds: 0,
            clear_route_cache: false,
            claim_to_headers: vec![],
            jwks_source_specifier: JwksSourceSpecifier::LocalJwks(DataSource::InlineString(jwks.into())),
        }
    }

    #[test]
    fn rejects_symmetric_and_weak_rsa_jwks_and_enables_nbf() {
        let provider = test_provider("", "");
        assert!(build_validation(Algorithm::RS256, &provider).validate_nbf);

        let symmetric_oct = br#"{"keys":[{"kty":"oct","kid":"k1","alg":"HS256","k":"c2VjcmV0"}]}"#;
        assert!(matches!(parse_jwks(symmetric_oct, &provider), Err(JwkError::SymmetricKeyNotAllowed)));

        let mislabeled_oct = br#"{"keys":[{"kty":"oct","kid":"k1","alg":"RS256","k":"c2VjcmV0"}]}"#;
        assert!(matches!(parse_jwks(mislabeled_oct, &provider), Err(JwkError::SymmetricKeyNotAllowed)));

        let bad_b64_rsa = br#"{"keys":[{"kty":"RSA","kid":"k1","alg":"RS256","e":"AQAB","n":"%%%"}]}"#;
        assert!(matches!(parse_jwks(bad_b64_rsa, &provider), Err(JwkError::JsonWebToken(_))));

        let weak_n = URL_SAFE_NO_PAD.encode([0x80_u8; 128]);
        let weak_rsa_jwks =
            format!(r#"{{"keys":[{{"kty":"RSA","kid":"k1","alg":"RS256","e":"AQAB","n":"{weak_n}"}}]}}"#);
        assert!(matches!(parse_jwks(weak_rsa_jwks.as_bytes(), &provider), Err(JwkError::WeakRsaKey(1024))));

        let strong_n = URL_SAFE_NO_PAD.encode([0x80_u8; 256]);
        let strong_rsa_jwks =
            format!(r#"{{"keys":[{{"kty":"RSA","kid":"k1","alg":"RS256","e":"AQAB","n":"{strong_n}"}}]}}"#);
        assert!(parse_jwks(strong_rsa_jwks.as_bytes(), &provider).is_ok());
    }
}
