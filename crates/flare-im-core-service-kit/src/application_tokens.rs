//! Local verification of end-user tokens signed with per-application Ed25519 keys.
//!
//! An identity service that issues its own end-user tokens publishes each application's public
//! keys; the deployment hands them to Core, and the gateways verify those tokens without calling
//! anyone. The key document, inline in the section's `application_tokens.keys` secret or in the file named by
//! `application_tokens.keys_file` (re-read every few seconds, so rotation needs no restart):
//!
//! ```json
//! {
//!   "issuer": "<iss>",
//!   "audience": "<aud>",
//!   "token_use": "<optional token_use claim>",
//!   "applications": {
//!     "<app_id>": { "keys": [ { "kty": "OKP", "crv": "Ed25519", "kid": "<kid>", "x": "<base64url>" } ] }
//!   }
//! }
//! ```
//!
//! A token is accepted when its header is `alg=EdDSA` with a `kid` (no `jku`/`jwk`/`x5u`), its
//! `app_id` names an application whose key set holds that `kid`, the signature verifies, and
//! `iss`, `aud`, `token_use` (when configured), `sub` and `exp` hold. A key the validator does not
//! hold makes it re-read the file once before refusing (rate limited), so a token of a just
//! exported generation verifies on its first use. An optional `sid` (a UUID)
//! becomes the connection's identity session, which `AuthRevocationService` revokes. Tokens this
//! layer does not know are `InvalidToken`, so a chain falls through to its next layer.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::{Signature, VerifyingKey};
use flare_im_server_runtime::error::{FlareError, Result};
use flare_im_server_runtime::{
    AuthError, AuthenticatedPrincipal, TokenValidationRequest, TokenValidator,
    auth::ChainedTokenValidator,
};
use serde::Deserialize;

/// Gateway section `application_tokens`: the key document inline (secret reference) or a file
/// re-read every few seconds; at most one of them. Neither: application tokens are not verified locally.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplicationTokenKeys {
    #[serde(default)]
    pub keys: Option<flare_im_server_runtime_config::Secret>,
    #[serde(default)]
    pub keys_file: Option<PathBuf>,
}

impl flare_im_server_runtime_config::Validate for ApplicationTokenKeys {
    fn validate(
        &self,
        _cx: &flare_im_server_runtime_config::ValidateContext<'_>,
        out: &mut flare_im_server_runtime_config::Problems,
    ) {
        if self.keys.is_some() && self.keys_file.is_some() {
            out.push("keys_file", "set one of keys and keys_file");
        }
    }
}
const MAX_TOKEN_BYTES: usize = 4096;
const MAX_DOCUMENT_BYTES: u64 = 1024 * 1024;
const RELOAD_EVERY: Duration = Duration::from_secs(5);
/// A token naming an application key this process does not hold re-reads the file at once (an
/// application's first token is exported just before it is handed out), at most this often, so
/// unknown tokens cannot turn into a stream of file reads.
const RELOAD_ON_MISS_GAP: Duration = Duration::from_millis(250);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    issuer: String,
    audience: String,
    #[serde(default)]
    token_use: Option<String>,
    applications: HashMap<String, Application>,
}

#[derive(Deserialize)]
struct Application {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    kty: String,
    crv: String,
    kid: String,
    x: String,
}

/// The parsed key document: `(app_id, kid)` to key.
struct KeySets {
    issuer: String,
    audience: String,
    token_use: Option<String>,
    keys: HashMap<(String, String), VerifyingKey>,
}

impl KeySets {
    fn parse(raw: &str) -> Result<Self> {
        let document: Document = serde_json::from_str(raw)
            .map_err(|_| keys_error("application token keys do not parse"))?;
        if document.issuer.trim().is_empty() || document.audience.trim().is_empty() {
            return Err(keys_error(
                "application token keys need issuer and audience",
            ));
        }
        let mut keys = HashMap::new();
        for (app, application) in document.applications {
            for jwk in application.keys {
                if jwk.kty != "OKP" || jwk.crv != "Ed25519" || jwk.kid.is_empty() {
                    return Err(keys_error(
                        "application token keys hold Ed25519 OKP keys with a kid only",
                    ));
                }
                let bytes: [u8; 32] = URL_SAFE_NO_PAD
                    .decode(&jwk.x)
                    .ok()
                    .and_then(|x| x.try_into().ok())
                    .ok_or_else(|| keys_error("application key x must be 32 base64url bytes"))?;
                let key =
                    VerifyingKey::from_bytes(&bytes).map_err(|_| keys_error("application key"))?;
                if keys.insert((app.clone(), jwk.kid), key).is_some() {
                    return Err(keys_error("duplicate application key id"));
                }
            }
        }
        Ok(Self {
            issuer: document.issuer,
            audience: document.audience,
            token_use: document.token_use,
            keys,
        })
    }
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: Option<String>,
    jku: Option<serde_json::Value>,
    jwk: Option<serde_json::Value>,
    x5u: Option<serde_json::Value>,
    crit: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: serde_json::Value,
    sub: String,
    app_id: String,
    exp: i64,
    #[serde(default)]
    iat: Option<i64>,
    #[serde(default)]
    device_id: Option<String>,
    #[serde(default)]
    sid: Option<String>,
    #[serde(default)]
    token_use: Option<String>,
}

fn keys_error(why: &str) -> FlareError {
    FlareError::system(why.to_string())
}

fn invalid(why: &str) -> AuthError {
    AuthError::InvalidToken(format!("application token: {why}"))
}

fn decode<T: serde::de::DeserializeOwned>(part: &str) -> std::result::Result<T, AuthError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(part)
        .map_err(|_| invalid("encoding"))?;
    serde_json::from_slice(&bytes).map_err(|_| invalid("encoding"))
}

/// Verifies application end-user tokens against the current key document.
#[derive(Clone)]
pub struct ApplicationTokenValidator {
    keys: Arc<RwLock<Arc<KeySets>>>,
    /// The document's file, when it comes from one.
    file: Option<Arc<KeyFile>>,
}

/// The key document's file: the raw text last applied and when it was last read.
struct KeyFile {
    path: PathBuf,
    state: Mutex<(String, Option<Instant>)>,
}

impl KeyFile {
    /// Reads the file and applies a changed document; `min_gap` skips the read when the last one
    /// was more recent. Returns whether new keys were applied. A document that no longer parses
    /// keeps the last one.
    fn reload(&self, live: &RwLock<Arc<KeySets>>, min_gap: Duration) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.1.is_some_and(|at| at.elapsed() < min_gap) {
            return false;
        }
        state.1 = Some(Instant::now());
        match read_document(&self.path) {
            Ok(raw) if raw == state.0 => false,
            Ok(raw) => match KeySets::parse(&raw) {
                Ok(keys) => {
                    *live.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(keys);
                    state.0 = raw;
                    true
                }
                Err(_) => {
                    tracing::warn!("application token keys reload rejected");
                    false
                }
            },
            Err(_) => {
                tracing::warn!("application token keys file unreadable");
                false
            }
        }
    }
}

impl ApplicationTokenValidator {
    pub fn from_document(raw: &str) -> Result<Self> {
        Ok(Self {
            keys: Arc::new(RwLock::new(Arc::new(KeySets::parse(raw)?))),
            file: None,
        })
    }

    /// From the section; `None` when neither is set. A file is re-read every few seconds on the
    /// current Tokio runtime; a document that no longer parses keeps the last one.
    pub fn from_settings(settings: &ApplicationTokenKeys) -> Result<Option<Self>> {
        match (&settings.keys, &settings.keys_file) {
            (None, None) => Ok(None),
            (Some(raw), None) => Self::from_document(raw.expose()).map(Some),
            (None, Some(path)) => {
                let validator = Self::from_file(path.clone())?;
                let (live, file) = (validator.keys.clone(), validator.file.clone());
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(RELOAD_EVERY).await;
                        if let Some(file) = &file {
                            file.reload(&live, Duration::ZERO);
                        }
                    }
                });
                Ok(Some(validator))
            }
            (Some(_), Some(_)) => Err(keys_error("set one of keys and keys_file")),
        }
    }

    /// The document in `path`, re-read on demand when a token names a key it does not hold.
    fn from_file(path: PathBuf) -> Result<Self> {
        let raw = read_document(&path)?;
        let mut validator = Self::from_document(&raw)?;
        validator.file = Some(Arc::new(KeyFile {
            path,
            state: Mutex::new((raw, Some(Instant::now()))),
        }));
        Ok(validator)
    }

    /// The key of `(app, kid)`, re-reading the file once when it is not held yet.
    fn key(&self, app: &str, kid: &str) -> Option<(Arc<KeySets>, VerifyingKey)> {
        let lookup = || {
            let keys = self.keys.read().unwrap_or_else(|e| e.into_inner()).clone();
            let key = *keys.keys.get(&(app.to_owned(), kid.to_owned()))?;
            Some((keys, key))
        };
        lookup().or_else(|| {
            self.file
                .as_ref()
                .is_some_and(|file| file.reload(&self.keys, RELOAD_ON_MISS_GAP))
                .then(lookup)
                .flatten()
        })
    }

    fn verify(
        &self,
        token: &str,
        now: i64,
    ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
        if token.len() > MAX_TOKEN_BYTES {
            return Err(invalid("too long"));
        }
        let mut parts = token.split('.');
        let (Some(header), Some(payload), Some(signature), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(invalid("not a JWS"));
        };
        let head: Header = decode(header)?;
        if head.alg != "EdDSA"
            || head.jku.is_some()
            || head.jwk.is_some()
            || head.x5u.is_some()
            || head.crit.is_some()
        {
            return Err(invalid("header"));
        }
        let kid = head.kid.ok_or_else(|| invalid("kid"))?;
        // The payload names the application; only its own keys may verify it.
        let claims: Claims = decode(payload)?;
        let (keys, key) = self
            .key(&claims.app_id, &kid)
            .ok_or_else(|| invalid("unknown application key"))?;
        let signature: [u8; 64] = URL_SAFE_NO_PAD
            .decode(signature)
            .ok()
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| invalid("signature"))?;
        key.verify_strict(
            format!("{header}.{payload}").as_bytes(),
            &Signature::from_bytes(&signature),
        )
        .map_err(|_| invalid("signature"))?;
        let audience_ok = match &claims.aud {
            serde_json::Value::String(aud) => *aud == keys.audience,
            serde_json::Value::Array(auds) => auds.iter().any(|aud| *aud == *keys.audience),
            _ => false,
        };
        if claims.iss != keys.issuer
            || !audience_ok
            || keys
                .token_use
                .as_ref()
                .is_some_and(|expected| claims.token_use.as_ref() != Some(expected))
            || claims.sub.trim().is_empty()
            || claims.iat.is_some_and(|iat| iat > now + 60)
            || claims
                .sid
                .as_deref()
                .is_some_and(|sid| uuid::Uuid::parse_str(sid).is_err())
        {
            return Err(AuthError::Forbidden(
                "application token claims rejected".into(),
            ));
        }
        if claims.exp <= now {
            return Err(AuthError::expired_token("application token expired"));
        }
        // A session id binds the connection to a revocable identity session (the gateway requires
        // one whenever an issuer is named).
        let metadata = claims
            .sid
            .map(|sid| {
                HashMap::from([
                    ("identity_issuer".to_string(), claims.iss),
                    ("identity_session_id".to_string(), sid),
                ])
            })
            .unwrap_or_default();
        Ok(AuthenticatedPrincipal {
            user_id: claims.sub,
            app_id: Some(claims.app_id),
            device_id: claims.device_id.filter(|id| !id.is_empty()),
            expires_at: Some(claims.exp),
            scopes: Vec::new(),
            metadata,
        })
    }
}

fn read_document(path: &std::path::Path) -> Result<String> {
    use std::io::Read;
    let mut raw = String::new();
    std::fs::File::open(path)
        .map_err(|_| keys_error("application token keys file unreadable"))?
        .take(MAX_DOCUMENT_BYTES + 1)
        .read_to_string(&mut raw)
        .map_err(|_| keys_error("application token keys file unreadable"))?;
    if raw.len() as u64 > MAX_DOCUMENT_BYTES {
        return Err(keys_error("application token keys file exceeds 1 MiB"));
    }
    Ok(raw)
}

#[async_trait]
impl TokenValidator for ApplicationTokenValidator {
    async fn validate(
        &self,
        request: TokenValidationRequest,
    ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
        self.verify(&request.token, chrono_now())
    }
}

fn chrono_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default()
}

/// `base` with application keys in front when the section configures them.
pub fn with_application_keys(
    base: Arc<dyn TokenValidator>,
    settings: &ApplicationTokenKeys,
) -> Result<Arc<dyn TokenValidator>> {
    Ok(match ApplicationTokenValidator::from_settings(settings)? {
        Some(keys) => {
            tracing::info!("application token keys configured: end-user tokens verify locally");
            Arc::new(ChainedTokenValidator::new(vec![Arc::new(keys), base]))
        }
        None => base,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    const SID: &str = "4f8a1c2e-0b6d-4c3a-9e57-1d2b3c4d5e6f";

    fn document(key: &SigningKey) -> String {
        serde_json::json!({
            "issuer": "identity",
            "audience": "connect",
            "token_use": "connect",
            "applications": {"app-a": {"keys": [{
                "kty": "OKP", "crv": "Ed25519", "kid": "app-v1",
                "x": URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes()),
            }]}},
        })
        .to_string()
    }

    fn token(key: &SigningKey, kid: &str, claims: serde_json::Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(format!(r#"{{"alg":"EdDSA","kid":"{kid}"}}"#));
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
        let signature = key.sign(format!("{header}.{payload}").as_bytes());
        format!(
            "{header}.{payload}.{}",
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        )
    }

    fn claims(app: &str, exp: i64) -> serde_json::Value {
        serde_json::json!({
            "iss": "identity", "aud": "connect", "sub": "u1", "app_id": app,
            "device_id": "d1", "sid": SID, "token_use": "connect",
            "iat": 1_000, "exp": exp,
        })
    }

    #[test]
    fn a_token_signed_with_its_application_key_is_accepted() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let validator = ApplicationTokenValidator::from_document(&document(&key)).unwrap();
        let principal = validator
            .verify(&token(&key, "app-v1", claims("app-a", 2_000)), 1_500)
            .unwrap();
        assert_eq!(principal.user_id, "u1");
        assert_eq!(principal.app_id.as_deref(), Some("app-a"));
        assert_eq!(principal.device_id.as_deref(), Some("d1"));
        assert_eq!(
            principal
                .metadata
                .get("identity_session_id")
                .map(String::as_str),
            Some(SID)
        );
        assert_eq!(
            principal
                .metadata
                .get("identity_issuer")
                .map(String::as_str),
            Some("identity")
        );
    }

    #[test]
    fn other_keys_applications_claims_and_expiry_are_refused() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let other = SigningKey::from_bytes(&[8; 32]);
        let validator = ApplicationTokenValidator::from_document(&document(&key)).unwrap();
        let unknown = |token: &str| match validator.verify(token, 1_500) {
            Err(AuthError::InvalidToken(why)) => why,
            other => panic!("{:?}", other.map(|p| p.user_id)),
        };
        // Another application, an unknown kid, a foreign signature, not a JWS.
        unknown(&token(&key, "app-v1", claims("app-b", 2_000)));
        unknown(&token(&key, "app-v2", claims("app-a", 2_000)));
        unknown(&token(&other, "app-v1", claims("app-a", 2_000)));
        unknown("not-a-token");
        let mut wrong_aud = claims("app-a", 2_000);
        wrong_aud["aud"] = "client".into();
        assert!(matches!(
            validator.verify(&token(&key, "app-v1", wrong_aud), 1_500),
            Err(AuthError::Forbidden(_))
        ));
        let mut access = claims("app-a", 2_000);
        access["token_use"] = "access".into();
        assert!(matches!(
            validator.verify(&token(&key, "app-v1", access), 1_500),
            Err(AuthError::Forbidden(_))
        ));
        let expired = validator
            .verify(&token(&key, "app-v1", claims("app-a", 1_400)), 1_500)
            .unwrap_err();
        assert!(expired.is_expired_token());
    }

    fn document_for(apps: &[(&str, &SigningKey)]) -> String {
        let applications: serde_json::Map<String, serde_json::Value> = apps
            .iter()
            .map(|(app, key)| {
                let x = URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes());
                let keys = serde_json::json!({"keys": [
                    {"kty": "OKP", "crv": "Ed25519", "kid": "app-v1", "x": x}
                ]});
                ((*app).to_owned(), keys)
            })
            .collect();
        serde_json::json!({
            "issuer": "identity", "audience": "connect", "token_use": "connect",
            "applications": applications,
        })
        .to_string()
    }

    #[test]
    fn a_just_exported_application_verifies_on_its_first_token() {
        let dir = std::env::temp_dir().join(format!("flare-app-keys-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("keys.json");
        let (a, b, c) = (
            SigningKey::from_bytes(&[7; 32]),
            SigningKey::from_bytes(&[8; 32]),
            SigningKey::from_bytes(&[9; 32]),
        );
        std::fs::write(&path, document_for(&[("app-a", &a)])).unwrap();
        let validator = ApplicationTokenValidator::from_file(path.clone()).unwrap();
        std::thread::sleep(RELOAD_ON_MISS_GAP);
        // The identity service exports app-b just before handing out its first token.
        std::fs::write(&path, document_for(&[("app-a", &a), ("app-b", &b)])).unwrap();
        let first = token(&b, "app-v1", claims("app-b", 2_000));
        assert_eq!(
            validator.verify(&first, 1_500).unwrap().app_id.as_deref(),
            Some("app-b")
        );
        // Within the gap an unknown key is refused without another read; after it, it is read.
        std::fs::write(
            &path,
            document_for(&[("app-a", &a), ("app-b", &b), ("app-c", &c)]),
        )
        .unwrap();
        let third = token(&c, "app-v1", claims("app-c", 2_000));
        assert!(matches!(
            validator.verify(&third, 1_500),
            Err(AuthError::InvalidToken(_))
        ));
        std::thread::sleep(RELOAD_ON_MISS_GAP);
        assert!(validator.verify(&third, 1_500).is_ok());
        // A token of an application that is not exported stays unknown.
        std::thread::sleep(RELOAD_ON_MISS_GAP);
        let stray = token(&c, "app-v1", claims("app-z", 2_000));
        assert!(matches!(
            validator.verify(&stray, 1_500),
            Err(AuthError::InvalidToken(_))
        ));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn malformed_documents_are_refused() {
        for raw in [
            r#"{"issuer":"","audience":"a","applications":{}}"#,
            r#"{"issuer":"i","audience":"a","applications":{"t":{"keys":[{"kty":"RSA","crv":"","kid":"k","x":""}]}}}"#,
            r#"{"issuer":"i","audience":"a","applications":{"t":{"keys":[{"kty":"OKP","crv":"Ed25519","kid":"k","x":"short"}]}}}"#,
        ] {
            assert!(
                ApplicationTokenValidator::from_document(raw).is_err(),
                "{raw}"
            );
        }
    }
}
