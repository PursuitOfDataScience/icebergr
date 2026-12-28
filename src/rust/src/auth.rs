//! Signing in to a REST catalog.
//!
//! iceberg-rust exchanges a credential for a token once, when the catalog is opened,
//! and ignores how long that token lives. An hour is common, and after it the server
//! answered 401 to everything: to tables that were already open, and to the commit at
//! the end of a long append, whose files were then deleted. `SignIn` asks for the next
//! token before the last one ends.
//!
//! It is also where the configuration that a server answers with passes through. A
//! server may name another address for itself, and the credential goes there next, so
//! an address that would take it there unencrypted is refused.

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use iceberg::{Error, ErrorKind, Result};
use iceberg_catalog_rest::{
    AUTH_TYPE_NONE, AUTH_TYPE_OAUTH2, AuthManager, AuthSession, HttpClient, HttpRequest,
    REST_CATALOG_PROP_AUDIENCE, REST_CATALOG_PROP_AUTH_TYPE, REST_CATALOG_PROP_CREDENTIAL,
    REST_CATALOG_PROP_OAUTH2_SERVER_URI, REST_CATALOG_PROP_RESOURCE, REST_CATALOG_PROP_SCOPE,
    REST_CATALOG_PROP_TOKEN, REST_CATALOG_PROP_URI,
};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use tokio::sync::Mutex;

use crate::http::cleartext_origin;

/// How long a token is taken to live when the server does not say, and how long
/// before its end the next one is asked for at the earliest.
const FIVE_MINUTES: Duration = Duration::from_secs(300);

/// No token is trusted for longer, whatever the server says.
pub const A_MONTH: Duration = Duration::from_secs(30 * 24 * 3600);

/// A moment, by two clocks. One stands still while the computer sleeps, and somebody
/// can set the other.
#[derive(Debug, Clone, Copy)]
pub struct Moment(Instant, SystemTime);

impl Moment {
    pub fn now() -> Self {
        Moment(Instant::now(), SystemTime::now())
    }

    pub fn after(self, wait: Duration) -> Self {
        Moment(self.0 + wait, self.1 + wait)
    }

    /// The time from this one until `ms` milliseconds after 1970, by the clock of the system.
    pub fn until(self, ms: u64) -> Duration {
        let here = self.1.duration_since(SystemTime::UNIX_EPOCH);
        Duration::from_millis(ms).saturating_sub(here.unwrap_or_default())
    }

    pub fn is_past(self) -> bool {
        Instant::now() >= self.0 || SystemTime::now() >= self.1
    }
}

/// A token that the server issued.
struct Token {
    header: HeaderValue,
    /// When to ask for the next one, while this one still works.
    renew: Moment,
    end: Moment,
}

/// The `Authorization` header for a token.
fn bearer(token: &str) -> Result<HeaderValue> {
    let mut header = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
        Error::new(
            ErrorKind::DataInvalid,
            "the token has characters that an HTTP header cannot hold, such as a line break",
        )
    })?;
    header.set_sensitive(true);
    Ok(header)
}

/// What it takes to ask for a token: OAuth2's client credentials flow.
struct Exchange {
    client: HttpClient,
    endpoint: String,
    headers: HeaderMap,
    form: Vec<(&'static str, String)>,
}

impl Exchange {
    async fn token(&self) -> Result<Token> {
        let asked = Moment::now();
        self.ask(asked).await.map_err(|e| {
            let what = format!("could not get a token from {}", self.endpoint);
            Error::new(e.kind(), what).with_source(e)
        })
    }

    async fn ask(&self, asked: Moment) -> Result<Token> {
        let form = self.form.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let response = self
            .client
            .post_form(&self.endpoint, &self.headers, &form)
            .await?;
        if !response.status().is_success() {
            // errors.rs makes "the server answered 401 ..." of this.
            return Err(Error::new(ErrorKind::Unexpected, "refused")
                .with_context("code", response.status().to_string())
                .with_context("json", String::from_utf8_lossy(response.body())));
        }
        // What is wrong with the answer, and never the answer, which holds the token.
        let wrong = |what: &str| Error::new(ErrorKind::Unexpected, what);
        let answer: serde_json::Value = serde_json::from_slice(response.body())
            .map_err(|_| wrong("the answer is not JSON, so this may not be a token endpoint"))?;
        let token = answer["access_token"]
            .as_str()
            .ok_or_else(|| wrong("the answer has no access_token"))?;
        // Seconds, which some servers send as text.
        let stated = &answer["expires_in"];
        let stated = stated
            .as_f64()
            .or_else(|| stated.as_str()?.trim().parse().ok());
        let life = match stated {
            Some(seconds) => Duration::try_from_secs_f64(seconds.max(0.0)).unwrap_or(A_MONTH),
            None => FIVE_MINUTES,
        }
        .min(A_MONTH);
        Ok(Token {
            header: bearer(token)?,
            renew: asked.after(life.mul_f64(0.9).max(life.saturating_sub(FIVE_MINUTES))),
            end: asked.after(life),
        })
    }
}

/// Where the `Authorization` header of a request comes from.
enum Source {
    /// Nowhere: there is nothing to sign in with, or the user set the header.
    Nothing,
    /// A token of the user's, which nothing can renew.
    Fixed(HeaderValue),
    Exchange(Box<Exchange>),
}

struct Session {
    source: Source,
    token: Arc<Mutex<Option<Token>>>,
}

impl Debug for Session {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session").finish_non_exhaustive()
    }
}

#[async_trait]
impl AuthSession for Session {
    async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
        let header = match &self.source {
            Source::Nothing => return Ok(()),
            Source::Fixed(header) => header.clone(),
            Source::Exchange(exchange) => {
                // Held while asking, so that one answer serves everybody who waits.
                let mut token = self.token.lock().await;
                if token.as_ref().is_none_or(|t| t.renew.is_past()) {
                    match exchange.token().await {
                        Ok(new) => *token = Some(new),
                        // There is time to try again: the old one still works.
                        Err(_) if token.as_ref().is_some_and(|t| !t.end.is_past()) => {}
                        Err(e) => return Err(e),
                    }
                }
                match &*token {
                    Some(token) => token.header.clone(),
                    None => return Ok(()),
                }
            }
        };
        request.headers_mut().insert(AUTHORIZATION, header);
        Ok(())
    }
}

/// How icebergr signs in to one REST catalog.
pub struct SignIn {
    /// The token in use, which outlives the first request for the configuration.
    token: Arc<Mutex<Option<Token>>>,
    /// Whether the user has a credential that must not travel unencrypted.
    guard: bool,
    /// Whether a token is of no use there.
    without_token: bool,
}

impl SignIn {
    pub fn new(guard: bool) -> Self {
        SignIn {
            token: Arc::default(),
            guard,
            without_token: false,
        }
    }

    /// Give no token to a catalog that takes none, though the user has one for another.
    #[cfg(feature = "s3")]
    pub fn without_token(guard: bool) -> Self {
        SignIn {
            without_token: true,
            ..SignIn::new(guard)
        }
    }

    fn session(&self, client: &HttpClient, props: &HashMap<String, String>) -> Result<Session> {
        let get = |key: &str| props.get(key).filter(|v| !v.is_empty());
        let auth_type = get(REST_CATALOG_PROP_AUTH_TYPE).map(|v| v.to_ascii_lowercase());
        let headers = own_headers(props)?;
        let source = match auth_type.as_deref() {
            // The client adds the user's own headers after this one.
            _ if self.without_token || headers.contains_key(AUTHORIZATION) => Source::Nothing,
            Some(AUTH_TYPE_NONE) => Source::Nothing,
            None | Some(AUTH_TYPE_OAUTH2) => {
                if let Some(token) = get(REST_CATALOG_PROP_TOKEN) {
                    Source::Fixed(bearer(token)?)
                } else if let Some(credential) = get(REST_CATALOG_PROP_CREDENTIAL) {
                    let uri =
                        get(REST_CATALOG_PROP_URI).map_or("", |uri| uri.trim_end_matches('/'));
                    let endpoint = get(REST_CATALOG_PROP_OAUTH2_SERVER_URI)
                        .cloned()
                        .unwrap_or_else(|| format!("{uri}/v1/oauth/tokens"));
                    Source::Exchange(Box::new(Exchange {
                        client: client.clone(),
                        endpoint,
                        headers,
                        form: form(credential, get),
                    }))
                } else {
                    Source::Nothing
                }
            }
            Some(other) => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!(
                        "icebergr cannot sign in with {REST_CATALOG_PROP_AUTH_TYPE} = {other:?}, \
                         only with \"{AUTH_TYPE_OAUTH2}\", \"sigv4\" or \"{AUTH_TYPE_NONE}\""
                    ),
                ));
            }
        };
        Ok(Session {
            source,
            token: self.token.clone(),
        })
    }
}

/// The body of a request for a token.
fn form<'a>(
    credential: &str,
    get: impl Fn(&str) -> Option<&'a String>,
) -> Vec<(&'static str, String)> {
    let (id, secret) = match credential.split_once(':') {
        Some((id, secret)) => (Some(id), secret),
        None => (None, credential),
    };
    let mut form = vec![
        ("grant_type", "client_credentials".to_string()),
        ("client_secret", secret.to_string()),
        (
            "scope",
            get(REST_CATALOG_PROP_SCOPE)
                .map_or("catalog", |s| s)
                .to_string(),
        ),
    ];
    form.extend(id.map(|id| ("client_id", id.to_string())));
    for (key, prop) in [
        ("audience", REST_CATALOG_PROP_AUDIENCE),
        ("resource", REST_CATALOG_PROP_RESOURCE),
    ] {
        form.extend(get(prop).map(|value| (key, value.clone())));
    }
    form
}

/// The headers that the user set with `header.*` properties.
fn own_headers(props: &HashMap<String, String>) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    for (key, value) in props {
        let Some(name) = key.strip_prefix("header.") else {
            continue;
        };
        let invalid = || {
            let what = format!("the property {key:?} does not make a valid HTTP header");
            Error::new(ErrorKind::DataInvalid, what)
        };
        headers.insert(
            HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?,
            HeaderValue::from_str(value).map_err(|_| invalid())?,
        );
    }
    Ok(headers)
}

impl Debug for SignIn {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignIn").finish_non_exhaustive()
    }
}

#[async_trait]
impl AuthManager for SignIn {
    async fn init_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Box<dyn AuthSession>> {
        Ok(Box::new(self.session(client, props)?))
    }

    /// `props` are the user's and those the server answered with.
    async fn catalog_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Arc<dyn AuthSession>> {
        if self.guard {
            for key in [REST_CATALOG_PROP_URI, REST_CATALOG_PROP_OAUTH2_SERVER_URI] {
                // The user's own addresses have been checked, so this one is the server's.
                if let Some(origin) = props.get(key).and_then(|v| cleartext_origin(v)) {
                    return Err(Error::new(
                        ErrorKind::PreconditionFailed,
                        format!(
                            "the server's configuration sends requests on to {origin} ({key}), \
                             where a credential would travel over an unencrypted connection. Ask \
                             whoever runs the catalog for an https:// address, or allow it with \
                             ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true"
                        ),
                    ));
                }
            }
        }
        Ok(Arc::new(self.session(client, props)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moment_is_past_when_either_clock_says_so() {
        let (hour, now) = (Duration::from_secs(3600), Moment::now());
        assert!(now.is_past());
        assert!(!now.after(hour).is_past());
        // The computer slept, and somebody set the clock back.
        assert!(Moment(now.0 + hour, now.1 - hour).is_past());
        assert!(Moment(now.0, now.1 + hour).is_past());
    }

    #[test]
    fn a_credential_becomes_a_token_request() {
        let props = HashMap::from([(REST_CATALOG_PROP_AUDIENCE.to_string(), "me".to_string())]);
        let form_of = |credential| {
            let mut form = form(credential, |key| props.get(key));
            form.sort();
            form.iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        assert_eq!(
            form_of("id:secret:with:colons"),
            "audience=me client_id=id client_secret=secret:with:colons \
             grant_type=client_credentials scope=catalog"
        );
        assert_eq!(
            form_of("secret"),
            "audience=me client_secret=secret grant_type=client_credentials scope=catalog"
        );
    }

    #[test]
    fn a_token_never_shows_in_debug_output() {
        let header = bearer("s3cr3t").unwrap();
        assert!(!format!("{header:?}").contains("s3cr3t"));
        let err = bearer("s3cr3t\n").unwrap_err();
        assert!(!format!("{err:?}").contains("s3cr3t"), "{err:?}");
        let session = Session {
            source: Source::Fixed(header),
            token: Arc::default(),
        };
        assert!(!format!("{session:?} {:?}", SignIn::new(true)).contains("s3cr3t"));
    }
}
