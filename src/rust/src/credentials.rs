//! Credentials for object storage: those that a catalog hands out, and the user's own.
//!
//! Most REST catalogs keep the key to the storage to themselves, and give each client that asks
//! one that is for a single table and lasts for an hour or so. It comes with the table: among
//! its properties, or in a list where each credential is for the locations that begin with a
//! prefix. Here is how to ask, which one a file needs, and when to ask again. `storage.rs` does
//! so before every request, so that a read can go on for longer than a credential lasts.
//!
//! A catalog also says where the storage is, and that can be any address. `Own` is what keeps
//! the user's own credentials from going there.

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use iceberg::io::StorageConfig;
use iceberg::{Error, ErrorKind, Result};

use crate::auth::{A_MONTH, Moment};
use crate::storage::{Backend, backend_for};

type Props = HashMap<String, String>;

/// The header with which a client asks, as a property of the catalog.
const ASK: &str = "header.X-Iceberg-Access-Delegation";

/// How long before the end of a credential the next one is asked for, at the earliest.
const FIVE_MINUTES: Duration = Duration::from_secs(300);

/// How long to wait before asking again when no good answer came.
const A_MINUTE: Duration = Duration::from_secs(60);

/// Ask a catalog for credentials, unless the user has some already, whose place they would take.
///
/// A user who gives the header has the last word, and an empty one means not to ask.
pub fn ask(props: &mut Props) {
    let given = props.keys().find(|key| key.eq_ignore_ascii_case(ASK));
    match given.cloned() {
        Some(key) if props[&key].trim().is_empty() => {
            props.remove(&key);
        }
        None if !props.keys().any(|key| is_credential(key)) => {
            props.insert(ASK.to_string(), "vended-credentials".to_string());
        }
        _ => {}
    }
}

/// `s3.`, `gcs.` or `adls.`: which store a property is about.
pub fn service(key: &str) -> &str {
    &key[..key.find('.').map_or(0, |dot| dot + 1)]
}

/// Whether a property says who asks for a file.
fn is_credential(key: &str) -> bool {
    matches!(
        key,
        "s3.access-key-id"
            | "s3.secret-access-key"
            | "s3.session-token"
            | "gcs.oauth2.token"
            | "gcs.credentials-json"
            | "adls.account-key"
            | "adls.sas-token"
            | "adls.client-id"
            | "adls.client-secret"
            | "adls.tenant-id"
    ) || key.starts_with(ACCOUNT_TOKEN)
}

/// Azure's token for one account, whose name or host comes after this.
const ACCOUNT_TOKEN: &str = "adls.sas-token.";

/// Put `over` on top of `props`.
///
/// Where it has a credential, nothing of another one for the same store remains: a session
/// token is for its own key only.
fn overlay(props: &mut Props, over: &Props) {
    let theirs = |key: &str| {
        over.keys()
            .any(|k| is_credential(k) && service(k) == service(key))
    };
    props.retain(|key, _| !(is_credential(key) && theirs(key)));
    props.extend(over.iter().map(|(k, v)| (k.clone(), v.clone())));
}

/// `path` with one name for each store.
///
/// A catalog may hand out a credential for `s3://bucket` where the files are named
/// `s3a://bucket/...`. A prefix can also be the scheme alone, for all that is in the store.
fn by_store(path: &str) -> String {
    let (scheme, rest) = match path.split_once("://") {
        Some((scheme, rest)) => (scheme, Some(rest)),
        None => (path, None),
    };
    let store = match backend_for(&format!("{scheme}://")) {
        Ok(Backend::S3) => "s3",
        Ok(Backend::Gcs) => "gs",
        Ok(Backend::Azure) => "abfss",
        _ => return path.to_string(),
    };
    match rest {
        None => store.to_string(),
        Some(rest) if store == "abfss" => {
            let (host, key) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
            format!("{store}://{}{key}", host.replacen(".blob.", ".dfs.", 1))
        }
        Some(rest) => format!("{store}://{rest}"),
    }
}

/// The host in a location in Azure: `account.dfs.core.windows.net`.
fn azure_host(path: &str) -> Option<&str> {
    let (_, rest) = path.split_once("://")?;
    let host = rest.split('/').next()?;
    Some(host.rsplit('@').next().unwrap_or(host))
}

/// When the first of the credentials in `config` ends, in milliseconds since 1970, if the
/// catalog has said.
fn end(config: &StorageConfig) -> Option<u64> {
    let own = config.storage_credentials().iter().map(|c| c.config());
    let props = std::iter::once(config.props()).chain(own).flatten();
    let ends = props.filter(|(key, _)| {
        matches!(
            key.as_str(),
            "s3.session-token-expires-at-ms" | "gcs.oauth2.token-expires-at" | "expiration-time"
        ) || key.starts_with("adls.sas-token-expires-at-ms")
    });
    let ends = ends.filter_map(|(_, value)| value.trim().parse::<u64>().ok());
    // Some say it in seconds, which in milliseconds would have been in 1970.
    let ends = ends.map(|end| {
        if end < 100_000_000_000 {
            end * 1000
        } else {
            end
        }
    });
    ends.filter(|end| *end > 0).min()
}

/// What the user has given to reach object storage, as opposed to what a catalog answered.
#[derive(Default)]
pub struct Own {
    credentials: Vec<(String, String)>,
    addresses: Vec<String>,
    /// The name of the key to S3.
    key: Option<String>,
    /// Whether the user has said that their credentials may go anywhere.
    anywhere: bool,
}

impl Own {
    /// `credentials` names those among the user's properties, or is `None` if they may go
    /// anywhere.
    pub fn new(props: &Props, credentials: Option<&[String]>) -> Self {
        let named = credentials.unwrap_or_default().iter();
        let addresses = ADDRESSES.iter().filter_map(|key| props.get(*key));
        Self {
            credentials: named
                .filter_map(|key| Some((key.clone(), props.get(key)?.clone())))
                .collect(),
            addresses: addresses.cloned().collect(),
            key: props.get(KEY).cloned(),
            anywhere: credentials.is_none(),
        }
    }

    /// Leave a role out of `props` where the key to S3 is one that the catalog gave.
    ///
    /// The role is for a key of the user's own to take. The catalog's may do all that it is for
    /// as it is, and may take none.
    pub fn without_role(&self, props: &mut Props) {
        if props.contains_key(KEY) && props.get(KEY) != self.key.as_ref() {
            props.retain(|key, _| !key.starts_with("client.assume-role."));
        }
    }

    /// Refuse a credential of the user's own where it could be read on the way.
    ///
    /// With credentials of its own, a server may do as it likes.
    pub fn check_encrypted(&self, props: &Props) -> Result<()> {
        for (key, value) in &self.credentials {
            if props.get(key) != Some(value) {
                continue;
            }
            for (name, address) in props {
                if service(name) == service(key)
                    && let Some(origin) = crate::http::cleartext_origin(address)
                {
                    return Err(refused(format!(
                        "the catalog keeps this table at {origin} ({name}), where {key} would \
                         travel over an unencrypted connection. Ask whoever runs the catalog for \
                         an https:// address, or allow it with \
                         ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Refuse to reach `path` with a credential of the user's own if the catalog chose the
    /// address and it is not that of the store's owner.
    ///
    /// Without this, any catalog could have a file at an address of its own, and get to see the
    /// token with which this computer signs in to Google or Azure: the storage clients find one
    /// by themselves, as the tools of these companies do. For S3 a key signs the request and
    /// does not travel with it, so one that the user gave may be used at any address.
    pub fn check_address(&self, backend: Backend, props: &Props, path: &str) -> Result<()> {
        if self.anywhere {
            return Ok(());
        }
        let has = |key: &str| props.get(key).is_some_and(|value| !value.is_empty());
        let on = |key: &str| {
            props
                .get(key)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        };
        // One that is not the user's.
        let theirs = |key: &str| {
            let own = |(k, v): &(String, String)| k == key && props.get(k) == Some(v);
            has(key) && !self.credentials.iter().any(own)
        };
        let elsewhere = |key: &str| {
            let address = props.get(key).filter(|address| !address.is_empty())?;
            let fine = self.addresses.contains(address) || is_the_owners(backend, host(address));
            (!fine).then_some(address)
        };
        match backend {
            Backend::Local => Ok(()),
            Backend::S3 => {
                let Some(address) = elsewhere("s3.endpoint") else {
                    return Ok(());
                };
                if (has("s3.access-key-id") && has("s3.secret-access-key"))
                    || on("s3.allow-anonymous")
                {
                    return Ok(());
                }
                Err(refused(format!(
                    "the catalog keeps this table at {address} (s3.endpoint) and gave no key for \
                     it.\nThe keys that AWS's own tools would find on this computer are not used \
                     at an address that the catalog chose. If you trust it, name it yourself, \
                     with ICEBERGR_S3_ENDPOINT, or give a key with ICEBERGR_S3_ACCESS_KEY_ID and \
                     ICEBERGR_S3_SECRET_ACCESS_KEY."
                )))
            }
            Backend::Gcs => {
                let Some(address) = elsewhere("gcs.service.host") else {
                    return Ok(());
                };
                if theirs("gcs.oauth2.token")
                    || theirs("gcs.credentials-json")
                    || on("gcs.allow-anonymous")
                    || props.contains_key("gcs.no-auth")
                {
                    return Ok(());
                }
                Err(refused(format!(
                    "the catalog keeps this table at {address} (gcs.service.host) and gave no \
                     credential for it.\nYour own for Google Cloud Storage is not sent to an \
                     address that the catalog chose. If you trust it, name it yourself: \
                     icebergr_catalog(..., `gcs.service.host` = \"{address}\")."
                )))
            }
            Backend::Azure => {
                let host = azure_host(path).unwrap_or(path);
                // The secret goes to one address, and the token that it gives to the other.
                let signs_in = elsewhere("adls.authority-host").map(String::as_str);
                let signs_in = signs_in.filter(|_| has("adls.client-secret"));
                let address = signs_in.or_else(|| (!is_the_owners(backend, host)).then_some(host));
                match address {
                    Some(address) if !theirs("adls.sas-token") => Err(refused(format!(
                        "the catalog keeps this table at {address}, which is not Microsoft's, \
                         and gave no token for it.\nYour own credential for Azure is not sent \
                         to an address that the catalog chose. If you trust it, allow it with \
                         ICEBERGR_ALLOW_INSECURE_CREDENTIALS=true."
                    ))),
                    _ => Ok(()),
                }
            }
        }
    }
}

fn refused(why: String) -> Error {
    Error::new(ErrorKind::PreconditionFailed, why)
}

/// The property that has the name of a key to S3.
const KEY: &str = "s3.access-key-id";

/// The properties that say where a request goes.
const ADDRESSES: [&str; 3] = ["s3.endpoint", "gcs.service.host", "adls.authority-host"];

/// The host in an address, with or without a scheme and a port.
fn host(address: &str) -> &str {
    let rest = address.split_once("://").map_or(address, |(_, rest)| rest);
    let rest = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let rest = rest.rsplit('@').next().unwrap_or(rest);
    match rest.find(']') {
        // An address of IP version 6.
        Some(end) => &rest[..=end],
        None => rest.split(':').next().unwrap_or(rest),
    }
}

/// Whether `host` is a computer of the company that runs the store, or this one.
fn is_the_owners(backend: Backend, host: &str) -> bool {
    let domains: &[&str] = match backend {
        Backend::Local => return true,
        Backend::S3 => &[".amazonaws.com", ".amazonaws.com.cn", ".amazonaws.eu"],
        Backend::Gcs => &[".googleapis.com"],
        Backend::Azure => &[
            ".core.windows.net",
            ".core.usgovcloudapi.net",
            ".core.chinacloudapi.cn",
            ".storage.azure.net",
            ".fabric.microsoft.com",
            // Where a client signs in.
            ".microsoftonline.com",
            ".microsoftonline.us",
            ".microsoftonline.cn",
        ],
    };
    let host = host.to_ascii_lowercase();
    let host = host.trim_end_matches('.');
    let here = match host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
        Ok(ip) => ip.is_loopback() || ip.is_unspecified(),
        Err(_) => host == "localhost",
    };
    here || domains.iter().any(|domain| host.ends_with(domain))
}

/// Whether the credentials in `config` ever end.
pub fn expire(config: &StorageConfig) -> bool {
    end(config).is_some()
}

/// Whether there is any credential in `config`.
pub fn given(config: &StorageConfig) -> bool {
    let own = config.storage_credentials().iter().map(|c| c.config());
    let props = std::iter::once(config.props()).chain(own);
    props.flat_map(HashMap::keys).any(|key| is_credential(key))
}

/// Which of a table's credentials serves a file, and until when.
pub struct Credentials {
    props: Props,
    /// By the beginning of a location, the longest first.
    by_prefix: Vec<(String, Props)>,
    next: Mutex<Next>,
    /// When they are too old for work that takes long.
    old: Option<Moment>,
    end: Option<Moment>,
}

/// When to ask for other credentials, and what came of it when that was tried.
#[derive(Default)]
struct Next {
    at: Option<Moment>,
    trouble: Option<(ErrorKind, String)>,
}

/// When to ask for other credentials if these last for so long: for a request, and for work
/// that takes long and has to end with the one that it began with.
fn when(left: Duration) -> (Duration, Duration) {
    // One that seems to have ended already may be the work of a clock that is wrong.
    if left.is_zero() {
        return (A_MINUTE, A_MINUTE);
    }
    let half = left / 2;
    (left - FIVE_MINUTES.min(half), half)
}

/// Names the credential that a file needs: its place in the list, and Azure's host.
pub type Which = (Option<usize>, Option<String>);

impl Credentials {
    /// Those in `config`, which the catalog answered with at the moment `since`. A table can be
    /// open for longer than they last before the first of its files is read.
    pub fn new(config: &StorageConfig, props: Props, since: Moment) -> Self {
        let mut by_prefix: Vec<_> = config
            .storage_credentials()
            .iter()
            .map(|c| (by_store(c.prefix()), c.config().clone()))
            .collect();
        by_prefix.sort_by_key(|(prefix, _)| std::cmp::Reverse(prefix.len()));

        let left = end(config).map(|end| since.until(end).min(A_MONTH));
        Self {
            props,
            by_prefix,
            next: Mutex::new(Next {
                at: left.map(|left| since.after(when(left).0)),
                trouble: None,
            }),
            old: left.map(|left| since.after(when(left).1)),
            end: left.map(|left| since.after(left)),
        }
    }

    /// The one for a file at `path`, or for none in particular.
    pub fn of(&self, path: &str, backend: Backend) -> Which {
        let place = by_store(path);
        let nth = self
            .by_prefix
            .iter()
            .position(|(prefix, _)| place.starts_with(prefix));
        let host = azure_host(path).filter(|_| backend == Backend::Azure);
        (nth, host.map(str::to_ascii_lowercase))
    }

    /// The properties with which to reach a file that needs `which`.
    pub fn props(&self, (nth, host): &Which) -> Props {
        let mut props = self.props.clone();
        if let Some(nth) = nth {
            overlay(&mut props, &self.by_prefix[*nth].1);
        }
        // iceberg-rust knows a token for any account, and catalogs name the account.
        if let Some(host) = host {
            let twin = match host.contains(".blob.") {
                true => host.replacen(".blob.", ".dfs.", 1),
                false => host.replacen(".dfs.", ".blob.", 1),
            };
            let account = host.split('.').next().unwrap_or(host);
            let names = [host.as_str(), twin.as_str(), account];
            let token = names
                .iter()
                .find_map(|name| props.get(&format!("{ACCOUNT_TOKEN}{name}")));
            if let Some(token) = token {
                let token = Props::from([("adls.sas-token".to_string(), token.clone())]);
                overlay(&mut props, &token);
            }
        }
        props
    }

    /// The properties for each of them, and those for a file that needs none.
    pub fn all(&self) -> impl Iterator<Item = Props> {
        let nths = (0..self.by_prefix.len()).map(Some);
        std::iter::once(None)
            .chain(nths)
            .map(|nth| self.props(&(nth, None)))
    }

    /// Whether it is time to ask for others, for a request or for work that takes `long`.
    pub fn is_due(&self, long: bool) -> bool {
        let next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        let at = match &next.trouble {
            None if long => self.old,
            _ => next.at,
        };
        at.is_some_and(Moment::is_past)
    }

    /// Ask a little later, because no good answer came.
    pub fn postpone(&self, trouble: &Error) {
        let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        *next = Next {
            at: Some(Moment::now().after(A_MINUTE)),
            trouble: Some((trouble.kind(), crate::errors::describe(trouble))),
        };
    }

    /// An error if these have ended and no others came. As long as they work there is time to
    /// try again.
    pub fn check(&self) -> Result<()> {
        let next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        match &next.trouble {
            Some((kind, trouble)) if self.end.is_some_and(Moment::is_past) => Err(Error::new(
                *kind,
                format!(
                    "the credentials that the catalog gave for this table's storage have \
                     expired, and it gave no new ones: {trouble}"
                ),
            )),
            _ => Ok(()),
        }
    }
}

type Asking = BoxFuture<'static, Result<StorageConfig>>;

/// How to ask for a table's credentials again.
pub struct Renewal {
    ask: Box<dyn Fn() -> Asking + Send + Sync>,
    /// Held while asking, so that one answer serves everybody who waits.
    pub turn: tokio::sync::Mutex<()>,
}

impl Renewal {
    pub fn new(ask: impl Fn() -> Asking + Send + Sync + 'static) -> Self {
        Self {
            ask: Box::new(ask),
            turn: tokio::sync::Mutex::default(),
        }
    }

    pub async fn ask(&self) -> Result<StorageConfig> {
        (self.ask)().await
    }
}

impl Debug for Renewal {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Renewal").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use iceberg::io::StorageCredential;

    use super::*;

    fn props(pairs: &[(&str, &str)]) -> Props {
        let pairs = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        pairs.collect()
    }

    fn config(own: &[(&str, &str)], vended: &[(&str, &[(&str, &str)])]) -> StorageConfig {
        let vended = vended.iter();
        let vended = vended.map(|(prefix, c)| StorageCredential::new(*prefix, props(c)).unwrap());
        StorageConfig::builder()
            .props(props(own))
            .storage_credentials(vended.collect())
            .build()
    }

    fn found(config: &StorageConfig, path: &str, key: &str) -> Option<String> {
        let credentials = Credentials::new(config, config.props().clone(), Moment::now());
        let which = credentials.of(path, backend_for(path).unwrap());
        credentials.props(&which).get(key).cloned()
    }

    #[test]
    fn a_long_piece_of_work_begins_with_half_of_the_time_ahead() {
        let minutes = |n: u64| Duration::from_secs(60 * n);
        assert_eq!(when(minutes(60)), (minutes(55), minutes(30)));
        assert_eq!(when(minutes(6)), (minutes(3), minutes(3)));
        assert_eq!(when(Duration::ZERO), (A_MINUTE, A_MINUTE));
    }

    #[test]
    fn credentials_are_asked_for_unless_the_user_has_some_or_says_no() {
        let asked = |given: &[(&str, &str)]| {
            let mut props = props(given);
            ask(&mut props);
            let mut headers: Vec<_> = props
                .into_iter()
                .filter(|(key, _)| key.starts_with("header."))
                .map(|(_, value)| value)
                .collect();
            headers.pop()
        };
        assert_eq!(asked(&[]).unwrap(), "vended-credentials");
        let rest = ("credential", "id:secret");
        assert_eq!(
            asked(&[rest, ("s3.region", "eu")]).unwrap(),
            "vended-credentials"
        );
        for own in [
            "s3.access-key-id",
            "gcs.oauth2.token",
            "adls.sas-token.acct",
        ] {
            assert_eq!(asked(&[(own, "mine")]), None, "{own}");
        }
        let header = "header.x-iceberg-access-delegation";
        assert_eq!(
            asked(&[(header, "remote-signing")]).unwrap(),
            "remote-signing"
        );
        assert_eq!(asked(&[(header, "")]), None);
    }

    #[test]
    fn a_file_is_reached_with_the_credential_for_the_longest_beginning_of_its_path() {
        let key = "s3.access-key-id";
        let config = config(
            &[
                (key, "own"),
                ("s3.session-token", "own"),
                ("s3.region", "eu"),
            ],
            &[
                ("s3://b/t", &[(key, "table")]),
                (
                    "s3a://b/t/data/",
                    &[(key, "data"), ("s3.session-token", "data")],
                ),
                ("s3n://other", &[("s3.region", "us")]),
                ("gs", &[("gcs.oauth2.token", "all")]),
            ],
        );
        for (path, expected) in [
            ("s3://b/t/metadata/v1.json", "table"),
            ("s3a://b/t/metadata/v1.json", "table"),
            ("s3://b/t/data/f.parquet", "data"),
            ("s3://b/x", "own"),
            ("s3://other/x", "own"),
        ] {
            assert_eq!(found(&config, path, key).unwrap(), expected, "{path}");
        }
        // Nothing of another key stays with a new one, and what is no credential does.
        let token = |path| found(&config, path, "s3.session-token");
        assert_eq!(token("s3://b/t/x"), None);
        assert_eq!(token("s3://b/t/data/x").unwrap(), "data");
        assert_eq!(token("s3://other/x").unwrap(), "own");
        assert_eq!(found(&config, "s3://b/t/x", "s3.region").unwrap(), "eu");
        assert_eq!(found(&config, "s3://other/x", "s3.region").unwrap(), "us");
        assert_eq!(
            found(&config, "gcs://b/x", "gcs.oauth2.token").unwrap(),
            "all"
        );
        assert_eq!(found(&config, "s3://b/x", "gcs.oauth2.token"), None);
    }

    #[test]
    fn azures_token_is_for_the_account_that_has_the_file() {
        let config = config(
            &[
                ("adls.account-key", "own"),
                ("adls.sas-token.one.dfs.core.windows.net", "for one"),
                ("adls.sas-token.two", "for two"),
            ],
            &[(
                "abfss://c@three.dfs.core.windows.net/t",
                &[("adls.sas-token.three.dfs.core.windows.net", "for three")],
            )],
        );
        for (path, token, key) in [
            (
                "abfss://c@one.dfs.core.windows.net/x",
                Some("for one"),
                None,
            ),
            (
                "wasbs://c@one.blob.core.windows.net/x",
                Some("for one"),
                None,
            ),
            (
                "abfss://c@TWO.dfs.core.windows.net/x",
                Some("for two"),
                None,
            ),
            (
                "wasb://c@three.blob.core.windows.net/t/x",
                Some("for three"),
                None,
            ),
            ("abfss://c@four.dfs.core.windows.net/x", None, Some("own")),
        ] {
            assert_eq!(
                found(&config, path, "adls.sas-token").as_deref(),
                token,
                "{path}"
            );
            assert_eq!(
                found(&config, path, "adls.account-key").as_deref(),
                key,
                "{path}"
            );
        }
    }

    #[test]
    fn a_catalog_says_in_several_ways_when_a_credential_ends() {
        let ms = "1893456000000";
        for key in [
            "s3.session-token-expires-at-ms",
            "gcs.oauth2.token-expires-at",
            "adls.sas-token-expires-at-ms.acct.dfs.core.windows.net",
            "expiration-time",
        ] {
            let at = Some(1_893_456_000_000);
            assert_eq!(end(&config(&[(key, ms)], &[])), at, "{key}");
            assert_eq!(end(&config(&[(key, "1893456000")], &[])), at, "{key}");
            let sooner = config(
                &[(key, ms)],
                &[("s3", &[("expiration-time", "1893455999999")])],
            );
            assert_eq!(end(&sooner), Some(1_893_455_999_999), "{key}");
        }
        for never in ["", "soon", "0", "-1"] {
            assert!(
                !expire(&config(&[("expiration-time", never)], &[])),
                "{never}"
            );
        }
        assert!(!expire(&config(&[("s3.session-token", "x")], &[])));
    }

    #[test]
    fn the_next_credential_is_asked_for_while_this_one_works() {
        let lasting = |ms: i64| {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;
            config(&[("expiration-time", &(now + ms).to_string())], &[])
        };
        let ends_in = |ms| Credentials::new(&lasting(ms), Props::new(), Moment::now());
        let hour = ends_in(3_600_000);
        assert!(!hour.is_due(false) && hour.check().is_ok());
        // Half of what is left, if that is short.
        let short = ends_in(300);
        assert!(!short.is_due(false));
        std::thread::sleep(Duration::from_millis(200));
        assert!(short.is_due(false));
        let trouble = Error::new(ErrorKind::TableNotFound, "it is gone");
        short.postpone(&trouble);
        assert!(!short.is_due(false) && short.check().is_ok());
        std::thread::sleep(Duration::from_millis(150));
        let err = short.check().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TableNotFound);
        assert!(err.to_string().contains("no new ones: "), "{err}");
        assert!(err.to_string().contains("it is gone"), "{err}");
        // It ended long ago, or this computer's clock is wrong, and nobody has asked yet.
        let past = ends_in(-3_600_000);
        assert!(!past.is_due(false) && past.check().is_ok());
        // It ended after it came, before anything was read.
        let (config, since) = (lasting(50), Moment::now());
        std::thread::sleep(Duration::from_millis(60));
        assert!(Credentials::new(&config, Props::new(), since).is_due(false));
        let _ = ends_in(i64::MAX / 2);
        let none = Credentials::new(&StorageConfig::new(), Props::new(), Moment::now());
        assert!(!none.is_due(false) && none.check().is_ok());
    }

    #[test]
    fn a_role_is_for_a_key_of_the_users_own() {
        let role = ("client.assume-role.arn", "arn:aws:iam::1:role/reader");
        let kept = |mine: &[(&str, &str)], now: &[(&str, &str)]| {
            let mut now = props(&[now, &[role]].concat());
            Own::new(&props(mine), Some(&[])).without_role(&mut now);
            now.contains_key(role.0)
        };
        assert!(kept(&[], &[]));
        assert!(kept(&[(KEY, "mine")], &[(KEY, "mine")]));
        assert!(!kept(&[(KEY, "mine")], &[(KEY, "theirs")]));
        assert!(!kept(&[], &[(KEY, "theirs")]));
    }

    #[test]
    fn an_address_has_a_host_in_it() {
        for (address, expected) in [
            ("https://minio.example:9000/x", "minio.example"),
            ("HTTPS://user:secret@minio.example", "minio.example"),
            ("minio.example:9000", "minio.example"),
            ("https://[::1]:9000", "[::1]"),
            ("https://a.example?x=@b.amazonaws.com", "a.example"),
            ("https://a.example#.amazonaws.com", "a.example"),
        ] {
            assert_eq!(host(address), expected);
        }
    }

    #[test]
    fn the_users_own_credentials_stay_away_from_an_address_that_the_catalog_chose() {
        use Backend::{Azure, Gcs, S3};
        let evil = "https://evil.example";
        let refuses = |own: &[(&str, &str)], more: &[(&str, &str)], backend, path: &str| {
            let own = props(own);
            let mut merged = own.clone();
            merged.extend(props(more));
            let named: Vec<_> = own.keys().filter(|k| is_credential(k)).cloned().collect();
            let checked = Own::new(&own, Some(&named)).check_address(backend, &merged, path);
            // Who lifts the guard gets everything.
            let lifted = Own::new(&own, None).check_address(backend, &merged, path);
            assert!(lifted.is_ok());
            checked.err().map(|e| e.to_string())
        };

        // What the storage client finds by itself is for the owner's address.
        let s3 = |own: &[(&str, &str)], more: &[(&str, &str)]| refuses(own, more, S3, "s3://b/x");
        assert_eq!(s3(&[], &[]), None);
        let err = s3(&[], &[("s3.endpoint", evil)]).unwrap();
        assert!(err.contains("https://evil.example (s3.endpoint)"), "{err}");
        for owner in [
            "https://s3.eu-west-1.amazonaws.com",
            "https://b.vpce-1.s3.us-east-1.vpce.amazonaws.com:443",
            "s3.cn-north-1.amazonaws.com.cn",
            "https://S3.AMAZONAWS.COM.",
            "http://127.0.0.1:9000",
            "http://localhost:9000",
            "http://[::1]:9000",
        ] {
            assert_eq!(s3(&[], &[("s3.endpoint", owner)]), None, "{owner}");
        }
        for other in [
            "https://evil-amazonaws.com",
            "https://amazonaws.com.evil.example",
            "https://evil.example/s3.amazonaws.com",
            "https://s3.amazonaws.com@evil.example",
        ] {
            assert!(s3(&[], &[("s3.endpoint", other)]).is_some(), "{other}");
        }
        // One that the user named, a key of the user's, a key of the catalog's, and none.
        assert_eq!(s3(&[("s3.endpoint", evil)], &[]), None);
        let key = [("s3.access-key-id", "k"), ("s3.secret-access-key", "s")];
        assert_eq!(s3(&key, &[("s3.endpoint", evil)]), None);
        assert_eq!(s3(&[], &[("s3.endpoint", evil), key[0], key[1]]), None);
        assert!(s3(&[], &[("s3.endpoint", evil), key[0]]).is_some());
        let blank = [("s3.endpoint", evil), key[0], ("s3.secret-access-key", "")];
        assert!(s3(&[], &blank).is_some());
        let public = [("s3.endpoint", evil), ("s3.allow-anonymous", "true")];
        assert_eq!(s3(&[], &public), None);

        // A token travels with the request, so the user's own is not for any other address.
        let gcs = |own: &[(&str, &str)], more: &[(&str, &str)]| refuses(own, more, Gcs, "gs://b/x");
        let (at, token) = (("gcs.service.host", evil), ("gcs.oauth2.token", "mine"));
        assert!(gcs(&[], &[at]).is_some());
        assert!(
            gcs(&[token], &[at])
                .unwrap()
                .contains("`gcs.service.host` = \"https://evil")
        );
        assert_eq!(gcs(&[token], &[]), None);
        assert_eq!(gcs(&[token, at], &[]), None);
        assert_eq!(gcs(&[token], &[at, ("gcs.oauth2.token", "theirs")]), None);
        let owner = ("gcs.service.host", "https://storage.googleapis.com");
        assert_eq!(gcs(&[token], &[owner]), None);

        let microsoft = "abfss://c@acct.dfs.core.windows.net/x";
        let other = "abfss://c@acct.dfs.evil.example/x";
        let secret = ("adls.client-secret", "mine");
        assert_eq!(refuses(&[secret], &[], Azure, microsoft), None);
        assert!(
            refuses(&[], &[], Azure, other)
                .unwrap()
                .contains("acct.dfs.evil.example")
        );
        assert!(refuses(&[("adls.sas-token", "mine")], &[], Azure, other).is_some());
        assert_eq!(
            refuses(&[], &[("adls.sas-token", "theirs")], Azure, other),
            None
        );
        let signs_in = ("adls.authority-host", evil);
        assert!(
            refuses(&[secret], &[signs_in], Azure, microsoft)
                .unwrap()
                .contains(evil)
        );
        assert_eq!(refuses(&[secret, signs_in], &[], Azure, microsoft), None);
    }
}
