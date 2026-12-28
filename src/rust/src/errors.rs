//! Turning Rust errors into R conditions, without leaking secrets.
//!
//! Catalog configuration carries bearer tokens, secret access keys and
//! signing credentials. An error message that echoes the offending
//! configuration is an excellent way to write a token into a knitr cache, a CI
//! log, or an R history file, so nothing here ever formats a property *value*.
//! Only key names are reported.
//!
//! An error reaches R as a value, not as an R error: raising one from here would
//! jump over the Rust frames in between. extendr's `result_condition` feature
//! returns it as a list, and `rust()` in R/errors.R, which every binding goes
//! through, raises the condition.

use std::error::Error as StdError;

use extendr_api::prelude::*;
use iceberg::ErrorKind;

use crate::runtime::{Failed, Stopped};

pub type RResult<T> = std::result::Result<T, RError>;

/// What sort of failure it was, for a program to act on.
///
/// The message is for a person. This becomes the class of the condition, so that a
/// handler does not have to read the message; see `raise()` in R/errors.R.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Kind {
    #[default]
    Other,
    /// The namespace or table is not there.
    NotFound,
    /// The namespace or table is there already.
    AlreadyExists,
    /// Another writer changed the table first, and this change was not made.
    Conflict,
    /// Nobody can say whether the change was made.
    Unknown,
    /// More has happened to the table since a snapshot than that rows were appended.
    NotIncremental,
    /// The catalog lets this account see only a part of the table.
    Restricted,
    /// The catalog, the storage or the file system does not let this account do it, or does
    /// not know who asks.
    NotAllowed,
    /// The table is intact, or the catalog works, and icebergr cannot do this with it.
    Unsupported,
    /// The catalog or storage took longer than the user allows.
    TimedOut,
    /// The user pressed Ctrl-C.
    Interrupted,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Other => "other",
            Kind::NotFound => "not_found",
            Kind::AlreadyExists => "already_exists",
            Kind::Conflict => "conflict",
            Kind::Unknown => "unknown",
            Kind::NotIncremental => "not_incremental",
            Kind::Restricted => "restricted",
            Kind::NotAllowed => "not_allowed",
            Kind::Unsupported => "unsupported",
            Kind::TimedOut => "timed_out",
            Kind::Interrupted => "interrupted",
        }
    }

    fn of(e: &iceberg::Error) -> Kind {
        match e.kind() {
            ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound => Kind::NotFound,
            ErrorKind::TableAlreadyExists | ErrorKind::NamespaceAlreadyExists => {
                Kind::AlreadyExists
            }
            ErrorKind::Commit(iceberg::CommitErrorKind::Conflict) => Kind::Conflict,
            ErrorKind::FeatureUnsupported => Kind::Unsupported,
            _ => Kind::Other,
        }
    }
}

/// The answer of a server that refused a request.
#[derive(Debug, Clone, Default, PartialEq)]
struct Answer {
    /// `503 Service Unavailable`
    status: String,
    /// What the server said about it, in the form Iceberg's REST specification
    /// gives an error, or OAuth's or AWS's.
    said: Option<String>,
    headers: String,
    body: String,
    /// It is the token endpoint's and not the catalog's.
    about_token: bool,
}

/// How much of a server's answer goes into the condition.
const MAX_BODY_CHARS: usize = 10_000;

impl Answer {
    /// The answer an iceberg-rust error carries, if it is about one.
    fn of(e: &iceberg::Error) -> Option<Answer> {
        let get = |key: &str| {
            let found = e.context().iter().find(|(k, _)| *k == key);
            found.map(|(_, value)| value.as_str())
        };
        // A token request calls its status `code`.
        let status = get("status").or_else(|| get("code"))?;
        if !status.starts_with(|c: char| c.is_ascii_digit()) {
            return None;
        }
        let body = get("json").unwrap_or_default();
        Some(Answer {
            status: status.to_string(),
            said: server_message(body),
            headers: get("headers").unwrap_or_default().to_string(),
            body: body.chars().take(MAX_BODY_CHARS).collect(),
            about_token: get("status").is_none(),
        })
    }

    fn code(&self) -> Option<i32> {
        self.status.split(' ').next()?.parse().ok()
    }

    /// Whether it is about who asks. A token endpoint may say that with the status 400.
    fn refuses(&self) -> bool {
        let of_oauth = [
            "invalid_client",
            "invalid_grant",
            "unauthorized_client",
            "access_denied",
        ];
        let says = |name: &&str| self.said.as_ref().is_some_and(|said| said.contains(name));
        matches!(self.code(), Some(401 | 403 | 419))
            || self.about_token && of_oauth.iter().any(says)
    }

    /// How long the server asks to wait: a number of seconds, or until a date.
    fn wait(&self) -> Option<String> {
        let asked = header(&self.headers, "retry-after")?;
        Some(match asked.parse::<u64>() {
            Ok(seconds) => format!("{seconds} seconds"),
            Err(_) => format!("until {asked}"),
        })
    }
}

/// The value of one of the `headers`, as Rust prints a map of them.
fn header<'a>(headers: &'a str, name: &str) -> Option<&'a str> {
    let (_, value) = headers.split_once(&format!("\"{name}\": \""))?;
    value.split('"').next()
}

/// The message in the body of an error response.
fn server_message(body: &str) -> Option<String> {
    let json: serde_json::Value = serde_json::from_str(body).ok()?;
    let text = |v: &serde_json::Value| v.as_str().filter(|s| !s.is_empty()).map(str::to_string);
    let error = &json["error"];
    let (message, name) = match text(error) {
        // OAuth: {"error": "invalid_client", "error_description": "..."}
        Some(name) => (text(&json["error_description"]), Some(name)),
        // Iceberg: {"error": {"message": "...", "type": "...", "code": 404}}
        None if error.is_object() => (text(&error["message"]), text(&error["type"])),
        // AWS
        None => (
            text(&json["message"]).or_else(|| text(&json["Message"])),
            None,
        ),
    };
    match (message, name) {
        (Some(message), Some(name)) => Some(format!("{message} ({name})")),
        (message, name) => message.or(name),
    }
}

/// What R hears of a failure.
#[derive(Debug, Clone, Default)]
pub struct RError {
    message: String,
    kind: Kind,
    /// Boxed, because every function here returns one of these.
    answer: Option<Box<Answer>>,
    files: Vec<String>,
}

impl RError {
    pub fn new(message: impl Into<String>) -> Self {
        RError {
            message: message.into(),
            ..RError::default()
        }
    }

    pub fn kind(&self) -> Kind {
        self.kind
    }

    pub fn with_kind(mut self, kind: Kind) -> Self {
        self.kind = kind;
        self
    }

    /// Another line for the user, below the message.
    pub fn with_line(mut self, line: impl std::fmt::Display) -> Self {
        self.message = format!("{}\n{line}", self.message);
        self
    }

    /// The same for a transaction, which `ctx()` turns back into one of these.
    pub fn into_iceberg(self) -> iceberg::Error {
        let kind = match self.kind {
            Kind::Conflict => ErrorKind::Commit(iceberg::CommitErrorKind::Conflict),
            Kind::Unsupported => ErrorKind::FeatureUnsupported,
            _ => ErrorKind::PreconditionFailed,
        };
        iceberg::Error::new(kind, self.message)
    }

    /// Files that the failure left behind, for a program to find in the condition.
    pub fn with_files(mut self, files: Vec<String>) -> Self {
        self.files = files;
        self
    }
}

impl std::fmt::Display for RError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl StdError for RError {}

impl From<&str> for RError {
    fn from(message: &str) -> Self {
        RError::new(message)
    }
}

impl From<String> for RError {
    fn from(message: String) -> Self {
        RError::new(message)
    }
}

/// extendr's own, which are about the type of an argument.
impl From<extendr_api::Error> for RError {
    fn from(e: extendr_api::Error) -> Self {
        RError::new(e.to_string())
    }
}

impl From<RError> for Robj {
    fn from(e: RError) -> Robj {
        // R's strings end at a NUL, and it refuses one inside a string with an
        // error that would jump out of here.
        let clean = |s: &str| s.replace('\0', "");
        let answer = match &e.answer {
            None => ().into(),
            Some(a) => list!(
                status = a.code(),
                said = a.said.is_some(),
                headers = clean(&a.headers),
                body = clean(&a.body)
            )
            .into_robj(),
        };
        let files: Vec<String> = e.files.iter().map(|f| clean(f)).collect();
        list!(
            message = clean(&e.message),
            kind = e.kind.name(),
            answer = answer,
            files = files
        )
        .into()
    }
}

/// Query and form parameters whose value is a credential.
///
/// Matched case-insensitively, since S3 uses `X-Amz-Signature` in a query
/// string and `x-amz-signature` in a signed header list.
const SECRET_PARAMS: &[&str] = &[
    "x-amz-signature",
    "x-amz-credential",
    "x-amz-security-token",
    "x-goog-signature",
    "x-goog-credential",
    // An Azure shared access signature.
    "sig",
    "client_secret",
    "client_id",
    "access_token",
    "refresh_token",
    "id_token",
    "token",
    "assertion",
    "password",
    "signature",
];

/// Strip `user:password@` out of every URL in `text`.
fn scrub_userinfo(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("://") {
        let (head, tail) = rest.split_at(i + 3);
        out.push_str(head);
        // The authority runs to the first delimiter, or to the end of the text.
        let end = tail
            .find(|c: char| c == '/' || c == '?' || c == '#' || c.is_whitespace())
            .unwrap_or(tail.len());
        let (authority, after) = tail.split_at(end);
        // Azure's locations have the name of a container where a user's would be.
        let container = ["abfss://", "abfs://", "wasbs://", "wasb://"]
            .iter()
            .any(|scheme| head.ends_with(scheme));
        match authority.rfind('@') {
            Some(at) if !container || authority[..at].contains(':') => {
                out.push_str("<redacted>@");
                out.push_str(&authority[at + 1..]);
            }
            _ => out.push_str(authority),
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

/// How many ASCII whitespace bytes `bytes` starts with.
fn ascii_spaces(bytes: &[u8]) -> usize {
    bytes.iter().take_while(|b| b.is_ascii_whitespace()).count()
}

/// The length of a quoted value up to its closing `quote`, which a backslash
/// escapes. All of it if the quote never closes.
fn quoted_len(value: &[u8], quote: u8) -> usize {
    let mut i = 0;
    while i < value.len() {
        match value[i] {
            b'\\' => i += 2,
            c if c == quote => return i,
            _ => i += 1,
        }
    }
    value.len()
}

/// Replace the value of any `SECRET_PARAMS` key with a placeholder.
fn scrub_params(text: &str) -> String {
    let lower = text.to_ascii_lowercase();
    let mut cuts: Vec<(usize, usize)> = Vec::new();
    for key in SECRET_PARAMS {
        let mut from = 0;
        while let Some(rel) = lower[from..].find(key) {
            let start = from + rel;
            from = start + key.len();
            // Only a real key=value, not a substring of a longer word.
            if start > 0 {
                let prev = lower.as_bytes()[start - 1];
                if prev.is_ascii_alphanumeric() || prev == b'_' || prev == b'-' {
                    continue;
                }
            }
            let bytes = text.as_bytes();
            let mut i = from;
            // A quoted key, as in a JSON body, closes its quote before the
            // separator: `"client_secret": "..."` was not recognised at all.
            let quoted_key = matches!(bytes.get(i), Some(b'"' | b'\''));
            if quoted_key {
                i += 1;
            }
            i += ascii_spaces(&bytes[i..]);
            let sep = bytes.get(i).copied();
            if sep != Some(b'=') && sep != Some(b':') {
                continue;
            }
            i += 1;
            // Space after `=` is the `key = value` this always meant to allow,
            // and which used to stop at the space and redact nothing. After `:`
            // only for a quoted key: unquoted, `password: too short` is prose
            // far more often than it is a credential.
            if sep == Some(b'=') || quoted_key {
                i += ascii_spaces(&bytes[i..]);
            }
            let quote = match bytes.get(i) {
                Some(&q @ (b'"' | b'\'')) => {
                    i += 1;
                    Some(q)
                }
                _ => None,
            };
            let vstart = i;
            let value = &text[vstart..];
            let vlen = match quote {
                // A quoted value runs to its closing quote, spaces included.
                Some(q) => quoted_len(value.as_bytes(), q),
                None => value
                    .find(|c: char| {
                        matches!(c, '&' | '"' | '\'' | ')' | ',' | ';' | '}') || c.is_whitespace()
                    })
                    .unwrap_or(value.len()),
            };
            if vlen > 0 {
                cuts.push((vstart, vstart + vlen));
            }
        }
    }
    if cuts.is_empty() {
        return text.to_string();
    }
    cuts.sort_unstable();
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    for (start, end) in cuts {
        if start < at {
            continue; // overlapping match already covered
        }
        out.push_str(&text[at..start]);
        out.push_str("<redacted>");
        at = end;
    }
    out.push_str(&text[at..]);
    out
}

/// Remove credentials an upstream error may have echoed back.
///
/// The module promise above is that nothing here formats a property *value* --
/// true of the key lists, and false of the upstream error itself, which is
/// interpolated verbatim. `reqwest`'s `Display` appends `for url (...)`, so a
/// `uri` carrying `user:password@host` puts the password into an R condition,
/// and from there into a knitr cache or a CI log; an OAuth2 error body can echo
/// the submitted `client_secret`, and an opendal error an `X-Amz-Signature`.
/// This closes the gap the promise already claimed to cover.
///
/// Hand-rolled rather than done with a regex on purpose: the vendored
/// dependency tree is already at CRAN's size limit, and this needs no new
/// crate.
pub fn scrub<E: std::fmt::Display>(e: E) -> String {
    scrub_params(&scrub_userinfo(&e.to_string()))
}

/// `text` without the headers that a storage client prints of the answer to a request.
///
/// They are many times longer than what the store said, which comes after them. The one that
/// tells where a bucket is stays.
fn without_headers(text: &str) -> String {
    const BEFORE: &str = "response: Parts ";
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(BEFORE) {
        let parts = &rest[at + BEFORE.len()..];
        let Some(len) = braces_len(parts.as_bytes()) else {
            break;
        };
        let (parts, after) = parts.split_at(len);
        out.push_str(&rest[..at]);
        let status = parts.trim_start_matches(['{', ' ']);
        out.push_str(status.split(',').next().unwrap_or(status));
        if let Some(region) = header(parts, "x-amz-bucket-region") {
            out.push_str(", x-amz-bucket-region: ");
            out.push_str(region);
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

/// The length of `text` up to the brace that closes the one it begins with.
fn braces_len(text: &[u8]) -> Option<usize> {
    let mut i = text.starts_with(b"{").then_some(1)?;
    let mut open = 1;
    while open > 0 {
        match text.get(i)? {
            b'{' => open += 1,
            b'}' => open -= 1,
            b'"' => i += 1 + quoted_len(&text[i + 1..], b'"'),
            _ => {}
        }
        i += 1;
    }
    Some(i)
}

/// `e` as iceberg-rust's error, if it is one.
fn as_iceberg<'a>(e: &'a (dyn StdError + 'static)) -> Option<&'a iceberg::Error> {
    match e.downcast_ref::<Failed>() {
        Some(Failed::Iceberg(e)) => Some(e),
        Some(Failed::Stopped(_)) => None,
        None => e.downcast_ref::<iceberg::Error>(),
    }
}

/// `db.t` where Rust prints `TableIdent { namespace: NamespaceIdent(["db"]), name: "t" }`.
///
/// iceberg-rust's `memory` and Glue catalogs put that into the errors people meet
/// most, about a table or a namespace that is not there.
fn plain_names(text: &str) -> String {
    fn replace(text: &str, open: &str, close: &str, plain: impl Fn(&str) -> String) -> String {
        let mut out = String::with_capacity(text.len());
        let mut rest = text;
        while let Some(at) = rest.find(open)
            && let Some(len) = rest[at + open.len()..].find(close)
        {
            let inside = at + open.len()..at + open.len() + len;
            out.push_str(&rest[..at]);
            out.push_str(&plain(&rest[inside.clone()]));
            rest = &rest[inside.end + close.len()..];
        }
        out + rest
    }
    let text = replace(text, "NamespaceIdent([", "])", |levels| {
        levels.replace("\", \"", ".").replace('"', "")
    });
    replace(&text, "TableIdent { namespace: ", "\" }", |table| {
        table.replace(", name: \"", ".")
    })
}

/// What one error says itself, without its causes.
///
/// iceberg-rust's own text names the kind of the error and lists all of its
/// context, which for a failed request is every header and the whole body. Here a
/// response is its status and what the server said, and any other context follows
/// the message.
fn own_text(e: &(dyn StdError + 'static)) -> String {
    let Some(e) = as_iceberg(e) else {
        return e.to_string();
    };
    if let Some(answer) = Answer::of(e) {
        return match &answer.said {
            Some(said) => format!("the server answered {}: {said}", answer.status),
            None => format!("the server answered {}", answer.status),
        };
    }
    let mut text = match e.message() {
        "" => e.kind().to_string(),
        message => plain_names(message),
    };
    let context: Vec<String> = e
        .context()
        .iter()
        .map(|(key, value)| format!("{key}: {value}"))
        .collect();
    if !context.is_empty() {
        text = format!("{text} ({})", context.join(", "));
    }
    text
}

/// An error's text, followed by its causes.
///
/// An error need not mention its cause: reqwest's stops at its own text. So "could
/// not reach the catalog" said "error sending request for url (...)" and kept
/// "Connection refused", which is the part that tells somebody what to do. Others
/// repeat the cause, which is not said twice.
pub fn describe(e: &(dyn StdError + 'static)) -> String {
    let mut text = own_text(e);
    let mut source = e.source();
    while let Some(cause) = source {
        let said = own_text(cause);
        if !text.contains(&said) {
            text.truncate(text.trim_end_matches('.').len());
            text.push_str(": ");
            text.push_str(&said);
        }
        source = cause.source();
    }
    text
}

/// The first error of `e` and its causes that `find` accepts.
fn first_cause<'a, T>(
    e: &'a (dyn StdError + 'static),
    find: impl Fn(&'a (dyn StdError + 'static)) -> Option<T>,
) -> Option<T> {
    let mut at = Some(e);
    while let Some(e) = at {
        let found = find(e);
        if found.is_some() {
            return found;
        }
        at = e.source();
    }
    None
}

const EXPIRED_TOKEN: &str = "A token is good for a limited time. If the one in \
     ICEBERGR_REST_TOKEN has expired, set a new one, and open the catalog and its tables again. \
     With ICEBERGR_REST_CREDENTIAL, icebergr gets its tokens itself and renews them.";

const NO_TOKEN: &str = "The server wants to know who you are, and icebergr has nothing to tell it. \
     Set the environment variable ICEBERGR_REST_TOKEN to a token, or ICEBERGR_REST_CREDENTIAL to \
     \"client-id:client-secret\".";

const WRONG_ADDRESS: &str = "Is this the address of an Iceberg REST catalog? `uri` is what comes \
     before `/v1/config`, and that often has a path, as in \"https://host/api/catalog\". \
     ?icebergr_first_connection has those of several products.";

const TOKEN_ADDRESS: &str = "Many products give out tokens at another address than the catalog's. \
     The environment variable ICEBERGR_REST_OAUTH2_SERVER_URI is for that.";

const PROXY_PASSWORD: &str = "The proxy in the way wants a name and a password, which go into the \
     environment variable HTTPS_PROXY: \"http://name:password@proxy.example.com:8080\".";

const OUT_OF_REACH: &str = "This computer cannot reach that server. A company's servers often \
     answer only in its own network or over its VPN, and those outside only through a proxy, \
     which the environment variable HTTPS_PROXY names.";

const EXPIRED_KEY: &str = "A temporary key for the storage has expired. If the catalog gave it, \
     icebergr_reload() gets another. If it is your own, set a new one where that one is, such as \
     in AWS_SESSION_TOKEN, and open the catalog and its tables again.";

const GONE: &str = "A file of the table is not there any more. If another writer has cleaned up \
     since the table was opened, icebergr_reload() has the table as it is now. Otherwise \
     icebergr_check() names every file that is missing.";

/// How a storage service and a file system say that they do not let somebody do something.
const NOT_ALLOWED: &[&str] = &[
    "PermissionDenied (",
    if cfg!(windows) {
        "(os error 5)"
    } else {
        "(os error 13)"
    },
    "Operation not permitted (os error 1)",
];

/// What a failure means and what to do about it, by the words that tell it, which are all in
/// its text.
const ADVICE: &[(&[&str], &str)] = &[
    (
        &["No CA certificates were loaded"],
        "HTTPS needs root certificates to tell who answers, and this machine has none. On Linux \
         they come with the package `ca-certificates`. If they are in a file elsewhere, name it \
         in the environment variable SSL_CERT_FILE.",
    ),
    (
        &["invalid peer certificate: UnknownIssuer"],
        "The server's certificate is from an authority that this computer does not know. A \
         company or its proxy can have one of its own: add that to those of the system, or name a \
         file with it in the environment variable SSL_CERT_FILE, as ?icebergr_first_connection \
         shows.",
    ),
    (
        &["invalid peer certificate: certificate expired"],
        "Either the server's certificate has expired, or the clock of this computer is wrong.",
    ),
    (
        &["received corrupt message of type InvalidContentType"],
        "The server answered without encryption. Its address may have another port, or begin with \
         http://.",
    ),
    (&["dns error"], OUT_OF_REACH),
    (&["Connect", "timed out"], OUT_OF_REACH),
    (&["Connect", "Network is unreachable"], OUT_OF_REACH),
    (&["Connect", "No route to host"], OUT_OF_REACH),
    (&["proxy authorization required"], PROXY_PASSWORD),
    (&["407 Proxy Authentication Required"], PROXY_PASSWORD),
    (
        &["tunnel error"],
        "The proxy that the environment variable HTTPS_PROXY names did not let this through. A \
         host that is reached without one goes into NO_PROXY.",
    ),
    (
        &["io operation timeout reached"],
        "One request to the storage took longer than its limit, which is 30 seconds unless the \
         catalog property `opendal.io-timeout-ms` says otherwise. Raise it for a connection that \
         is slow.",
    ),
    (
        &[": the file stores it as "],
        "The file was probably added to the table without a look at its types, as Spark's \
         `add_files` does it. The data is intact, and the other columns can be read, with the \
         `select` of icebergr_scan().",
    ),
    (
        &["Partition value is not compatible"],
        "Another writer has dropped a column that the rows were partitioned by when the table was \
         opened. Nothing was changed. Open the table again, with icebergr_reload(), and write to \
         that.",
    ),
    (
        &["to unknown snapshot"],
        "Another writer has expired the snapshot since the table was opened. icebergr_reload() has \
         the table as it is now.",
    ),
    (
        &["index overflow decoding byte array"],
        "A column holds more than 2 GB of text or bytes in one batch. Give icebergr_scan() a \
         smaller `batch_size`.",
    ),
    (
        &["encountered non UTF-8 data"],
        "Text in an Iceberg table is UTF-8, and a column of this file holds other bytes. The other \
         columns can be read, with the `select` of icebergr_scan().",
    ),
    (
        &["multiple fields for name"],
        "Iceberg calls a field inside a column `column.field`, so no column can have that name as \
         well. Rename one of the two.",
    ),
    (
        &["region is missing"],
        "The catalog did not say in which region the bucket is. Set the environment variable \
         AWS_REGION, or give icebergr_catalog() the property `s3.region`, such as \"us-east-1\".",
    ),
    (
        &["PermanentRedirect"],
        "The bucket is in another region than the one that was asked: `x-amz-bucket-region` in \
         the answer names it. Set the environment variable AWS_REGION to that, or the property \
         `s3.region` of icebergr_catalog().",
    ),
    (
        &["AuthorizationHeaderMalformed", "expecting"],
        "Set the environment variable AWS_REGION to the region that is expected, or the property \
         `s3.region` of icebergr_catalog().",
    ),
    (
        &["RequestTimeTooSkewed"],
        "The clock of this computer is wrong by a quarter of an hour or more. S3 refuses its \
         requests until it is right.",
    ),
    (&["data_file: ", "(os error 2)"], GONE),
    (&["data_file: ", "NotFound (permanent)"], GONE),
];

/// The same where an account may not do something, or nobody can tell whose it is.
const NO_ACCESS: &[(&[&str], &str)] = &[
    (
        &["failed to load signing credential", "service: s3"],
        "The catalog gave no key for this storage, and there is none on this computer. Set \
         AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, with AWS_SESSION_TOKEN for a temporary \
         one, or sign in with AWS's command line tools. For data that is open to everybody, give \
         icebergr_catalog() `s3.allow-anonymous` = TRUE.",
    ),
    (
        &["failed to load signing credential", "service: gcs"],
        "The catalog gave no key for this storage, and there is none on this computer. Run \
         `gcloud auth application-default login`, or name a key file in the environment variable \
         GOOGLE_APPLICATION_CREDENTIALS. For data that is open to everybody, give \
         icebergr_catalog() `gcs.allow-anonymous` = TRUE.",
    ),
    (
        &["failed to load signing credential", "service: azdls"],
        "The catalog gave no key for this storage, and there is none on this computer. Run \
         `az login`, or set ICEBERGR_ADLS_SAS_TOKEN, or ICEBERGR_ADLS_ACCOUNT_NAME with \
         ICEBERGR_ADLS_ACCOUNT_KEY.",
    ),
    (
        &["found no AWS key to sign the request with"],
        "Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, with AWS_SESSION_TOKEN for a temporary \
         one, or sign in with AWS's command line tools. To send the token in ICEBERGR_REST_TOKEN \
         instead, give icebergr_catalog() `rest.auth.type` = \"oauth2\".",
    ),
    (&["ExpiredToken"], EXPIRED_KEY),
    (
        &["security token included in the request is expired"],
        EXPIRED_KEY,
    ),
    (
        &["Signature not valid in the specified time frame"],
        EXPIRED_KEY,
    ),
    (&["service: gcs", "Invalid Credentials"], EXPIRED_KEY),
];

/// The same for a table that icebergr cannot read: whether its data is intact, and what does
/// read it. A line that is indented is a command.
const UNREADABLE: &[(&[&str], &str)] = &[
    (
        &["file in orc format is not supported"],
        "The data is intact, and Spark, Trino and PyIceberg read it. To read it here, let Spark \
         write the table's files again, as Parquet:\n  \
         ALTER TABLE <table> SET TBLPROPERTIES ('write.format.default' = 'parquet')\n  \
         CALL <catalog>.system.rewrite_data_files(table => '<table>', options => map('rewrite-all', 'true'))",
    ),
    (
        &["file in avro format is not supported"],
        "The data is intact, and Spark and Trino read it. To read it here, let Spark write the \
         table's files again, as Parquet:\n  \
         ALTER TABLE <table> SET TBLPROPERTIES ('write.format.default' = 'parquet')\n  \
         CALL <catalog>.system.rewrite_data_files(table => '<table>', options => map('rewrite-all', 'true'))",
    ),
    (
        &["Equality delete field id"],
        "Rows were deleted by the values of a column that has been dropped since, and icebergr \
         cannot apply such a delete. The data is intact: DuckDB's iceberg_scan() reads the table, \
         and a snapshot from before the column was dropped can be read here, with the \
         `snapshot_id` of icebergr_scan().",
    ),
    (
        &["Unsupported table format version"],
        "This release of icebergr reads the versions 1 to 3. The data is intact, and a later \
         release may read it.",
    ),
    (
        &["Unknown type \""],
        "This release of icebergr does not know a type that the table uses. The data is intact, \
         and a later release may read it.",
    ),
    (
        &["no KeyManagementClient was provided"],
        "The files of this table are encrypted, and icebergr cannot ask a key management service \
         for the key. The data is intact: an engine that is set up with that service reads it.",
    ),
];

/// Wrap an error with context.
pub fn ctx<E: StdError + 'static>(what: &str, e: E) -> RError {
    explain(what, &e, EXPIRED_TOKEN)
}

/// `of_token` is what to do where a catalog refuses the token, or the lack of one.
fn explain(what: &str, e: &(dyn StdError + 'static), of_token: &'static str) -> RError {
    let stopped = |e: &(dyn StdError + 'static)| match e.downcast_ref::<Failed>() {
        Some(Failed::Stopped(stopped)) => Some(*stopped),
        _ => e.downcast_ref::<Stopped>().copied(),
    };
    if let Some(stopped) = first_cause(e, stopped) {
        return RError {
            message: match stopped {
                // Nothing was wrong with what was asked for.
                Stopped::Interrupted | Stopped::Forked => stopped.to_string(),
                Stopped::TimedOut(_) => format!("{what}: {stopped}"),
            },
            kind: match stopped {
                Stopped::Interrupted => Kind::Interrupted,
                Stopped::TimedOut(_) => Kind::TimedOut,
                Stopped::Forked => Kind::Other,
            },
            ..RError::default()
        };
    }
    // An error whose kind says that a commit failed can have the answer in its cause.
    let answer = first_cause(e, |e| as_iceberg(e).and_then(Answer::of));
    // Iceberg has 419 for a token that was good once.
    let unauthorized = answer
        .as_ref()
        .is_some_and(|a| matches!(a.code(), Some(401 | 419)) && !a.about_token);
    let wait = answer.as_ref().and_then(Answer::wait);
    let said = without_headers(&scrub(describe(e)));
    let known = |advice: &[(&[&str], &'static str)]| {
        let meant = |(words, _): &&(&[&str], &'static str)| words.iter().all(|w| said.contains(w));
        advice.iter().find(meant).map(|(_, advice)| *advice)
    };
    let (no_access, unreadable) = (known(NO_ACCESS), known(UNREADABLE));
    let refused = answer.as_ref().is_some_and(Answer::refuses)
        || NOT_ALLOWED.iter().any(|words| said.contains(words));
    let unsupported = |e: &iceberg::Error| e.kind() == ErrorKind::FeatureUnsupported;
    let kind = match first_cause(e, as_iceberg).map(Kind::of).unwrap_or_default() {
        Kind::Other if refused || no_access.is_some() => Kind::NotAllowed,
        Kind::Other
            if unreadable.is_some()
                || first_cause(e, |e| as_iceberg(e).filter(|e| unsupported(e))).is_some() =>
        {
            Kind::Unsupported
        }
        kind => kind,
    };
    let advice = if unauthorized {
        Some(of_token)
    } else {
        known(ADVICE).or(no_access).or(unreadable)
    };
    let error = RError {
        message: format!("{what}: {said}"),
        kind,
        answer: answer.map(|a| {
            Box::new(Answer {
                headers: scrub(&a.headers),
                body: scrub(&a.body),
                ..a
            })
        }),
        files: Vec::new(),
    };
    let error = match wait {
        Some(wait) => error.with_line(format!("It asks to wait {wait} before the next try.")),
        None => error,
    };
    match advice {
        Some(advice) => error.with_line(advice),
        None => error,
    }
}

/// Report a failure that involves catalog configuration.
///
/// Lists the property keys that were supplied so the user can see what the
/// catalog was given, and deliberately never their values.
pub fn config_err<E: StdError + 'static>(what: &str, keys: &[String], e: E) -> RError {
    ctx(what, e).with_line(supplied(keys))
}

fn supplied(keys: &[String]) -> String {
    let mut sorted = keys.to_vec();
    sorted.sort();
    let listed = if sorted.is_empty() {
        "none".to_string()
    } else {
        sorted.join(", ")
    };
    format!("Properties supplied (keys only, values withheld): {listed}")
}

/// The same for the first request to a REST catalog, which can go to anything else, or
/// without what the catalog wants to know.
pub fn no_catalog<E: StdError + 'static>(keys: &[String], e: E) -> RError {
    let given = |names: &[&str]| {
        let known = |key: &String| names.iter().any(|name| key.eq_ignore_ascii_case(name));
        keys.iter().any(known)
    };
    let of_token = if given(&["token", "credential", "header.authorization"]) {
        EXPIRED_TOKEN
    } else {
        NO_TOKEN
    };
    let error = explain("could not connect to the REST catalog", &e, of_token);
    let answer = error.answer.as_deref();
    let not_there = answer.is_some_and(|a| matches!(a.code(), Some(404 | 405)));
    let says = |texts: &[&str]| texts.iter().any(|text| error.message.contains(text));
    let no_endpoint = says(&["may not be a token endpoint"]);
    let error = if no_endpoint || answer.is_some_and(|a| a.about_token) {
        if (no_endpoint || not_there) && !given(&["oauth2-server-uri"]) {
            error.with_line(TOKEN_ADDRESS)
        } else {
            error
        }
    } else if not_there
        || says(&[
            "Failed to parse response from rest catalog server",
            "refused to follow a redirect to another address",
        ])
    {
        error.with_line(WRONG_ADDRESS)
    } else {
        error
    };
    error.with_line(supplied(keys))
}

/// An error for a feature that exists in Iceberg but is not compiled in.
///
/// Every caller is behind `#[cfg(not(feature = ...))]`, so a build with every
/// optional feature turned on has no use for it. That is a complete build, not
/// a mistake, and it should not warn.
#[allow(dead_code)]
pub fn not_compiled_in(what: &str, feature: &str) -> RError {
    let universe = if feature == "glue" {
        String::new()
    } else {
        "The r-universe binaries include it: install.packages(\"icebergr\", \
         repos = c(\"https://pursuitofdatascience.r-universe.dev\", \
         \"https://cloud.r-project.org\")).\nOr reinstall from source with:\n  "
            .to_string()
    };
    let lead = if universe.is_empty() {
        "Reinstall from source with:\n  "
    } else {
        ""
    };
    RError::new(format!(
        "{what} is not available in this build of icebergr.\n\
         It requires the optional Cargo feature \"{feature}\", which is off by \
         default because it substantially enlarges the dependency tree.\n\
         {universe}{lead}ICEBERGR_CARGO_FEATURES={feature} R CMD INSTALL --preclean .\n\
         See vignette(\"catalog-configuration\", package = \"icebergr\")."
    ))
    .with_kind(Kind::Unsupported)
}

// Gaps in iceberg-rust itself are reported from R rather than from here: see
// icebergr_spec_support(), which can describe them without a round trip into
// Rust and without the caller having to trigger the failure first.

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn userinfo_is_removed_from_a_url() {
        let got = scrub("error sending request for url (https://svc:s3cr3t@catalog/v1/config)");
        assert!(!got.contains("s3cr3t"), "{got}");
        assert!(got.contains("<redacted>@catalog/v1/config"), "{got}");
    }

    #[test]
    fn a_url_without_userinfo_is_untouched() {
        let text = "for url (https://catalog.example.com/v1/config)";
        assert_eq!(scrub(text), text);
    }

    #[test]
    fn a_container_in_azure_is_no_user() {
        let text = "Failed to load manifest list abfss://lake@acct.dfs.core.windows.net/t/m.avro";
        assert_eq!(scrub(text), text);
        let got = scrub("wasbs://user:pa55@acct.blob.core.windows.net/t");
        assert!(!got.contains("pa55"), "{got}");
    }

    #[test]
    fn several_urls_are_all_handled() {
        let got = scrub("https://a:b@one/ then https://c:d@two/x");
        assert!(!got.contains("b@") && !got.contains("d@"), "{got}");
        assert_eq!(got.matches("<redacted>@").count(), 2, "{got}");
    }

    #[test]
    fn secret_query_parameters_are_removed() {
        let got = scrub("403: /obj?X-Amz-Credential=AKIA123%2Fus&X-Amz-Signature=deadbeef&foo=1");
        assert!(!got.contains("deadbeef"), "{got}");
        assert!(!got.contains("AKIA123"), "{got}");
        assert!(
            got.contains("foo=1"),
            "the innocent parameter survives: {got}"
        );
    }

    #[test]
    fn the_headers_of_what_a_store_answered_are_left_out() {
        let said = r#"at read, context: { uri: https://b.s3.amazonaws.com/x, response: Parts { status: 403, version: HTTP/1.1, headers: {"x-amz-id-2": "a}\"{", "server": "AmazonS3"} }, service: s3 } => S3Error { code: "InvalidAccessKeyId" }"#;
        assert_eq!(
            without_headers(said),
            r#"at read, context: { uri: https://b.s3.amazonaws.com/x, status: 403, service: s3 } => S3Error { code: "InvalidAccessKeyId" }"#
        );
        let moved = r#"response: Parts { status: 301, version: HTTP/1.1, headers: {"x-amz-bucket-region": "us-east-1"} } => S3Error"#;
        assert_eq!(
            without_headers(moved),
            "status: 301, x-amz-bucket-region: us-east-1 => S3Error"
        );
        for odd in [
            "",
            "response: Parts ",
            "response: Parts }",
            "response: Parts { status: 403, headers: {\"a\": \"b",
        ] {
            assert_eq!(without_headers(odd), odd);
        }
    }

    #[test]
    fn a_store_without_a_key_is_told_apart_from_the_others() {
        let advice = |service: &str| {
            let said = format!(
                "Unexpected (persistent) at read, context: {{ called: reqsign::Sign, service: \
                 {service}, path: x }} => signing http request, source: failed to load signing \
                 credential"
            );
            let e = iceberg::Error::new(iceberg::ErrorKind::Unexpected, said);
            ctx("could not plan the scan", e).to_string()
        };
        assert!(advice("s3").contains("AWS_ACCESS_KEY_ID"));
        assert!(advice("gcs").contains("gcloud"));
        assert!(advice("azdls").contains("az login"));
        assert!(!advice("fs").contains("computer"));
    }

    #[test]
    fn a_secret_in_a_form_body_is_removed() {
        let got = scrub("invalid_client: client_secret=hunter2, grant_type=client_credentials");
        assert!(!got.contains("hunter2"), "{got}");
        assert!(got.contains("grant_type=client_credentials"), "{got}");
    }

    #[test]
    fn spaces_around_an_equals_sign_still_redact() {
        // The documented `key = value`, which used to stop at the space after
        // `=` and redact an empty string.
        let got = scrub("form: client_secret = hunter2&grant_type=x");
        assert!(!got.contains("hunter2"), "{got}");
        assert!(got.contains("grant_type=x"), "{got}");
    }

    #[test]
    fn a_secret_in_a_json_body_is_removed() {
        let got = scrub(r#"{"client_secret": "hunter 2", "access_token":"zq\"xw", "scope": "s"}"#);
        assert!(!got.contains("hunter"), "{got}");
        // An escaped quote does not end the value early.
        assert!(!got.contains("zq") && !got.contains("xw"), "{got}");
        assert!(
            got.contains(r#""scope": "s""#),
            "the innocent field survives: {got}"
        );
    }

    #[test]
    fn prose_with_a_colon_is_not_mistaken_for_a_credential() {
        // An unquoted key and a space after the colon reads as a sentence.
        let text = "password: too short";
        assert_eq!(scrub(text), text);
        // Without the space it is the key:value it always was.
        assert!(!scrub("password:hunter2").contains("hunter2"));
    }

    #[test]
    fn a_key_that_is_only_a_substring_is_left_alone() {
        // "my_password_hint" is not the `password` parameter.
        let text = "field my_password_hint=abc is not a credential";
        assert_eq!(scrub(text), text);
    }

    #[test]
    fn ordinary_text_is_unchanged() {
        let text = "Table db.events does not exist in namespace db";
        assert_eq!(scrub(text), text);
    }

    #[test]
    fn config_err_still_lists_keys_and_scrubs_the_cause() {
        let keys = vec!["token".to_string(), "uri".to_string()];
        let cause = std::io::Error::other("url (https://u:p@h/v1)");
        let msg = config_err("could not connect", &keys, cause).to_string();
        assert!(!msg.contains(":p@"), "{msg}");
        assert!(msg.contains("token, uri"), "{msg}");
    }

    #[test]
    fn the_causes_an_error_leaves_out_are_added_once() {
        #[derive(Debug)]
        struct Outer(std::io::Error);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "error sending request")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let refused = || Outer(std::io::Error::other("connection refused"));
        assert_eq!(
            ctx("could not connect", refused()).to_string(),
            "could not connect: error sending request: connection refused"
        );
        let wrapped = iceberg::Error::new(ErrorKind::Unexpected, "failed").with_source(refused());
        assert_eq!(
            ctx("could not list", wrapped).to_string(),
            "could not list: failed: error sending request: connection refused"
        );
        // An error that repeats its cause.
        let repeats = std::io::Error::other(refused().0);
        assert_eq!(
            ctx("could not list", repeats).to_string(),
            "could not list: connection refused"
        );
    }

    /// An error of the REST catalog, as `deserialize_unexpected_catalog_error()`
    /// makes one.
    fn answered(status: &str, body: &str) -> Failed {
        Failed::Iceberg(
            iceberg::Error::new(
                ErrorKind::Unexpected,
                "Received response with unexpected status code",
            )
            .with_context("status", status)
            .with_context("headers", r#"{"server": "nginx"}"#)
            .with_context("json", body),
        )
    }

    #[test]
    fn a_response_is_its_status_and_what_the_server_said() {
        let refused = ctx(
            "could not drop namespace \"db\"",
            answered(
                "409 Conflict",
                r#"{"error": {"message": "db is not empty", "type": "NamespaceNotEmptyException", "code": 409}}"#,
            ),
        );
        assert_eq!(
            refused.to_string(),
            "could not drop namespace \"db\": the server answered 409 Conflict: db is not empty \
             (NamespaceNotEmptyException)"
        );
        let answer = refused.answer.unwrap();
        assert_eq!(answer.code(), Some(409));
        assert_eq!(answer.headers, r#"{"server": "nginx"}"#);

        // A proxy's page is not printed, and is there to be looked at.
        let page = "<html><body>Bad Gateway</body></html>";
        let proxy = ctx("could not list tables", answered("502 Bad Gateway", page));
        assert_eq!(
            proxy.to_string(),
            "could not list tables: the server answered 502 Bad Gateway"
        );
        assert_eq!(proxy.answer.unwrap().body, page);

        // The catalog's 401 has advice, and the token endpoint's own does not.
        let expired = ctx("could not list tables", answered("401 Unauthorized", ""));
        assert!(
            expired.to_string().contains("ICEBERGR_REST_TOKEN"),
            "{expired}"
        );
        let secret = iceberg::Error::new(ErrorKind::Unexpected, "refused")
            .with_context("code", "401 Unauthorized")
            .with_context("json", r#"{"error": "invalid_client"}"#);
        assert_eq!(
            ctx("could not list tables", secret).to_string(),
            "could not list tables: the server answered 401 Unauthorized: invalid_client"
        );

        // A commit's failure has the answer in its cause.
        let unknown = ErrorKind::Commit(iceberg::CommitErrorKind::StateUnknown);
        let Failed::Iceberg(cause) = answered("502 Bad Gateway", page) else {
            unreachable!()
        };
        let lost = ctx(
            "could not commit",
            iceberg::Error::new(unknown, "The state is unknown.").with_source(cause),
        );
        assert_eq!(
            lost.to_string(),
            "could not commit: The state is unknown: the server answered 502 Bad Gateway"
        );
        assert_eq!(lost.answer.unwrap().code(), Some(502));

        // A body can echo what was sent.
        let echo = ctx("no", answered("400 Bad Request", "client_secret=hunter2"));
        assert_eq!(echo.answer.unwrap().body, "client_secret=<redacted>");
    }

    #[test]
    fn the_message_of_a_server_is_found_in_the_usual_forms() {
        let found = |body| server_message(body).unwrap_or_default();
        assert_eq!(
            found(r#"{"error": "invalid_client", "error_description": "unknown id"}"#),
            "unknown id (invalid_client)"
        );
        assert_eq!(found(r#"{"error": "invalid_client"}"#), "invalid_client");
        assert_eq!(found(r#"{"error": {"message": "no", "code": 1}}"#), "no");
        assert_eq!(found(r#"{"Message": "expired"}"#), "expired");
        for nothing in [
            "",
            "<html>",
            "[]",
            "{}",
            r#"{"error": {}}"#,
            r#"{"error": 3}"#,
        ] {
            assert_eq!(server_message(nothing), None, "{nothing}");
        }
    }

    #[test]
    fn tables_and_namespaces_have_their_plain_names() {
        let ns = iceberg::NamespaceIdent::from_strs(["db", "raw"]).unwrap();
        let table = iceberg::TableIdent::new(ns.clone(), "t".to_string());
        assert_eq!(
            plain_names(&format!("No such table: {table:?}, in {ns:?}.")),
            "No such table: db.raw.t, in db.raw."
        );
        for text in [
            "No such table",
            "NamespaceIdent([",
            "TableIdent { namespace: db",
        ] {
            assert_eq!(plain_names(text), text);
        }
    }

    #[test]
    fn context_that_is_not_an_answer_follows_the_message() {
        // `code` and `status` mean a response only when they hold one.
        let e = iceberg::Error::new(ErrorKind::DataInvalid, "bad manifest")
            .with_context("path", "/wh/m.avro")
            .with_context("status", "deleted");
        assert_eq!(
            ctx("scan failed", e).to_string(),
            "scan failed: bad manifest (path: /wh/m.avro, status: deleted)"
        );
    }

    #[test]
    fn who_may_not_and_what_cannot_be_done_are_kinds_of_their_own() {
        let kind = |e: iceberg::Error| ctx("x", e).kind();
        let says = |text: &str| kind(iceberg::Error::new(ErrorKind::Unexpected, text));
        for status in [
            "401 Unauthorized",
            "403 Forbidden",
            "419 <unknown status code>",
        ] {
            assert_eq!(ctx("x", answered(status, "")).kind(), Kind::NotAllowed);
        }
        assert_eq!(
            ctx("x", answered("400 Bad Request", "")).kind(),
            Kind::Other
        );
        assert_eq!(ctx("x", answered("503 Slow", "")).kind(), Kind::Other);
        // The token endpoint says it with 400 as well.
        let token = |error: &str| {
            iceberg::Error::new(ErrorKind::Unexpected, "refused")
                .with_context("code", "400 Bad Request")
                .with_context("json", format!(r#"{{"error": "{error}"}}"#))
        };
        assert_eq!(kind(token("invalid_client")), Kind::NotAllowed);
        assert_eq!(kind(token("invalid_scope")), Kind::Other);

        for text in [
            "PermissionDenied (persistent) at read, context: { service: s3 } => S3Error",
            &std::io::Error::from_raw_os_error(if cfg!(windows) { 5 } else { 13 }).to_string(),
            "failed to load signing credential, service: s3",
            "S3Error { code: \"ExpiredToken\" }",
        ] {
            assert_eq!(says(text), Kind::NotAllowed, "{text}");
        }
        for text in [
            "Unsupported table format version: 4",
            "Equality delete field id 3 is not in the scan schema",
        ] {
            assert_eq!(says(text), Kind::Unsupported, "{text}");
        }
        let unsupported = || iceberg::Error::new(ErrorKind::FeatureUnsupported, "no");
        assert_eq!(kind(unsupported()), Kind::Unsupported);
        let around =
            iceberg::Error::new(ErrorKind::Unexpected, "failed").with_source(unsupported());
        assert_eq!(kind(around), Kind::Unsupported);
        // Through a transaction and back.
        let through = ctx("x", unsupported()).into_iceberg();
        assert_eq!(kind(through), Kind::Unsupported);
        // What iceberg-rust knows for certain goes first.
        let missing = iceberg::Error::new(ErrorKind::TableNotFound, "no such table");
        assert_eq!(
            kind(missing.with_context("status", "403 Forbidden")),
            Kind::NotFound
        );
    }

    #[test]
    fn a_file_that_vanished_is_told_apart_from_a_table_that_did() {
        let advice = |text: &str| {
            let e = iceberg::Error::new(ErrorKind::Unexpected, text);
            ctx("scan failed", e.with_context("data_file", "/wh/a.parquet")).to_string()
        };
        for text in [
            "Failed to open file: No such file or directory (os error 2)",
            "NotFound (permanent) at read, context: { service: s3 } => S3Error",
        ] {
            assert!(advice(text).contains("icebergr_reload()"), "{text}");
        }
        assert!(!advice("Failed to open file: too many open files").contains("icebergr_reload()"));
    }

    #[test]
    fn the_kind_is_known_through_wrappers() {
        let missing = || iceberg::Error::new(ErrorKind::TableNotFound, "no such table");
        assert_eq!(ctx("x", missing()).kind(), Kind::NotFound);
        assert_eq!(ctx("x", Failed::Iceberg(missing())).kind(), Kind::NotFound);
        let arrow = arrow_schema::ArrowError::ExternalError(Box::new(missing()));
        assert_eq!(ctx("x", arrow).kind(), Kind::NotFound);
        let conflict = ErrorKind::Commit(iceberg::CommitErrorKind::Conflict);
        assert_eq!(
            ctx("x", iceberg::Error::new(conflict, "")).kind(),
            Kind::Conflict
        );
        let stopped = Failed::Stopped(Stopped::TimedOut(3));
        assert_eq!(ctx("x", stopped).kind(), Kind::TimedOut);
        let interrupted = ctx("could not list", Failed::Stopped(Stopped::Interrupted));
        assert_eq!(interrupted.kind(), Kind::Interrupted);
        assert_eq!(interrupted.to_string(), "interrupted");
    }
}
