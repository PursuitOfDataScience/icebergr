//! The HTTP stack: what a process sets up once, and the client catalogs use.
//!
//! reqwest is compiled with `rustls-no-provider`, because its plain `rustls`
//! feature brings in aws-lc, a C library that would add 4.5 MB to the source
//! package. That leaves the choice of a TLS provider to the program, and reqwest
//! panics when the first client is built if nobody made one. opendal has a
//! similar rule: it registers its HTTP transport from a constructor that runs
//! before `main`, which the linker drops from a static library unless link-time
//! optimisation happens to keep it, and then every request to object storage
//! fails with "default HTTP transport is not installed". Both are therefore
//! installed here, in the order they need each other.

use std::sync::Once;

/// How many redirects one request may follow.
const MAX_REDIRECTS: usize = 5;

/// Install the TLS provider, and object storage's HTTP transport where this
/// build has it. Cheap to call again.
pub fn prepare() {
    static READY: Once = Once::new();
    READY.call_once(|| {
        // rustls marks this provider deprecated because it has no post-quantum
        // key exchange. The alternative is aws-lc, whose size is the reason for
        // this module. An error says that this process already has a provider,
        // which is all that is needed.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        #[cfg(feature = "opendal-storage")]
        opendal::install_default();
    });
}

/// The client for REST catalogs, which never carries a request to another
/// address.
///
/// reqwest follows a redirect anywhere. It drops `Authorization` when the host
/// changes, but not the headers a user sets with `header.*` properties, and a 307
/// or 308 on the token endpoint resends the body, which holds the client secret.
/// So a mistyped address, or an open redirect on a proxy, was enough to hand a
/// credential to somebody else, over plain http if they asked for it. Only a
/// redirect that keeps the scheme, host and port is followed.
pub fn client() -> reqwest::Result<reqwest::Client> {
    let policy = reqwest::redirect::Policy::custom(|attempt| {
        let next = attempt.url().origin();
        let same = attempt
            .previous()
            .first()
            .is_some_and(|first| first.origin() == next);
        if !same {
            // The origin alone: a redirect's path and query can carry a token.
            let to = next.ascii_serialization();
            attempt.error(format!(
                "refused to follow a redirect to another address, {to}, because the \
                 request carries credentials"
            ))
        } else if attempt.previous().len() > MAX_REDIRECTS {
            attempt.error("too many redirects")
        } else {
            attempt.follow()
        }
    });
    builder().redirect(policy).build()
}

fn builder() -> reqwest::ClientBuilder {
    prepare();
    reqwest::Client::builder().user_agent(concat!("icebergr/", env!("CARGO_PKG_VERSION")))
}

/// The client for requests with a signature, which is for one address, so that none is
/// followed to another.
#[cfg(feature = "s3")]
pub fn signed() -> reqwest::ClientBuilder {
    builder().redirect(reqwest::redirect::Policy::custom(|attempt| {
        let to = attempt.url().origin().ascii_serialization();
        attempt.error(format!(
            "refused to follow a redirect to {to}, because the request is signed for the address \
             it was sent to"
        ))
    }))
}

/// Make sure that an HTTP client can be made on this machine, which may have no root
/// certificates. A storage backend makes its own, and panics if it cannot.
#[cfg(feature = "opendal-storage")]
pub fn check() -> reqwest::Result<()> {
    static WORKS: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    if WORKS.get().is_none() {
        client()?;
        let _ = WORKS.set(());
    }
    Ok(())
}

/// The scheme, host and port of `url`, if a request there would be readable on the way:
/// plain http to another computer.
pub fn cleartext_origin(url: &str) -> Option<String> {
    let url = reqwest::Url::parse(url).ok()?;
    if url.scheme() != "http" {
        return None;
    }
    let host = url.host_str()?;
    let local = match host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
        Ok(ip) => ip.is_loopback() || ip.is_unspecified(),
        Err(_) => host == "localhost",
    };
    (!local).then(|| url.origin().ascii_serialization())
}

#[cfg(test)]
mod tests {
    use super::cleartext_origin;

    #[test]
    fn only_plain_http_to_another_computer_is_in_the_clear() {
        for url in [
            "https://catalog.example.com/v1",
            "http://localhost:8181",
            "http://LOCALHOST",
            "http://127.0.0.2:8181/v1",
            "http://[::1]:8181",
            "s3://bucket/key",
            "a name",
        ] {
            assert_eq!(cleartext_origin(url), None, "{url}");
        }
        for (url, origin) in [
            ("http://catalog.internal/v1", "http://catalog.internal"),
            ("HTTP://u:p@10.0.0.7:8181/v1", "http://10.0.0.7:8181"),
            (
                "http://localhost.evil.example",
                "http://localhost.evil.example",
            ),
        ] {
            assert_eq!(cleartext_origin(url).as_deref(), Some(origin), "{url}");
        }
    }
}
