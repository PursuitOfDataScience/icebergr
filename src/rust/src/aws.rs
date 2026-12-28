//! AWS's own REST catalogs: Glue's, and that of S3 Tables.
//!
//! They take a signature on each request, made with the user's AWS key in the way that AWS
//! calls SigV4. iceberg-rust makes those with AWS's SDK, which is some sixty more crates. The
//! client for S3 signs requests too, so a build that has it has what this needs, `reqsign`.
//!
//! A signature is for one address and lasts a quarter of an hour. So a signed request follows
//! no redirect (see `http.rs`), and one that is sent again is signed again.

use std::collections::HashMap;

use iceberg::{Error, ErrorKind, Result};
use iceberg_catalog_rest::REST_CATALOG_PROP_AUTH_TYPE;

type Props = HashMap<String, String>;

/// Whether to sign, as Java and PyIceberg have called it for longer than `rest.auth.type`.
const ENABLED: &str = "rest.sigv4-enabled";
const NAME: &str = "rest.signing-name";
const REGION: &str = "rest.signing-region";

/// What `NAME` is unless somebody says so: AWS's gateway, behind which others put a catalog.
const GATEWAY: &str = "execute-api";

/// The service and the region that the requests to a catalog are signed for.
#[derive(Debug, Clone, PartialEq)]
pub struct Signing {
    service: String,
    region: String,
    /// Whether the catalog is one of AWS's, which has no use for the token of another.
    amazons: bool,
}

/// How to sign the requests to the catalog with these properties, or `None` if it wants none.
///
/// The address is enough to tell if it is one of AWS's own.
pub fn signing(props: &Props) -> Result<Option<Signing>> {
    let place = given(props, "uri").and_then(place);
    let amazons = place
        .as_ref()
        .is_some_and(|(service, _)| matches!(service.as_str(), "glue" | "s3tables"));
    let wanted = match (
        given(props, REST_CATALOG_PROP_AUTH_TYPE),
        given(props, ENABLED),
    ) {
        (Some(how), _) => how.eq_ignore_ascii_case("sigv4"),
        (None, Some(on)) => on.eq_ignore_ascii_case("true"),
        (None, None) => amazons,
    };
    if !wanted {
        return Ok(None);
    }
    let (service, region) = place.unzip();
    let from_env = || {
        ["AWS_REGION", "AWS_DEFAULT_REGION"]
            .iter()
            .find_map(|v| std::env::var(v).ok())
    };
    let region = given(props, REGION)
        .map(str::to_string)
        .or(region)
        .or_else(from_env);
    let region = region.filter(|region| !region.is_empty()).ok_or_else(|| {
        let what = format!(
            "requests to this catalog are to be signed, and nobody has said for which region of \
             AWS. Give icebergr_catalog() the property `{REGION}`, such as \"us-east-1\""
        );
        Error::new(ErrorKind::PreconditionFailed, what)
    })?;
    Ok(Some(Signing {
        service: given(props, NAME)
            .map(str::to_string)
            .or(service)
            .unwrap_or_else(|| GATEWAY.to_string()),
        region,
        amazons,
    }))
}

impl Signing {
    /// The region that the catalog's tables are in, as far as that is known.
    #[cfg(feature = "s3")]
    pub fn region_of_tables(&self) -> Option<&str> {
        self.amazons.then_some(&self.region)
    }
}

/// The property `key`, unless it is blank.
fn given<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    props.get(key).map(|v| v.trim()).filter(|v| !v.is_empty())
}

/// The service and the region in an address of AWS's, such as
/// `https://glue.us-east-1.amazonaws.com/iceberg`.
fn place(uri: &str) -> Option<(String, String)> {
    let url = reqwest::Url::parse(uri).ok()?;
    let host = url.host_str()?;
    let names = [
        ".amazonaws.com",
        ".amazonaws.com.cn",
        ".amazonaws.eu",
        ".api.aws",
        ".api.amazonwebservices.com.cn",
    ];
    let names = names.iter().find_map(|domain| host.strip_suffix(domain))?;
    // An address in the user's own network: `vpce-0a1b.glue.us-east-1.vpce.amazonaws.com`.
    let names = names.strip_suffix(".vpce").unwrap_or(names);
    let (rest, region) = names.rsplit_once('.')?;
    let service = rest.rsplit('.').next()?;
    let service = service.strip_suffix("-fips").unwrap_or(service);
    Some((service.to_string(), region.to_string()))
}

#[cfg(feature = "s3")]
pub use signs::Signs;

#[cfg(feature = "s3")]
mod signs {
    use std::fmt::{Debug, Formatter};
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use iceberg::io::{
        S3_ASSUME_ROLE_ARN, S3_ASSUME_ROLE_EXTERNAL_ID, S3_ASSUME_ROLE_SESSION_NAME,
    };
    use iceberg_catalog_rest::{AuthManager, AuthSession, HttpClient, HttpRequest};
    use reqsign_aws_v4::{
        AssumeRoleCredentialProvider, Credential, DefaultCredentialProvider, PercentEncodingMode,
        RequestSigner, StaticCredentialProvider,
    };
    use reqsign_core::hash::hex_sha256;
    use reqsign_core::{Context, HttpSend, OsEnv, ProvideCredentialDyn, Signer};
    use reqsign_file_read_tokio::TokioFileRead;
    use reqwest::header::{AUTHORIZATION, HeaderValue};

    use super::*;
    use crate::auth::SignIn;

    /// How a catalog behind AWS's gateway wants to be signed in to besides.
    const BESIDES: &str = "rest.auth.sigv4.delegate-auth-type";

    /// The headers that a signature leaves out, since something on the way may change them.
    /// Java leaves out the same.
    const UNSIGNED: [&str; 6] = [
        "connection",
        "expect",
        "transfer-encoding",
        "user-agent",
        "x-amzn-trace-id",
        "x-forwarded-for",
    ];

    /// Signs in to a catalog of AWS's, or to one behind its gateway.
    pub struct Signs {
        signing: Signing,
        signer: Signer<Credential>,
        besides: SignIn,
    }

    impl Debug for Signs {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Signs").finish_non_exhaustive()
        }
    }

    impl Signs {
        /// `props` are the user's. `guard` is that of `SignIn`.
        pub fn new(signing: Signing, props: &Props, guard: bool) -> Result<Self> {
            let context = Context::new()
                .with_file_read(TokioFileRead)
                .with_http_send(Sender::new()?)
                .with_env(OsEnv);
            Self::within(context, signing, props, guard)
        }

        fn within(context: Context, signing: Signing, props: &Props, guard: bool) -> Result<Self> {
            let get = |key: &str| given(props, key);
            let own: Arc<dyn ProvideCredentialDyn<Credential = Credential>> =
                match (get("rest.access-key-id"), get("rest.secret-access-key")) {
                    (Some(id), Some(secret)) => {
                        let key = StaticCredentialProvider::new(id, secret);
                        Arc::new(match get("rest.session-token") {
                            Some(token) => key.with_session_token(token),
                            None => key,
                        })
                    }
                    (None, None) => Arc::new(DefaultCredentialProvider::new()),
                    _ => {
                        return Err(Error::new(
                            ErrorKind::PreconditionFailed,
                            "`rest.access-key-id` and `rest.secret-access-key` are of use only \
                             together, and one of them is missing",
                        ));
                    }
                };
            let signer = |key, service: &str| {
                let sign = RequestSigner::new(service, &signing.region);
                Signer::new(context.clone(), key, sign)
            };
            let key: Arc<dyn ProvideCredentialDyn<Credential = Credential>> =
                match get(S3_ASSUME_ROLE_ARN) {
                    None => own,
                    Some(role) => {
                        let role =
                            AssumeRoleCredentialProvider::new(role.to_string(), signer(own, "sts"))
                                .with_region(signing.region.clone())
                                .with_regional_sts_endpoint();
                        let role = match get(S3_ASSUME_ROLE_EXTERNAL_ID) {
                            Some(id) => role.with_external_id(id.to_string()),
                            None => role,
                        };
                        Arc::new(match get(S3_ASSUME_ROLE_SESSION_NAME) {
                            Some(name) => role.with_role_session_name(name.to_string()),
                            None => role,
                        })
                    }
                };
            Ok(Self {
                signer: signer(key, &signing.service),
                besides: if signing.amazons {
                    SignIn::without_token(guard)
                } else {
                    SignIn::new(guard)
                },
                signing,
            })
        }

        /// `props` can have what the server said about its own signature.
        fn session(&self, besides: Arc<dyn AuthSession>, props: &Props) -> Session {
            let service = given(props, NAME).unwrap_or(&self.signing.service);
            let region = given(props, REGION).unwrap_or(&self.signing.region);
            let sign = RequestSigner::new(service, region)
                .with_percent_encoding_mode(PercentEncodingMode::Double);
            Session {
                besides,
                signer: self.signer.clone().with_request_signer(sign),
            }
        }
    }

    /// The properties for whoever signs in besides.
    fn for_besides(props: &Props) -> Props {
        let mut props = props.clone();
        match props.get(BESIDES).cloned() {
            Some(how) => props.insert(REST_CATALOG_PROP_AUTH_TYPE.to_string(), how),
            None => props.remove(REST_CATALOG_PROP_AUTH_TYPE),
        };
        props
    }

    #[async_trait]
    impl AuthManager for Signs {
        async fn init_session(
            &self,
            client: &HttpClient,
            props: &Props,
        ) -> Result<Box<dyn AuthSession>> {
            let others = for_besides(props);
            let besides = self.besides.init_session(client, &others).await?;
            Ok(Box::new(self.session(besides.into(), props)))
        }

        async fn catalog_session(
            &self,
            client: &HttpClient,
            props: &Props,
        ) -> Result<Arc<dyn AuthSession>> {
            let others = for_besides(props);
            let besides = self.besides.catalog_session(client, &others).await?;
            Ok(Arc::new(self.session(besides, props)))
        }

        fn signs_requests(&self) -> bool {
            true
        }
    }

    struct Session {
        besides: Arc<dyn AuthSession>,
        signer: Signer<Credential>,
    }

    impl Debug for Session {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Session").finish_non_exhaustive()
        }
    }

    #[async_trait]
    impl AuthSession for Session {
        async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
            self.besides.authenticate(request).await?;
            sign(request, &self.signer).await
        }
    }

    async fn sign(request: &mut HttpRequest, signer: &Signer<Credential>) -> Result<()> {
        let odd = || Error::new(ErrorKind::DataInvalid, "the request cannot be signed");
        // Without all of its body, that is. The client has no such request so far.
        let body = request.body().as_bytes().ok_or_else(odd)?;
        let hash = HeaderValue::from_str(&hex_sha256(body)).map_err(|e| odd().with_source(e))?;
        let headers = request.headers_mut();
        // The signature takes this header, and a gateway knows to look for a token there.
        if let Some(mut token) = headers.remove(AUTHORIZATION) {
            token.set_sensitive(true);
            headers.insert("original-authorization", token);
        }
        for ours in ["x-amz-date", "x-amz-security-token"] {
            headers.remove(ours);
        }
        headers.insert("x-amz-content-sha256", hash);

        let whole = http::Request::builder()
            .method(request.method())
            .uri(request.url_str())
            .body(());
        let mut parts = whole.map_err(|e| odd().with_source(e))?.into_parts().0;
        parts.headers = request.headers().clone();
        for name in UNSIGNED {
            parts.headers.remove(name);
        }
        signer.sign(&mut parts, None).await.map_err(|e| {
            let what = match e.kind() {
                reqsign_core::ErrorKind::CredentialInvalid => {
                    "found no AWS key to sign the request with"
                }
                _ => "could not sign the request",
            };
            Error::new(ErrorKind::PreconditionFailed, what).with_source(e)
        })?;
        for made in ["authorization", "x-amz-date", "x-amz-security-token"] {
            if let Some(value) = parts.headers.remove(made) {
                request.headers_mut().insert(made, value);
            }
        }
        Ok(())
    }

    /// Fetches a key where one is to be had for asking: from AWS's sign-in, or from the
    /// computer in AWS's own network that this may be.
    #[derive(Debug)]
    struct Sender {
        client: reqwest::Client,
        /// The addresses without encryption are on this computer or the one it runs on, and no
        /// proxy is to stand between.
        near: reqwest::Client,
    }

    impl Sender {
        fn new() -> Result<Self> {
            let client = || {
                crate::http::signed()
                    // On any other computer nobody answers there.
                    .connect_timeout(Duration::from_secs(2))
                    .timeout(Duration::from_secs(10))
            };
            Ok(Self {
                client: client().build()?,
                near: client().no_proxy().build()?,
            })
        }
    }

    impl HttpSend for Sender {
        async fn http_send(
            &self,
            request: http::Request<Bytes>,
        ) -> reqsign_core::Result<http::Response<Bytes>> {
            let failed = |e: reqwest::Error| {
                // Without its address, which can hold a token.
                reqsign_core::Error::unexpected("could not ask for an AWS key")
                    .with_source(e.without_url())
            };
            let client = match request.uri().scheme_str() {
                Some("http") => &self.near,
                _ => &self.client,
            };
            let request = reqwest::Request::try_from(request).map_err(failed)?;
            let response = client.execute(request).await.map_err(failed)?;
            let mut answer = http::Response::new(Bytes::new());
            *answer.status_mut() = response.status();
            *answer.headers_mut() = response.headers().clone();
            *answer.body_mut() = response.bytes().await.map_err(failed)?;
            Ok(answer)
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Mutex;

        use super::*;

        /// AWS's service that gives out keys to a role, and what it was asked.
        #[derive(Debug, Clone, Default)]
        struct Sts(Arc<Mutex<Vec<String>>>);

        impl HttpSend for Sts {
            async fn http_send(
                &self,
                request: http::Request<Bytes>,
            ) -> reqsign_core::Result<http::Response<Bytes>> {
                let signed = request.headers()[AUTHORIZATION].to_str().unwrap();
                let asked = format!("{} {signed}", request.uri());
                self.0.lock().unwrap().push(asked);
                let answer = "<AssumeRoleResponse><AssumeRoleResult><Credentials>\
                     <AccessKeyId>ASIDROLEROLEROLEROLE</AccessKeyId><SecretAccessKey>other</SecretAccessKey>\
                     <SessionToken>session</SessionToken>\
                     <Expiration>2100-01-01T00:00:00Z</Expiration>\
                     </Credentials></AssumeRoleResult></AssumeRoleResponse>";
                Ok(http::Response::new(Bytes::from(answer)))
            }
        }

        #[tokio::test]
        async fn a_role_is_taken_on_with_the_key_that_there_is() {
            let role = "arn:aws:iam::123456789012:role/reader";
            let props: Props = [
                ("uri", "https://glue.eu-west-1.amazonaws.com/iceberg"),
                ("rest.access-key-id", "AKIDUSER"),
                ("rest.secret-access-key", "secret"),
                (S3_ASSUME_ROLE_ARN, role),
                (S3_ASSUME_ROLE_EXTERNAL_ID, "some-id"),
                (S3_ASSUME_ROLE_SESSION_NAME, "from-r"),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .into();
            let sts = Sts::default();
            let context = Context::new().with_http_send(sts.clone());
            let signing = signing(&props).unwrap().unwrap();
            let signs = Signs::within(context, signing, &props, false).unwrap();
            crate::http::prepare();
            let client = reqwest::Client::new();
            let signed = async || {
                let request = client.get("https://glue.eu-west-1.amazonaws.com/iceberg/v1/config");
                let mut request = HttpRequest::new(request.build().unwrap());
                sign(&mut request, &signs.signer).await.unwrap();
                let get = |name: &str| request.headers()[name].to_str().unwrap().to_string();
                (get("authorization"), get("x-amz-security-token"))
            };
            // The key is used for as long as it lasts.
            for _ in 0..2 {
                let (signature, token) = signed().await;
                assert!(
                    signature.contains("Credential=ASIDROLEROLEROLEROLE/"),
                    "{signature}"
                );
                assert!(signature.contains("/eu-west-1/glue/aws4_request"));
                assert_eq!(token, "session");
            }
            let asked = sts.0.lock().unwrap().clone();
            assert_eq!(asked.len(), 1);
            assert!(asked[0].starts_with("https://sts.eu-west-1.amazonaws.com/?"));
            assert!(asked[0].contains("role%2Freader"), "{}", asked[0]);
            assert!(asked[0].contains("ExternalId=some-id"));
            assert!(asked[0].contains("RoleSessionName=from-r"));
            assert!(asked[0].contains("Credential=AKIDUSER/"));
            assert!(asked[0].contains("/eu-west-1/sts/aws4_request"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(pairs: &[(&str, &str)]) -> Props {
        let pairs = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        pairs.collect()
    }

    fn found(pairs: &[(&str, &str)]) -> Option<(String, String, bool)> {
        let signing = signing(&with(pairs)).unwrap()?;
        Some((signing.service, signing.region, signing.amazons))
    }

    #[test]
    fn the_catalogs_of_aws_are_known_by_their_address() {
        for (uri, service, region) in [
            (
                "https://glue.us-east-1.amazonaws.com/iceberg",
                "glue",
                "us-east-1",
            ),
            (
                "https://GLUE.us-east-1.amazonaws.com:443/iceberg",
                "glue",
                "us-east-1",
            ),
            (
                "https://glue-fips.us-gov-west-1.api.aws/iceberg",
                "glue",
                "us-gov-west-1",
            ),
            (
                "https://glue.cn-north-1.amazonaws.com.cn/iceberg",
                "glue",
                "cn-north-1",
            ),
            (
                "https://vpce-0a1b-2c.glue.eu-west-3.vpce.amazonaws.com/iceberg",
                "glue",
                "eu-west-3",
            ),
            (
                "https://s3tables.eu-west-1.amazonaws.com/iceberg",
                "s3tables",
                "eu-west-1",
            ),
        ] {
            let expected = (service.to_string(), region.to_string(), true);
            assert_eq!(found(&[("uri", uri)]), Some(expected), "{uri}");
        }
        for uri in [
            "https://catalog.example.com",
            "https://glue.us-east-1.amazonaws.com.example.com/iceberg",
            "https://example.com/glue.us-east-1.amazonaws.com",
            "https://a1b2.execute-api.us-east-1.amazonaws.com/prod",
            "https://amazonaws.com",
            "not an address",
        ] {
            assert_eq!(found(&[("uri", uri)]), None, "{uri}");
        }
    }

    #[test]
    fn the_user_has_the_last_word_on_signing() {
        let glue = ("uri", "https://glue.us-east-1.amazonaws.com/iceberg");
        // Glue takes a token too.
        assert_eq!(found(&[glue, ("rest.auth.type", "oauth2")]), None);
        assert_eq!(found(&[glue, ("rest.sigv4-enabled", "false")]), None);
        let region = ("rest.signing-region", "eu-west-1");
        assert_eq!(found(&[glue, region]).unwrap().1, "eu-west-1");

        let own = ("uri", "https://catalog.example.com");
        for on in [("rest.sigv4-enabled", "TRUE"), ("rest.auth.type", "SigV4")] {
            let expected = ("execute-api".to_string(), "eu-west-1".to_string(), false);
            assert_eq!(found(&[own, region, on]), Some(expected));
        }
        let on = ("rest.sigv4-enabled", "true");
        let gateway = (
            "uri",
            "https://a1b2.execute-api.us-west-2.amazonaws.com/prod",
        );
        let expected = ("execute-api".to_string(), "us-west-2".to_string(), false);
        assert_eq!(found(&[gateway, on]), Some(expected));
        let named = found(&[own, region, on, ("rest.signing-name", "lakehouse")]);
        assert_eq!(named.unwrap().0, "lakehouse");
    }
}
