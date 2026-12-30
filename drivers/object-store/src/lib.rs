//! A native OSI driver over the `object_store` crate: S3, GCS, Azure, HTTP and
//! local files in one library, usable from any language through the C ABI.
//!
//! Option names are this driver's own (see README.md), not `object_store`'s, so
//! that another driver for the same service can accept the same options.

use std::str::FromStr;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey as S3};
use object_store::azure::{AzureConfigKey as Az, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey as Gcs};
use object_store::http::HttpBuilder;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use object_store::{ClientConfigKey, ClientOptions, Error, ObjectStore, Result, RetryConfig};
use object_store_abi_adapter::abi::*;
use object_store_abi_adapter::default_runtime;
use object_store_abi_adapter::v0_14::{StoreFactory, export_factory};
use url::Url;

type Opened = (Arc<dyn ObjectStore>, OsiCapabilities);

const CONDITIONAL_PUT: u64 = OsiCapabilities::PUT_CREATE | OsiCapabilities::PUT_UPDATE;

fn error(message: impl Into<String>) -> Error {
    Error::Generic { store: "osi_driver_object_store", source: message.into().into() }
}

// ---------------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------------

/// Options not used yet. Whatever is left at the end is unknown, and an error.
struct Options(Vec<(String, String)>);

impl Options {
    fn new(options: &[(String, String)]) -> Self {
        Self(options.to_vec())
    }

    fn take(&mut self, name: &str) -> Option<String> {
        let i = self.0.iter().position(|(k, _)| k == name)?;
        Some(self.0.remove(i).1)
    }

    fn take_parsed<T: FromStr>(&mut self, name: &str) -> Result<Option<T>> {
        // The value is left out of the message, in case it is a misplaced secret.
        self.take(name).map(|v| v.parse().map_err(|_| error(format!("invalid value for option {name:?}")))).transpose()
    }

    fn retry(&mut self) -> Result<RetryConfig> {
        let mut retry = RetryConfig::default();
        if let Some(n) = self.take_parsed("max_retries")? {
            retry.max_retries = n;
        }
        Ok(retry)
    }

    fn finish(self, scheme: &str) -> Result<()> {
        match self.0.first() {
            None => Ok(()),
            // `UnknownConfigurationKey` would be the right variant, but it reads
            // "for store 'S3' ..." and loses its status on the way to Rust hosts.
            Some((k, _)) => Err(error(format!("unknown option {k:?} for {scheme}://"))),
        }
    }
}

/// Client options every cloud store accepts, by their name in this driver.
const CLIENT_OPTIONS: [(&str, ClientConfigKey); 3] = [
    ("allow_http", ClientConfigKey::AllowHttp),
    ("timeout", ClientConfigKey::Timeout),
    ("connect_timeout", ClientConfigKey::ConnectTimeout),
];

/// Fills a cloud builder from the environment and then from options.
///
/// Explicit credentials are never combined with credentials from the
/// environment, where e.g. a leftover session token would invalidate them. Then
/// only the settings in `$shared` (region, endpoint, ...) are read from there.
macro_rules! configure {
    ($builder:ty, $key:ident, $env:literal, $url:expr, $options:expr,
     credentials: [$(($cname:literal, $ckey:expr)),* $(,)?],
     settings: [$(($sname:literal, $skey:expr)),* $(,)?],
     shared: $shared:pat $(,)?) => {{
        let options: &mut Options = $options;
        let mut credentials: Vec<($key, String)> = Vec::new();
        $(if let Some(v) = options.take($cname) { credentials.push(($ckey, v)); })*
        let mut builder = if credentials.is_empty() {
            <$builder>::from_env()
        } else {
            std::env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .filter(|(k, _)| k.starts_with($env))
                .filter_map(|(k, v)| Some((k.to_ascii_lowercase().parse::<$key>().ok()?, v)))
                .filter(|(k, _)| matches!(k, $shared))
                .fold(<$builder>::new(), |b, (k, v)| b.with_config(k, v))
        };
        for (k, v) in credentials {
            builder = builder.with_config(k, v);
        }
        $(if let Some(v) = options.take($sname) { builder = builder.with_config($skey, v); })*
        for (name, key) in CLIENT_OPTIONS {
            if let Some(v) = options.take(name) { builder = builder.with_config($key::Client(key), v); }
        }
        builder.with_retry(options.retry()?).with_url($url.as_str())
    }};
}

/// `object_store` refuses plain HTTP only after retrying for minutes, and
/// without naming the setting.
fn check_http(endpoint: Option<&str>, allow_http: Option<String>) -> Result<()> {
    let allowed = allow_http.is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "on" | "yes" | "y"));
    match endpoint {
        Some(e) if e.to_ascii_lowercase().starts_with("http://") && !allowed => {
            Err(error("the endpoint uses plain http; set allow_http=true to permit unencrypted requests"))
        }
        _ => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Stores
// ---------------------------------------------------------------------------

/// `http://host` as `http://bucket.host`; `object_store` leaves that to the caller.
fn with_bucket_host(endpoint: &str, bucket: &str) -> Result<String> {
    let mut url = Url::parse(endpoint).map_err(|e| error(format!("invalid endpoint: {e}")))?;
    let Some(url::Host::Domain(host)) = url.host() else {
        return Err(error("path_style=false needs an endpoint with a host name, not an IP address"));
    };
    if !host.starts_with(&format!("{bucket}.")) {
        let host = format!("{bucket}.{host}");
        url.set_host(Some(&host)).map_err(|e| error(format!("invalid endpoint: {e}")))?;
    }
    Ok(url.as_str().trim_end_matches('/').to_string())
}

fn open_s3(url: &Url, options: &mut Options) -> Result<Opened> {
    let conditional_put: Option<bool> = options.take_parsed("conditional_put")?;
    let path_style: Option<bool> = options.take_parsed("path_style")?;
    let mut endpoint = options.take("endpoint");
    let mut builder = configure!(
        AmazonS3Builder, S3, "AWS_", url, options,
        credentials: [
            ("access_key_id", S3::AccessKeyId),
            ("secret_access_key", S3::SecretAccessKey),
            ("session_token", S3::Token),
            ("anonymous", S3::SkipSignature),
        ],
        settings: [("region", S3::Region)],
        shared: S3::Region | S3::DefaultRegion | S3::Endpoint | S3::S3Endpoint | S3::Client(_),
    );
    if path_style == Some(false) && endpoint.is_none() {
        endpoint = builder.get_config_value(&S3::S3Endpoint).or_else(|| builder.get_config_value(&S3::Endpoint));
    }
    if let Some(mut e) = endpoint {
        if path_style == Some(false) {
            e = with_bucket_host(&e, url.host_str().unwrap_or_default())?;
        }
        // The S3-specific key, or AWS_ENDPOINT_URL_S3 would win over the option.
        builder = builder.with_config(S3::S3Endpoint, e);
    }
    if let Some(p) = path_style {
        builder = builder.with_virtual_hosted_style_request(!p);
    }
    if conditional_put == Some(false) {
        builder = builder.with_config(S3::ConditionalPut, "disabled");
    }
    let endpoint = builder.get_config_value(&S3::S3Endpoint).or_else(|| builder.get_config_value(&S3::Endpoint));
    check_http(endpoint.as_deref(), builder.get_config_value(&S3::Client(ClientConfigKey::AllowHttp)))?;

    // Amazon documents these guarantees. Another server might ignore
    // `If-None-Match` and overwrite, so there the user has to vouch for it.
    let mut caps = match conditional_put {
        Some(true) => CONDITIONAL_PUT,
        None if endpoint.is_none() => CONDITIONAL_PUT,
        _ => 0,
    };
    if endpoint.is_none() {
        caps |= OsiCapabilities::READ_AFTER_WRITE;
        // S3 Express directory buckets list in no particular order.
        if !url.host_str().unwrap_or_default().ends_with("--x-s3") {
            caps |= OsiCapabilities::LIST_SORTED;
        }
    }
    Ok((Arc::new(builder.build()?), OsiCapabilities(caps)))
}

fn open_gcs(url: &Url, options: &mut Options) -> Result<Opened> {
    let builder = configure!(
        GoogleCloudStorageBuilder, Gcs, "GOOGLE_", url, options,
        credentials: [
            ("service_account_file", Gcs::ServiceAccount),
            ("service_account_json", Gcs::ServiceAccountKey),
            ("bearer_token", Gcs::BearerToken),
            ("anonymous", Gcs::SkipSignature),
        ],
        settings: [("endpoint", Gcs::BaseUrl)],
        shared: Gcs::BaseUrl | Gcs::Client(_),
    );
    let endpoint = builder.get_config_value(&Gcs::BaseUrl);
    check_http(endpoint.as_deref(), builder.get_config_value(&Gcs::Client(ClientConfigKey::AllowHttp)))?;
    let caps = match endpoint {
        Some(_) => 0,
        None => {
            CONDITIONAL_PUT
                | OsiCapabilities::COPY_CREATE
                | OsiCapabilities::READ_AFTER_WRITE
                | OsiCapabilities::LIST_SORTED
        }
    };
    Ok((Arc::new(builder.build()?), OsiCapabilities(caps)))
}

fn open_azure(url: &Url, options: &mut Options) -> Result<Opened> {
    let builder = configure!(
        MicrosoftAzureBuilder, Az, "AZURE_", url, options,
        credentials: [
            ("account_key", Az::AccessKey),
            ("sas_token", Az::SasKey),
            ("bearer_token", Az::Token),
            ("tenant_id", Az::AuthorityId),
            ("client_id", Az::ClientId),
            ("client_secret", Az::ClientSecret),
            ("anonymous", Az::SkipSignature),
        ],
        settings: [("account_name", Az::AccountName), ("endpoint", Az::Endpoint)],
        shared: Az::AccountName | Az::Endpoint | Az::Client(_),
    );
    let endpoint = builder.get_config_value(&Az::Endpoint);
    check_http(endpoint.as_deref(), builder.get_config_value(&Az::Client(ClientConfigKey::AllowHttp)))?;
    let caps = match endpoint {
        Some(_) => 0,
        None => CONDITIONAL_PUT | OsiCapabilities::COPY_CREATE | OsiCapabilities::READ_AFTER_WRITE,
    };
    Ok((Arc::new(builder.build()?), OsiCapabilities(caps)))
}

fn open_http(url: &Url, options: &mut Options) -> Result<Opened> {
    // An http:// URL is an explicit choice, and this store sends no credentials.
    let mut client = ClientOptions::new().with_allow_http(url.scheme() == "http");
    for (name, key) in CLIENT_OPTIONS {
        if let Some(v) = options.take(name) {
            client = client.with_config(key, v);
        }
    }
    let origin = &url[..url::Position::BeforePath];
    let store = HttpBuilder::new().with_url(origin).with_client_options(client).with_retry(options.retry()?).build()?;
    Ok((Arc::new(store), OsiCapabilities(0)))
}

/// The directory is the root of the store, and has to exist.
fn open_file(url: &Url) -> Result<Opened> {
    let dir = url.to_file_path().map_err(|()| error("file URLs need an absolute path: file:///dir"))?;
    // Without cleanup, deleted keys leave empty directories that show up in listings.
    let store = LocalFileSystem::new_with_prefix(dir)?.with_automatic_cleanup(true);
    let caps = OsiCapabilities::PUT_CREATE
        | OsiCapabilities::COPY_CREATE
        | OsiCapabilities::ATOMIC_RENAME
        | OsiCapabilities::READ_AFTER_WRITE;
    Ok((Arc::new(store), OsiCapabilities(caps)))
}

fn open(url: &str, options: &[(String, String)]) -> Result<Opened> {
    // Errors must not repeat the URL, which may contain credentials.
    let url = Url::parse(url).map_err(|e| error(format!("invalid URL: {e}")))?;
    let scheme = url.scheme();
    let is_abfs = matches!(scheme, "abfs" | "abfss"); // abfss://container@account...
    if url.password().is_some() || (!url.username().is_empty() && !is_abfs) {
        return Err(error("credentials in URLs are not supported; pass them as options"));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(error("URLs with a query or fragment are not supported"));
    }

    let mut options = Options::new(options);
    // `anonymous=false` is the default, not a choice of credentials.
    if options.0.iter().any(|(k, _)| k == "anonymous") {
        if let Some(true) = options.take_parsed::<bool>("anonymous")? {
            options.0.push(("anonymous".into(), "true".into()));
        }
    }
    let (store, caps) = match scheme {
        "s3" | "s3a" => open_s3(&url, &mut options)?,
        "gs" => open_gcs(&url, &mut options)?,
        "az" | "abfs" | "abfss" => open_azure(&url, &mut options)?,
        "http" | "https" => open_http(&url, &mut options)?,
        "file" => open_file(&url)?,
        _ => return Err(error(format!("unsupported scheme {scheme:?}"))),
    };
    options.finish(scheme)?;

    // s3://bucket/some/prefix is a store rooted at that prefix.
    let prefix = if scheme == "file" { Path::default() } else { Path::from_url_path(url.path())? };
    if prefix.as_ref().is_empty() {
        return Ok((store, caps));
    }
    Ok((Arc::new(PrefixStore::new(store, prefix)), caps))
}

struct Driver;

impl StoreFactory for Driver {
    fn schemes(&self) -> &str {
        "s3,s3a,gs,az,abfs,abfss,http,https,file"
    }

    fn new_store(&self, url: &str, options: &[(String, String)]) -> BoxFuture<'static, Result<Opened>> {
        let (url, options) = (url.to_string(), options.to_vec());
        async move { open(&url, &options) }.boxed()
    }
}

/// The driver entry point (see `OSI_FACTORY_SYMBOL`).
///
/// # Safety
/// `out` must be valid for writing an `OsiStoreFactory`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn osi_get_store_factory_v1(out: *mut OsiStoreFactory) -> OsiStatus {
    unsafe { out.write(export_factory(Arc::new(Driver), default_runtime())) };
    OsiStatus::OK
}
