//! Iceberg properties as driver options.

use std::collections::HashMap;

use iceberg::io::*;
use iceberg::{Error, ErrorKind, Result};

type Properties = HashMap<String, String>;

fn is_true(properties: &Properties, key: &str) -> bool {
    properties.get(key).is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "t" | "1" | "on"))
}

/// The options for a store with this scheme. Catalogs put all their properties
/// here, so unrelated ones are ignored. Storage properties that cannot be
/// honoured are errors: dropping e.g. encryption silently would be harmful.
pub(crate) fn for_driver(scheme: &str, properties: &Properties) -> Result<Vec<(String, String)>> {
    let mut options = match scheme {
        "s3" | "s3a" => s3(properties)?,
        "gs" => untranslated("gcs.", properties)?,
        "az" | "abfs" | "abfss" => untranslated("adls.", properties)?,
        _ => HashMap::new(),
    };
    let direct = properties.iter().filter_map(|(k, v)| Some((k.strip_prefix("osi.")?.to_string(), v.clone())));
    options.extend(direct);
    Ok(options.into_iter().collect())
}

fn unsupported(message: String) -> Error {
    Error::new(ErrorKind::FeatureUnsupported, message)
}

fn untranslated(prefix: &str, properties: &Properties) -> Result<HashMap<String, String>> {
    match properties.keys().filter(|k| k.starts_with(prefix)).min() {
        None => Ok(HashMap::new()),
        Some(k) => Err(unsupported(format!("property {k} is not translated yet; pass driver options as osi.<option>"))),
    }
}

fn s3(properties: &Properties) -> Result<HashMap<String, String>> {
    let mut options = HashMap::new();
    let mut set = |name: &str, value: &str| options.insert(name.to_string(), value.to_string());
    for (key, name) in [
        (S3_ENDPOINT, "endpoint"),
        (S3_ACCESS_KEY_ID, "access_key_id"),
        (S3_SECRET_ACCESS_KEY, "secret_access_key"),
        (S3_SESSION_TOKEN, "session_token"),
        (S3_REGION, "region"),
        (CLIENT_REGION, "region"), // last, since it takes precedence
    ] {
        if let Some(v) = properties.get(key) {
            set(name, v);
        }
    }
    // Iceberg's default is virtual-hosted addressing.
    set("path_style", if is_true(properties, S3_PATH_STYLE_ACCESS) { "true" } else { "false" });
    if is_true(properties, S3_ALLOW_ANONYMOUS) {
        set("anonymous", "true");
    }
    // Iceberg has no separate switch for this: an http:// endpoint is the choice.
    if properties.get(S3_ENDPOINT).is_some_and(|e| e.to_ascii_lowercase().starts_with("http://")) {
        set("allow_http", "true");
    }

    let encrypts = properties.get(S3_SSE_TYPE).is_some_and(|v| !v.eq_ignore_ascii_case("none"));
    if encrypts {
        return Err(unsupported(format!("{S3_SSE_TYPE} is not supported")));
    }
    if properties.contains_key(S3_ASSUME_ROLE_ARN) {
        return Err(unsupported(format!("{S3_ASSUME_ROLE_ARN} is not supported")));
    }
    // With explicit credentials the driver never looks for others anyway.
    let explicit = properties.contains_key(S3_ACCESS_KEY_ID) || is_true(properties, S3_ALLOW_ANONYMOUS);
    for key in [S3_DISABLE_EC2_METADATA, S3_DISABLE_CONFIG_LOAD] {
        if is_true(properties, key) && !explicit {
            return Err(unsupported(format!("{key} is only supported with explicit credentials")));
        }
    }
    Ok(options)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(scheme: &str, properties: &[(&str, &str)]) -> Result<Vec<(String, String)>> {
        let properties = properties.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let mut options = for_driver(scheme, &properties)?;
        options.sort();
        Ok(options)
    }

    fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn s3_properties() {
        assert_eq!(options("s3", &[]).unwrap(), pairs(&[("path_style", "false")]));
        let translated = options(
            "s3",
            &[
                ("warehouse", "s3://b/w"),
                ("s3.endpoint", "http://localhost:9000"),
                ("s3.access-key-id", "k"),
                ("s3.secret-access-key", "s"),
                ("s3.region", "ignored"),
                ("client.region", "eu-west-1"),
                ("s3.path-style-access", "True"),
                ("s3.disable-ec2-metadata", "true"),
                ("s3.sse.type", "none"),
                ("osi.max_retries", "1"),
            ],
        );
        let expected = [
            ("access_key_id", "k"),
            ("allow_http", "true"),
            ("endpoint", "http://localhost:9000"),
            ("max_retries", "1"),
            ("path_style", "true"),
            ("region", "eu-west-1"),
            ("secret_access_key", "s"),
        ];
        assert_eq!(translated.unwrap(), pairs(&expected));
    }

    #[test]
    fn what_cannot_be_honoured_is_an_error() {
        for (scheme, key, value) in [
            ("s3", "s3.sse.type", "kms"),
            ("s3", "client.assume-role.arn", "arn"),
            ("s3", "s3.disable-ec2-metadata", "true"),
            ("gs", "gcs.oauth2.token", "t"),
            ("abfss", "adls.account-key", "k"),
        ] {
            let e = options(scheme, &[(key, value)]).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::FeatureUnsupported);
            assert!(e.to_string().contains(key), "{e}");
        }
        // Properties of other services do not matter, and options always work.
        assert_eq!(options("file", &[("s3.sse.type", "kms")]).unwrap(), []);
        assert_eq!(options("gs", &[("osi.bearer_token", "t")]).unwrap(), pairs(&[("bearer_token", "t")]));
    }
}
