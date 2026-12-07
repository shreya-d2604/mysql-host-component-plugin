//! A binding's config, read into [`Settings`].
//!
//! The model is the `wasmcloud:postgres` host plugin's: a `url` says where the
//! server is, who logs in and how, and `database` picks the database. The host
//! lays the workload's config over the operator's before the plugin sees it.
//! The URL holds the password, so it is never quoted in an error or a log line.

use std::collections::HashMap;

use anyhow::{Context as _, bail, ensure};
use sqlx::ConnectOptions as _;
use sqlx::mysql::MySqlConnectOptions;
use url::Url;

/// `mysql://user:password@host:3306?sslmode=require&pool_size=10`. Required.
const URL: &str = "url";
/// The database the binding's statements run in. Required unless the URL names
/// one.
const DATABASE: &str = "database";
/// A certificate authority, in PEM, to trust beside the public ones.
const SSL_CA: &str = "ssl_ca";
/// The most rows one query returns.
const MAX_ROWS: &str = "max_rows";

/// URL parameter: the most connections the binding's pool opens.
const POOL_SIZE: &str = "pool_size";
/// URL parameter: whether to use TLS.
const SSL_MODE: &str = "sslmode";

const DEFAULT_POOL_SIZE: u32 = 10;
const DEFAULT_MAX_ROWS: u32 = 10_000;

/// Where one binding connects, as whom, and its limits. No `Debug`, so the
/// password cannot be formatted by accident.
pub(crate) struct Settings {
    /// The port and login from the URL. [`crate::db`] sets the rest.
    pub options: MySqlConnectOptions,
    /// The server's host name or IP address, without IPv6 brackets.
    pub host: String,
    pub database: String,
    /// Whether to use TLS, verifying the server's certificate and name.
    pub tls: bool,
    pub ssl_ca: Option<String>,
    pub pool_size: u32,
    pub max_rows: u32,
}

impl Settings {
    /// Reads and checks one binding's config. Fails with a message naming the
    /// key.
    pub(crate) fn from_map(map: &HashMap<String, String>) -> anyhow::Result<Self> {
        let mut url =
            Url::parse(value(map, URL).context("wasmcloud:mysql requires a `url` config value")?)
                .context("`url` is not a valid URL")?;
        ensure!(url.scheme() == "mysql", "`url` must start with `mysql://`");
        ensure!(
            url.host_str().is_some_and(|h| !h.is_empty()),
            "`url` names no host"
        );
        ensure!(!url.username().is_empty(), "`url` names no user");

        let mut tls = false;
        let mut pool_size = DEFAULT_POOL_SIZE;
        for (key, value) in url.query_pairs() {
            match &*key {
                SSL_MODE => {
                    tls = match &*value {
                        "disable" => false,
                        // As in the postgres plugin, each of these verifies the
                        // certificate and the host name.
                        "require" | "verify-ca" | "verify-full" => true,
                        _ => bail!(
                            "`sslmode` in `url` must be `disable`, `require`, `verify-ca` or \
                             `verify-full`, got `{value}`"
                        ),
                    }
                }
                POOL_SIZE => pool_size = positive(POOL_SIZE, &value)?,
                // Ignoring one could mean plain text where TLS was meant.
                _ => bail!("`url` takes the parameters `sslmode` and `pool_size`, not `{key}`"),
            }
        }
        // Those were ours: sqlx spells `sslmode` differently.
        url.set_query(None);
        let options =
            MySqlConnectOptions::from_url(&url).context("`url` is not a valid MySQL URL")?;

        let database = value(map, DATABASE)
            .or(options.get_database())
            .context("wasmcloud:mysql requires a `database` config value")?
            .to_string();
        let ssl_ca = value(map, SSL_CA).map(str::to_string);
        ensure!(
            tls || ssl_ca.is_none(),
            "`ssl_ca` is set, but `url` does not ask for TLS: add `?sslmode=require`"
        );
        let max_rows = match value(map, MAX_ROWS) {
            Some(raw) => positive(MAX_ROWS, raw)?,
            None => DEFAULT_MAX_ROWS,
        };

        Ok(Self {
            host: options.get_host().trim_matches(['[', ']']).to_string(),
            options,
            database,
            tls,
            ssl_ca,
            pool_size,
            max_rows,
        })
    }
}

/// A config value, trimmed. A blank one counts as absent.
fn value<'a>(map: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    map.get(key).map(|v| v.trim()).filter(|v| !v.is_empty())
}

/// An integer of at least 1.
fn positive(key: &str, raw: &str) -> anyhow::Result<u32> {
    raw.parse()
        .ok()
        .filter(|n| *n > 0)
        .with_context(|| format!("`{key}` must be a positive integer, got `{raw}`"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SERVER: &str = "mysql://app:s3cret@db.internal";

    fn read(pairs: &[(&str, &str)]) -> anyhow::Result<Settings> {
        Settings::from_map(
            &pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    fn error(pairs: &[(&str, &str)]) -> String {
        format!("{:#}", read(pairs).err().unwrap())
    }

    #[test]
    fn the_rest_default() {
        let settings = read(&[("url", SERVER), ("database", " shop ")]).unwrap();
        assert_eq!(settings.host, "db.internal");
        assert_eq!(settings.options.get_port(), 3306);
        assert_eq!(settings.options.get_username(), "app");
        assert_eq!(settings.database, "shop");
        assert!(!settings.tls);
        assert_eq!(settings.pool_size, 10);
        assert_eq!(settings.max_rows, 10_000);
    }

    #[test]
    fn the_url_carries_tls_pool_size_and_a_default_database() {
        let url = "mysql://app@[::1]:3307/orders?sslmode=verify-full&pool_size=3";
        let settings = read(&[("url", url), ("max_rows", "5")]).unwrap();
        assert_eq!(settings.host, "::1");
        assert_eq!(settings.options.get_port(), 3307);
        assert_eq!(settings.database, "orders");
        assert!(settings.tls);
        assert_eq!((settings.pool_size, settings.max_rows), (3, 5));

        let settings = read(&[("url", url), ("database", "shop")]).unwrap();
        assert_eq!(settings.database, "shop");
    }

    #[test]
    fn what_is_missing_is_named() {
        assert!(error(&[("database", "shop")]).contains("`url`"));
        assert!(error(&[("url", SERVER)]).contains("`database`"));
        assert!(error(&[("url", "mysql://db.internal/shop")]).contains("no user"));
        assert!(error(&[("url", "postgres://a@db/shop")]).contains("mysql://"));
    }

    #[test]
    fn nothing_that_asks_for_tls_is_ignored() {
        for query in ["sslmode=required", "ssl-mode=REQUIRED", "tls=true"] {
            let url = format!("{SERVER}/shop?{query}");
            assert!(read(&[("url", &url)]).is_err(), "{query}");
        }
        let url = format!("{SERVER}/shop");
        assert!(error(&[("url", &url), ("ssl_ca", "-----BEGIN")]).contains("sslmode"));
    }

    #[test]
    fn a_bad_number_is_refused() {
        for bad in ["0", "-1", "ten"] {
            let url = format!("{SERVER}/shop?pool_size={bad}");
            assert!(error(&[("url", &url)]).contains("pool_size"), "{bad}");
            let url = format!("{SERVER}/shop");
            assert!(error(&[("url", &url), ("max_rows", bad)]).contains("max_rows"));
        }
    }

    #[test]
    fn the_password_is_not_in_an_error() {
        for url in [
            "mysql://app:s3cret@db:notaport/shop",
            "mysql://app:s3cret@db/shop?sslmode=maybe",
            "mysql://app:s3cret@db",
        ] {
            assert!(!error(&[("url", url)]).contains("s3cret"), "{url}");
        }
    }
}
