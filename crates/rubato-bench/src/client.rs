//! HTTP client construction and shared helpers.

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::Args;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};

/// Authentication for the query API, for example a Grafana service account token when
/// the target is a Grafana datasource proxy URL. The token is never printed.
#[derive(Args, Debug, Clone, Default)]
pub struct AuthArgs {
    /// Read the token from this file (surrounding whitespace is trimmed).
    #[arg(long, conflicts_with = "auth_token_env")]
    pub auth_token_file: Option<PathBuf>,
    /// Read the token from this environment variable.
    #[arg(long)]
    pub auth_token_env: Option<String>,
    /// Scheme placed before the token in the Authorization header.
    #[arg(long, default_value = "Bearer")]
    pub auth_scheme: String,
}

impl AuthArgs {
    fn token(&self) -> Result<Option<String>> {
        let raw = if let Some(path) = &self.auth_token_file {
            std::fs::read_to_string(path).with_context(|| format!("reading token file {}", path.display()))?
        } else if let Some(var) = &self.auth_token_env {
            std::env::var(var).with_context(|| format!("environment variable {var} is not set"))?
        } else {
            return Ok(None);
        };
        let token = raw.trim().to_string();
        if token.is_empty() {
            bail!("the auth token is empty");
        }
        Ok(Some(token))
    }
}

pub fn http_client(auth: &AuthArgs, timeout: Duration) -> Result<reqwest::Client> {
    let mut headers = HeaderMap::new();
    if let Some(token) = auth.token()? {
        let mut value = HeaderValue::from_str(&format!("{} {token}", auth.auth_scheme))
            .map_err(|_| anyhow::anyhow!("the auth token contains characters not allowed in a header"))?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
    }
    Ok(reqwest::Client::builder()
        .default_headers(headers)
        .timeout(timeout)
        .pool_max_idle_per_host(64)
        .user_agent("rubato-bench")
        .build()?)
}

pub fn wall_ns() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0)
}

/// Fetches a Prometheus text endpoint and returns `(series, value)` for every sample whose
/// metric name starts with one of `prefixes`. Series keep their label set.
pub async fn scrape(client: &reqwest::Client, url: &str, prefixes: &[&str]) -> Result<Vec<(String, f64)>> {
    let body = client.get(url).send().await?.error_for_status()?.text().await?;
    Ok(body
        .lines()
        .filter(|l| !l.starts_with('#') && prefixes.iter().any(|p| l.starts_with(p)))
        .filter_map(|l| {
            let (series, value) = l.rsplit_once(' ')?;
            Some((series.to_string(), value.parse().ok()?))
        })
        .collect())
}

pub fn percentiles_ms(h: &hdrhistogram::Histogram<u64>) -> serde_json::Value {
    let ms = |us: u64| (us as f64).round() / 1000.0;
    if h.is_empty() {
        return serde_json::json!({ "p50": null, "p90": null, "p99": null, "max": null, "mean": null });
    }
    serde_json::json!({
        "p50": ms(h.value_at_quantile(0.50)),
        "p90": ms(h.value_at_quantile(0.90)),
        "p99": ms(h.value_at_quantile(0.99)),
        "max": ms(h.max()),
        "mean": h.mean().round() / 1000.0,
    })
}

pub fn new_histogram() -> hdrhistogram::Histogram<u64> {
    // Microseconds, up to one hour, three significant figures.
    hdrhistogram::Histogram::new_with_bounds(1, 3_600_000_000, 3).expect("valid histogram bounds")
}
