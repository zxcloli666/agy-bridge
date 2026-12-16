use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, warn};

use crate::store::BridgeStats;

const USAGE_CMD_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Serialize)]
pub struct QuotaBucket {
    pub id: String,
    pub name: String,
    pub window: String,
    pub remaining_fraction: f64,
    pub remaining_percent: f64,
    pub used_percent: f64,
    pub reset_time: Option<String>,
    pub reset_timestamp_seconds: Option<i64>,
    pub reset_in_seconds: Option<i64>,
    pub description: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FlatBucketSummary {
    pub group: String,
    pub window: String,
    pub remaining_fraction: f64,
    pub remaining_percent: f64,
    pub used_percent: f64,
    pub reset_time: Option<String>,
    pub reset_timestamp_seconds: Option<i64>,
    pub reset_in_seconds: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct QuotaGroup {
    pub name: String,
    pub description: String,
    pub buckets: Vec<QuotaBucket>,
}

#[derive(Debug, Clone, Serialize)]
pub struct QuotaUsageSnapshot {
    pub fetched_at: String,
    pub description: String,
    pub groups: Vec<QuotaGroup>,
    pub buckets: BTreeMap<String, FlatBucketSummary>,
}

impl QuotaUsageSnapshot {
    /// Recomputes `reset_in_seconds` against the current wall-clock time so even
    /// cached responses return an accurate countdown.
    pub fn with_live_countdowns(&self, now: DateTime<Utc>) -> Self {
        let mut cloned = self.clone();
        let now_ts = now.timestamp();
        for g in &mut cloned.groups {
            for b in &mut g.buckets {
                if let Some(ts) = b.reset_timestamp_seconds {
                    b.reset_in_seconds = Some((ts - now_ts).max(0));
                }
            }
        }
        for b in cloned.buckets.values_mut() {
            if let Some(ts) = b.reset_timestamp_seconds {
                b.reset_in_seconds = Some((ts - now_ts).max(0));
            }
        }
        cloned
    }
}

/// Single-flight TTL cache around `agy usage --json` so Prometheus scrapes or
/// multiple Grafana panels refreshing simultaneously only spawn one CLI probe.
pub struct UsageCache {
    agy_bin: String,
    agy_proxy: Option<String>,
    agy_no_proxy: Option<String>,
    ttl: Duration,
    fetch_lock: Mutex<()>,
    cached: RwLock<Option<(Instant, QuotaUsageSnapshot)>>,
}

impl UsageCache {
    pub fn new(agy_bin: String, ttl: Duration) -> Self {
        Self {
            agy_bin,
            agy_proxy: None,
            agy_no_proxy: None,
            ttl,
            fetch_lock: Mutex::new(()),
            cached: RwLock::new(None),
        }
    }

    pub fn with_proxy(mut self, proxy: Option<String>, no_proxy: Option<String>) -> Self {
        self.agy_proxy = proxy;
        self.agy_no_proxy = no_proxy;
        self
    }

    pub fn ttl_seconds(&self) -> u64 {
        self.ttl.as_secs()
    }

    /// Returns `(snapshot, from_cache)`.
    pub async fn get(&self, force_refresh: bool) -> Result<(QuotaUsageSnapshot, bool)> {
        if !force_refresh && !self.ttl.is_zero() {
            let guard = self.cached.read().await;
            if let Some((fetched_at, ref snap)) = *guard {
                if fetched_at.elapsed() < self.ttl {
                    return Ok((snap.with_live_countdowns(Utc::now()), true));
                }
            }
        }

        let _single_flight = self.fetch_lock.lock().await;

        // Re-check cache after acquiring single-flight lock (another request may have just populated it)
        if !force_refresh && !self.ttl.is_zero() {
            let guard = self.cached.read().await;
            if let Some((fetched_at, ref snap)) = *guard {
                if fetched_at.elapsed() < self.ttl {
                    return Ok((snap.with_live_countdowns(Utc::now()), true));
                }
            }
        }

        let snap = fetch_agy_usage(
            &self.agy_bin,
            self.agy_proxy.as_deref(),
            self.agy_no_proxy.as_deref(),
        )
        .await?;
        *self.cached.write().await = Some((Instant::now(), snap.clone()));
        Ok((snap, false))
    }
}

async fn fetch_agy_usage(
    agy_bin: &str,
    agy_proxy: Option<&str>,
    agy_no_proxy: Option<&str>,
) -> Result<QuotaUsageSnapshot> {
    debug!(bin = %agy_bin, "Running `agy usage --json` to fetch account quota");
    let mut cmd = Command::new(agy_bin);
    cmd.args(["usage", "--json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    crate::config::apply_agy_proxy_env(&mut cmd, agy_proxy, agy_no_proxy);

    let output = tokio::time::timeout(USAGE_CMD_TIMEOUT, cmd.output())
        .await
        .map_err(|_| anyhow!("Timed out waiting for `{agy_bin} usage --json`"))?
        .with_context(|| format!("Failed to execute `{agy_bin} usage --json`"))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    if !output.status.success() {
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        warn!(status = ?output.status.code(), detail = %detail, "`agy usage --json` failed");
        return Err(anyhow!(
            "`{agy_bin} usage --json` exited with status {:?}: {detail}",
            output.status.code()
        ));
    }

    parse_agy_usage_json(&stdout, Utc::now())
}

#[derive(Debug, Deserialize)]
struct RawUsageEnvelope {
    #[serde(default)]
    status: String,
    command: Option<RawUsageCommand>,
}

#[derive(Debug, Deserialize)]
struct RawUsageCommand {
    data: Option<RawUsageData>,
}

#[derive(Debug, Deserialize)]
struct RawUsageData {
    #[serde(default)]
    description: String,
    #[serde(default)]
    groups: Vec<RawUsageGroup>,
}

#[derive(Debug, Deserialize)]
struct RawUsageGroup {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    buckets: Vec<RawUsageBucket>,
}

#[derive(Debug, Deserialize)]
struct RawUsageBucket {
    id: String,
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    window: String,
    #[serde(default)]
    remaining_fraction: f64,
    #[serde(default)]
    reset_time: Option<String>,
}

/// Parses JSON output from `agy usage --json` into a normalized snapshot.
/// Resilient to leading/trailing log lines on stdout by locating the JSON object.
pub fn parse_agy_usage_json(raw: &str, now: DateTime<Utc>) -> Result<QuotaUsageSnapshot> {
    let trimmed = raw.trim();
    let json_slice = if trimmed.starts_with('{') {
        trimmed
    } else if let Some(start) = trimmed.find('{') {
        &trimmed[start..]
    } else {
        return Err(anyhow!("No JSON object found in `agy usage --json` output"));
    };

    let env: RawUsageEnvelope =
        serde_json::from_str(json_slice).context("Failed to parse JSON from `agy usage --json`")?;

    if !env.status.is_empty() && !env.status.eq_ignore_ascii_case("SUCCESS") {
        return Err(anyhow!(
            "`agy usage --json` returned status `{}`",
            env.status
        ));
    }

    let data = env
        .command
        .and_then(|c| c.data)
        .ok_or_else(|| anyhow!("Missing `command.data` in `agy usage --json` output"))?;

    let now_ts = now.timestamp();
    let mut groups = Vec::with_capacity(data.groups.len());
    let mut flat_buckets = BTreeMap::new();

    for rg in data.groups {
        let mut buckets = Vec::with_capacity(rg.buckets.len());
        for rb in rg.buckets {
            let frac = rb.remaining_fraction.clamp(0.0, 1.0);
            let remaining_percent = (frac * 10_000.0).round() / 100.0;
            let used_percent = ((1.0 - frac) * 10_000.0).round() / 100.0;

            let parsed_reset = rb
                .reset_time
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc));
            let reset_timestamp_seconds = parsed_reset.map(|dt| dt.timestamp());
            let reset_in_seconds = reset_timestamp_seconds.map(|ts| (ts - now_ts).max(0));

            flat_buckets.insert(
                rb.id.clone(),
                FlatBucketSummary {
                    group: rg.name.clone(),
                    window: rb.window.clone(),
                    remaining_fraction: frac,
                    remaining_percent,
                    used_percent,
                    reset_time: rb.reset_time.clone(),
                    reset_timestamp_seconds,
                    reset_in_seconds,
                },
            );

            buckets.push(QuotaBucket {
                id: rb.id,
                name: rb.name,
                window: rb.window,
                remaining_fraction: frac,
                remaining_percent,
                used_percent,
                reset_time: rb.reset_time,
                reset_timestamp_seconds,
                reset_in_seconds,
                description: rb.description,
            });
        }
        groups.push(QuotaGroup {
            name: rg.name,
            description: rg.description,
            buckets,
        });
    }

    Ok(QuotaUsageSnapshot {
        fetched_at: now.to_rfc3339(),
        description: data.description,
        groups,
        buckets: flat_buckets,
    })
}

fn escape_prom_label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Renders Antigravity account quota + bridge telemetry in Prometheus text exposition format.
pub fn render_prometheus_metrics(
    quota: Option<&QuotaUsageSnapshot>,
    scrape_ok: bool,
    stats: &BridgeStats,
    uptime_seconds: u64,
    agy_alive: bool,
    agy_restarts: u64,
) -> String {
    let mut out = String::with_capacity(2048);

    let _ = writeln!(
        out,
        "# HELP agy_quota_scrape_success Whether fetching account quota from `agy usage --json` succeeded (1 = ok, 0 = error)."
    );
    let _ = writeln!(out, "# TYPE agy_quota_scrape_success gauge");
    let _ = writeln!(
        out,
        "agy_quota_scrape_success {}",
        if scrape_ok { 1 } else { 0 }
    );

    if let Some(snap) = quota {
        let _ = writeln!(
            out,
            "\n# HELP agy_quota_remaining_ratio Remaining Antigravity account quota fraction (0.0 to 1.0)."
        );
        let _ = writeln!(out, "# TYPE agy_quota_remaining_ratio gauge");
        for g in &snap.groups {
            let gl = escape_prom_label(&g.name);
            for b in &g.buckets {
                let bl = escape_prom_label(&b.id);
                let wl = escape_prom_label(&b.window);
                let _ = writeln!(
                    out,
                    "agy_quota_remaining_ratio{{group=\"{gl}\",bucket=\"{bl}\",window=\"{wl}\"}} {:.6}",
                    b.remaining_fraction
                );
            }
        }

        let _ = writeln!(
            out,
            "\n# HELP agy_quota_remaining_percent Remaining Antigravity account quota percentage (0 to 100)."
        );
        let _ = writeln!(out, "# TYPE agy_quota_remaining_percent gauge");
        for g in &snap.groups {
            let gl = escape_prom_label(&g.name);
            for b in &g.buckets {
                let bl = escape_prom_label(&b.id);
                let wl = escape_prom_label(&b.window);
                let _ = writeln!(
                    out,
                    "agy_quota_remaining_percent{{group=\"{gl}\",bucket=\"{bl}\",window=\"{wl}\"}} {:.2}",
                    b.remaining_percent
                );
            }
        }

        let _ = writeln!(
            out,
            "\n# HELP agy_quota_used_percent Used Antigravity account quota percentage (0 to 100)."
        );
        let _ = writeln!(out, "# TYPE agy_quota_used_percent gauge");
        for g in &snap.groups {
            let gl = escape_prom_label(&g.name);
            for b in &g.buckets {
                let bl = escape_prom_label(&b.id);
                let wl = escape_prom_label(&b.window);
                let _ = writeln!(
                    out,
                    "agy_quota_used_percent{{group=\"{gl}\",bucket=\"{bl}\",window=\"{wl}\"}} {:.2}",
                    b.used_percent
                );
            }
        }

        let _ = writeln!(
            out,
            "\n# HELP agy_quota_reset_timestamp_seconds Unix timestamp when the quota bucket resets."
        );
        let _ = writeln!(out, "# TYPE agy_quota_reset_timestamp_seconds gauge");
        for g in &snap.groups {
            let gl = escape_prom_label(&g.name);
            for b in &g.buckets {
                if let Some(ts) = b.reset_timestamp_seconds {
                    let bl = escape_prom_label(&b.id);
                    let wl = escape_prom_label(&b.window);
                    let _ = writeln!(
                        out,
                        "agy_quota_reset_timestamp_seconds{{group=\"{gl}\",bucket=\"{bl}\",window=\"{wl}\"}} {ts}"
                    );
                }
            }
        }

        let _ = writeln!(
            out,
            "\n# HELP agy_quota_reset_in_seconds Seconds remaining until the quota bucket resets."
        );
        let _ = writeln!(out, "# TYPE agy_quota_reset_in_seconds gauge");
        for g in &snap.groups {
            let gl = escape_prom_label(&g.name);
            for b in &g.buckets {
                if let Some(secs) = b.reset_in_seconds {
                    let bl = escape_prom_label(&b.id);
                    let wl = escape_prom_label(&b.window);
                    let _ = writeln!(
                        out,
                        "agy_quota_reset_in_seconds{{group=\"{gl}\",bucket=\"{bl}\",window=\"{wl}\"}} {secs}"
                    );
                }
            }
        }
    }

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_up Whether the managed `agy acp` subprocess is alive (1 = up, 0 = down)."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_up gauge");
    let _ = writeln!(out, "agy_bridge_up {}", if agy_alive { 1 } else { 0 });

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_restarts_total Number of `agy acp` subprocess restarts."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_restarts_total counter");
    let _ = writeln!(out, "agy_bridge_restarts_total {agy_restarts}");

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_uptime_seconds Bridge process uptime in seconds."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_uptime_seconds gauge");
    let _ = writeln!(out, "agy_bridge_uptime_seconds {uptime_seconds}");

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_requests_total Total requests handled by agy-bridge."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_requests_total counter");
    let _ = writeln!(out, "agy_bridge_requests_total {}", stats.total_requests);

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_cache_hit_sessions_total Total requests that reused a warm ACP session."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_cache_hit_sessions_total counter");
    let _ = writeln!(
        out,
        "agy_bridge_cache_hit_sessions_total {}",
        stats.cache_hit_sessions
    );

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_sessions_stored Number of persisted ACP sessions in SQLite."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_sessions_stored gauge");
    let _ = writeln!(
        out,
        "agy_bridge_sessions_stored {}",
        stats.active_sessions_stored
    );

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_cache_savings_ratio Fraction of input tokens served from KV cache (0.0 to 1.0)."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_cache_savings_ratio gauge");
    let _ = writeln!(
        out,
        "agy_bridge_cache_savings_ratio {:.6}",
        stats.cache_savings_ratio
    );

    let _ = writeln!(
        out,
        "\n# HELP agy_bridge_tokens_total Total tokens processed by agy-bridge."
    );
    let _ = writeln!(out, "# TYPE agy_bridge_tokens_total counter");
    let _ = writeln!(
        out,
        "agy_bridge_tokens_total{{type=\"input\"}} {}",
        stats.total_input_tokens
    );
    let _ = writeln!(
        out,
        "agy_bridge_tokens_total{{type=\"output\"}} {}",
        stats.total_output_tokens
    );
    let _ = writeln!(
        out,
        "agy_bridge_tokens_total{{type=\"cached_read\"}} {}",
        stats.total_cached_read_tokens
    );

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_AGY_USAGE_JSON: &str = r#"{"conversation_id":"","status":"SUCCESS","response":"Gemini Models\tWeekly Limit Remaining\t92%\t2026-12-19T21:57:21Z\n","command":{"name":"usage","data":{"description":"Within each group, models share a weekly limit and a 5-hour limit.","groups":[{"name":"Gemini Models","description":"Gemini models","buckets":[{"id":"gemini-weekly","name":"Weekly Limit Remaining","description":"weekly desc","window":"weekly","remaining_fraction":0.9248804450035095,"reset_time":"2026-12-19T21:57:21Z"},{"id":"gemini-5h","name":"Five Hour Limit Remaining","description":"5h desc","window":"5h","remaining_fraction":0.795280396938324,"reset_time":"2026-12-13T03:29:25Z"}]},{"name":"Claude and GPT models","description":"3p models","buckets":[{"id":"3p-weekly","name":"Weekly Limit Remaining","description":"3p weekly","window":"weekly","remaining_fraction":0.6014500856399536,"reset_time":"2026-12-18T14:35:01Z"},{"id":"3p-5h","name":"Five Hour Limit Remaining","description":"3p 5h","window":"5h","remaining_fraction":0.9800460934638977,"reset_time":"2026-12-13T04:06:18Z"}]}]}}}"#;

    #[test]
    fn parses_real_agy_usage_json_and_computes_percentages_and_countdowns() {
        let now = DateTime::parse_from_rfc3339("2026-12-13T03:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let snap = parse_agy_usage_json(SAMPLE_AGY_USAGE_JSON, now).unwrap();
        assert_eq!(snap.groups.len(), 2);
        assert_eq!(snap.buckets.len(), 4);

        let g5h = snap.buckets.get("gemini-5h").unwrap();
        assert_eq!(g5h.remaining_percent, 79.53);
        assert_eq!(g5h.used_percent, 20.47);
        assert_eq!(g5h.reset_in_seconds, Some(29 * 60 + 25));

        let p3w = snap.buckets.get("3p-weekly").unwrap();
        assert_eq!(p3w.remaining_percent, 60.15);
        assert_eq!(p3w.group, "Claude and GPT models");
    }

    #[test]
    fn renders_prometheus_metrics_for_quota_and_bridge_stats() {
        let now = DateTime::parse_from_rfc3339("2026-12-13T03:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let snap = parse_agy_usage_json(SAMPLE_AGY_USAGE_JSON, now).unwrap();
        let stats = BridgeStats {
            total_requests: 42,
            cache_hit_sessions: 35,
            total_input_tokens: 100_000,
            total_output_tokens: 12_000,
            total_cached_read_tokens: 900_000,
            active_sessions_stored: 5,
            cache_savings_ratio: 0.9,
        };
        let prom = render_prometheus_metrics(Some(&snap), true, &stats, 3600, true, 1);
        assert!(prom.contains("agy_quota_scrape_success 1"));
        assert!(prom.contains(
            r#"agy_quota_remaining_percent{group="Gemini Models",bucket="gemini-5h",window="5h"} 79.53"#
        ));
        assert!(prom.contains(
            r#"agy_quota_remaining_percent{group="Claude and GPT models",bucket="3p-5h",window="5h"} 98.00"#
        ));
        assert!(prom.contains("agy_bridge_requests_total 42"));
        assert!(prom.contains(r#"agy_bridge_tokens_total{type="cached_read"} 900000"#));
        assert!(prom.contains("agy_bridge_up 1"));
    }
}
