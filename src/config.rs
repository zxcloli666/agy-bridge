use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub api_key: Option<String>,
    pub agy_bin: String,
    pub agy_app_data_dir: String,
    pub agy_extra_args: Vec<String>,
    pub agy_proxy: Option<String>,
    pub agy_no_proxy: Option<String>,
    pub data_dir: PathBuf,
    pub default_model: String,
    pub model_map: HashMap<String, String>,
    pub expose_all_models: bool,
    pub max_input_tokens: u64,
    pub allow_builtin_tools: bool,
    pub session_idle_ttl: Duration,
    pub tool_timeout: Duration,
    pub max_concurrency: usize,
    pub sse_ping_interval: Duration,
    pub max_body_bytes: usize,
    pub request_timeout: Option<Duration>,
    pub usage_cache_ttl: Duration,
    pub check_updates: bool,
}

impl Config {
    pub fn load_dotenv() {
        load_dotenv_if_present();
    }

    pub fn from_env() -> anyhow::Result<Self> {
        load_dotenv_if_present();
        let host = std::env::var("AGY_BRIDGE_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let port = std::env::var("AGY_BRIDGE_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8080);
        let api_key = std::env::var("AGY_BRIDGE_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let agy_bin = std::env::var("AGY_BRIDGE_AGY_BIN").unwrap_or_else(|_| "agy".to_string());
        let agy_app_data_dir = std::env::var("AGY_BRIDGE_APP_DATA_DIR")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "agy-bridge".to_string());
        let agy_extra_args = std::env::var("AGY_BRIDGE_AGY_ARGS")
            .ok()
            .map(|s| {
                s.split_whitespace()
                    .map(|p| p.to_string())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let agy_proxy = std::env::var("AGY_BRIDGE_PROXY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if let Some(ref proxy) = agy_proxy {
            validate_proxy_url(proxy)?;
        }
        let agy_no_proxy = std::env::var("AGY_BRIDGE_NO_PROXY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let data_dir = PathBuf::from(
            std::env::var("AGY_BRIDGE_DATA_DIR").unwrap_or_else(|_| "./data".to_string()),
        );
        let default_model = std::env::var("AGY_BRIDGE_DEFAULT_MODEL")
            .unwrap_or_else(|_| "claude-sonnet-5-5-medium".to_string());

        let model_map = match std::env::var("AGY_BRIDGE_MODEL_MAP") {
            Ok(raw) if !raw.trim().is_empty() => serde_json::from_str(&raw)
                .map_err(|e| anyhow::anyhow!("Invalid AGY_BRIDGE_MODEL_MAP JSON: {e}"))?,
            _ => HashMap::new(),
        };

        let expose_all_models = std::env::var("AGY_BRIDGE_ALL_MODELS")
            .ok()
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);

        let max_input_tokens = std::env::var("AGY_BRIDGE_MAX_INPUT_TOKENS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(400_000);

        let allow_builtin_tools = std::env::var("AGY_BRIDGE_ALLOW_BUILTIN_TOOLS")
            .ok()
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);

        let session_idle_secs = std::env::var("AGY_BRIDGE_SESSION_IDLE_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1800);

        let tool_timeout_secs = std::env::var("AGY_BRIDGE_TOOL_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(600);

        let max_concurrency = std::env::var("AGY_BRIDGE_MAX_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(16)
            .max(1);

        let sse_ping_secs = std::env::var("AGY_BRIDGE_SSE_PING_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(15)
            .max(1);

        let max_body_mb = std::env::var("AGY_BRIDGE_MAX_BODY_MB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(50)
            .max(1);

        let request_timeout = std::env::var("AGY_BRIDGE_REQUEST_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(|secs| {
                if secs == 0 {
                    None
                } else {
                    Some(Duration::from_secs(secs))
                }
            })
            .unwrap_or(Some(Duration::from_secs(600)));

        let usage_cache_secs = std::env::var("AGY_BRIDGE_USAGE_CACHE_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(60);

        let check_updates = std::env::var("AGY_BRIDGE_CHECK_UPDATES")
            .ok()
            .map(|v| !matches!(v.to_ascii_lowercase().as_str(), "0" | "false" | "no"))
            .unwrap_or(true);

        Ok(Self {
            host,
            port,
            api_key,
            agy_bin,
            agy_app_data_dir,
            agy_extra_args,
            agy_proxy,
            agy_no_proxy,
            data_dir,
            default_model,
            model_map,
            expose_all_models,
            max_input_tokens,
            allow_builtin_tools,
            session_idle_ttl: Duration::from_secs(session_idle_secs),
            tool_timeout: Duration::from_secs(tool_timeout_secs),
            max_concurrency,
            sse_ping_interval: Duration::from_secs(sse_ping_secs),
            max_body_bytes: max_body_mb * 1024 * 1024,
            request_timeout,
            usage_cache_ttl: Duration::from_secs(usage_cache_secs),
            check_updates,
        })
    }

    pub fn workspace_dir(&self) -> PathBuf {
        self.data_dir.join("workspace")
    }

    pub fn db_path(&self) -> PathBuf {
        self.data_dir.join("agy-bridge.db")
    }
}

/// Lightweight `.env` loader (does not overwrite already-exported environment variables).
fn load_dotenv_if_present() {
    let Ok(contents) = std::fs::read_to_string(".env") else {
        return;
    };
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() || std::env::var_os(key).is_some() {
            continue;
        }
        let mut val = val.trim().to_string();
        if (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
            || (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
        {
            val = val[1..val.len() - 1].to_string();
        }
        // SAFETY: Called once at single-threaded startup before spawning Tokio tasks.
        unsafe {
            std::env::set_var(key, val);
        }
    }
}

/// Validates that `AGY_BRIDGE_PROXY` starts with a supported proxy URL scheme.
pub fn validate_proxy_url(proxy: &str) -> anyhow::Result<()> {
    let lower = proxy.to_ascii_lowercase();
    let valid_scheme = [
        "http://",
        "https://",
        "socks5://",
        "socks5h://",
        "socks4://",
    ]
    .iter()
    .any(|scheme| lower.starts_with(scheme));
    if !valid_scheme {
        return Err(anyhow::anyhow!(
            "Invalid AGY_BRIDGE_PROXY `{}`: must include scheme (e.g. http://127.0.0.1:7890 or socks5://127.0.0.1:1080)",
            redact_proxy_url(proxy)
        ));
    }
    let after_scheme = proxy.split_once("://").map(|(_, rest)| rest).unwrap_or("");
    let host_part = after_scheme
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(after_scheme);
    if host_part.trim().is_empty() {
        return Err(anyhow::anyhow!(
            "Invalid AGY_BRIDGE_PROXY: missing proxy host"
        ));
    }
    Ok(())
}

/// Redacts embedded `user:pass@` credentials from a proxy URL for safe logging.
pub fn redact_proxy_url(proxy: &str) -> String {
    if let Some((scheme, rest)) = proxy.split_once("://") {
        if let Some((_, host_and_path)) = rest.rsplit_once('@') {
            return format!("{scheme}://***@{host_and_path}");
        }
    }
    proxy.to_string()
}

/// Builds a deduplicated `NO_PROXY` list that merges inherited `NO_PROXY`, optional
/// `AGY_BRIDGE_NO_PROXY`, and guaranteed loopback bypass entries (`127.0.0.1,localhost,::1`)
/// so internal MCP server and local `agy` loopback calls never traverse an external proxy.
pub fn build_agy_no_proxy(
    extra_no_proxy: Option<&str>,
    inherited_no_proxy: Option<&str>,
) -> String {
    let mut entries: Vec<String> = Vec::new();
    let mut push_unique = |raw: &str| {
        for item in raw.split(',') {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                continue;
            }
            if !entries.iter().any(|e| e.eq_ignore_ascii_case(trimmed)) {
                entries.push(trimmed.to_string());
            }
        }
    };

    if let Some(inherited) = inherited_no_proxy {
        push_unique(inherited);
    }
    if let Some(extra) = extra_no_proxy {
        push_unique(extra);
    }
    push_unique("127.0.0.1,localhost,::1");
    entries.join(",")
}

/// Applies configured proxy + loopback-safe `NO_PROXY` environment variables to a spawned
/// `agy` CLI subprocess (`agy acp` or `agy usage`).
pub fn apply_agy_proxy_env(
    cmd: &mut tokio::process::Command,
    proxy: Option<&str>,
    extra_no_proxy: Option<&str>,
) {
    if let Some(proxy_url) = proxy.map(str::trim).filter(|s| !s.is_empty()) {
        cmd.env("HTTP_PROXY", proxy_url)
            .env("http_proxy", proxy_url)
            .env("HTTPS_PROXY", proxy_url)
            .env("https_proxy", proxy_url)
            .env("ALL_PROXY", proxy_url)
            .env("all_proxy", proxy_url);
    }

    let inherited = std::env::var("NO_PROXY")
        .or_else(|_| std::env::var("no_proxy"))
        .ok();
    let no_proxy = build_agy_no_proxy(extra_no_proxy, inherited.as_deref());
    cmd.env("NO_PROXY", &no_proxy).env("no_proxy", &no_proxy);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_and_redacts_proxy_urls() {
        assert!(validate_proxy_url("http://127.0.0.1:7890").is_ok());
        assert!(validate_proxy_url("https://proxy.example.com:8443").is_ok());
        assert!(validate_proxy_url("socks5://user:secret@127.0.0.1:1080").is_ok());
        assert!(validate_proxy_url("socks5h://127.0.0.1:1080").is_ok());
        assert!(validate_proxy_url("127.0.0.1:7890").is_err());
        assert!(validate_proxy_url("http://").is_err());

        assert_eq!(
            redact_proxy_url("http://user:s3cr3t@proxy.example.com:8080"),
            "http://***@proxy.example.com:8080"
        );
        assert_eq!(
            redact_proxy_url("socks5://127.0.0.1:1080"),
            "socks5://127.0.0.1:1080"
        );
    }

    #[test]
    fn builds_deduplicated_no_proxy_with_loopback_hosts() {
        let merged = build_agy_no_proxy(
            Some("corp.local, localhost , 10.0.0.0/8"),
            Some("127.0.0.1, internal.dev"),
        );
        assert_eq!(
            merged,
            "127.0.0.1,internal.dev,corp.local,localhost,10.0.0.0/8,::1"
        );
    }
}
