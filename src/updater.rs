use std::time::Duration;

use serde::Deserialize;
use tracing::{debug, info};

const DEFAULT_LATEST_RELEASE_URL: &str =
    "https://api.github.com/repos/zxcloli666/agy-bridge/releases/latest";

#[derive(Debug, Deserialize)]
struct GitHubRelease {
    tag_name: String,
    html_url: Option<String>,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    prerelease: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateInfo {
    pub current: String,
    pub latest: String,
    pub url: String,
}

/// Spawns a non-blocking background check against GitHub Releases and logs a notice
/// if a newer version of `agy-bridge` is available.
pub fn spawn_update_check(enabled: bool) {
    if !enabled {
        return;
    }
    tokio::spawn(async {
        let current = env!("CARGO_PKG_VERSION");
        let url = std::env::var("AGY_BRIDGE_RELEASE_URL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_LATEST_RELEASE_URL.to_string());

        match fetch_newer_release(current, &url).await {
            Ok(Some(update)) => {
                info!(
                    current = %update.current,
                    latest = %update.latest,
                    url = %update.url,
                    "A new release of agy-bridge is available! v{} -> {} ({})",
                    update.current,
                    update.latest,
                    update.url
                );
            }
            Ok(None) => {
                debug!(current = %current, "agy-bridge is up to date");
            }
            Err(err) => {
                debug!(error = %err, "Skipping release update check");
            }
        }
    });
}

pub async fn fetch_newer_release(
    current_version: &str,
    endpoint: &str,
) -> anyhow::Result<Option<UpdateInfo>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(4))
        .user_agent(format!("agy-bridge/{current_version}"))
        .build()?;

    let resp = client
        .get(endpoint)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await?;

    if !resp.status().is_success() {
        return Ok(None);
    }

    let release: GitHubRelease = resp.json().await?;
    if release.draft || release.prerelease {
        return Ok(None);
    }

    if is_newer_version(current_version, &release.tag_name) {
        let latest = if release.tag_name.starts_with('v') {
            release.tag_name.clone()
        } else {
            format!("v{}", release.tag_name)
        };
        let url = release.html_url.unwrap_or_else(|| {
            format!("https://github.com/zxcloli666/agy-bridge/releases/tag/{latest}")
        });
        return Ok(Some(UpdateInfo {
            current: current_version.trim_start_matches('v').to_string(),
            latest,
            url,
        }));
    }

    Ok(None)
}

pub fn parse_semver(raw: &str) -> Option<(u64, u64, u64)> {
    let trimmed = raw.trim().trim_start_matches(['v', 'V']);
    let core = trimmed.split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next()?.parse::<u64>().ok()?;
    let patch = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

pub fn is_newer_version(current: &str, latest: &str) -> bool {
    match (parse_semver(current), parse_semver(latest)) {
        (Some(cur), Some(lat)) => lat > cur,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_semver_tags_and_compares_versions() {
        assert_eq!(parse_semver("0.0.0"), Some((0, 0, 0)));
        assert_eq!(parse_semver("v1.0.0"), Some((1, 0, 0)));
        assert_eq!(parse_semver("V2.14.3+meta"), Some((2, 14, 3)));
        assert_eq!(parse_semver("not-a-version"), None);

        assert!(is_newer_version("0.0.0", "v1.0.0"));
        assert!(is_newer_version("1.0.0", "v1.0.1"));
        assert!(is_newer_version("1.0.9", "v1.1.0"));
        assert!(is_newer_version("1.9.9", "v2.0.0"));

        assert!(!is_newer_version("1.0.0", "v1.0.0"));
        assert!(!is_newer_version("1.2.0", "v1.1.9"));
        assert!(!is_newer_version("1.0.0", "invalid"));
    }
}
