use std::collections::{HashMap, HashSet};

use crate::acp::protocol::AcpModelInfo;
use crate::anthropic::types::{ModelInfo, OutputConfig, ThinkingConfig};

/// Latest flagship Claude models shown by default in `GET /v1/models`.
const CLAUDE_LATEST_MODELS: &[(&str, &str, &str)] = &[
    (
        "claude-fable-5-2",
        "Claude Fable 5.2",
        "2026-11-01T00:00:00Z",
    ),
    ("claude-opus-5-5", "Claude Opus 5.5", "2026-10-01T00:00:00Z"),
    (
        "claude-sonnet-5-5",
        "Claude Sonnet 5.5",
        "2026-10-01T00:00:00Z",
    ),
    (
        "claude-haiku-5-5",
        "Claude Haiku 5.5",
        "2026-10-01T00:00:00Z",
    ),
];

/// Legacy Claude aliases exposed only when `AGY_BRIDGE_ALL_MODELS=true`
/// (still accepted on `POST /v1/messages` regardless of this setting).
const CLAUDE_LEGACY_ALIASES: &[(&str, &str, &str)] = &[
    (
        "claude-opus-4-6",
        "Claude Opus 4.6 (alias)",
        "2026-02-01T00:00:00Z",
    ),
    (
        "claude-sonnet-4-6",
        "Claude Sonnet 4.6 (alias)",
        "2026-02-01T00:00:00Z",
    ),
    (
        "claude-opus-4-5",
        "Claude Opus 4.5 (alias)",
        "2025-11-01T00:00:00Z",
    ),
    (
        "claude-sonnet-4-5",
        "Claude Sonnet 4.5 (alias)",
        "2025-09-29T00:00:00Z",
    ),
    (
        "claude-haiku-4-5",
        "Claude Haiku 4.5 (alias)",
        "2025-10-15T00:00:00Z",
    ),
    (
        "claude-3-7-sonnet-20250219",
        "Claude 3.7 Sonnet (alias)",
        "2025-02-19T00:00:00Z",
    ),
    (
        "claude-3-5-sonnet-20241022",
        "Claude 3.5 Sonnet (alias)",
        "2024-10-22T00:00:00Z",
    ),
];

const EFFORT_SUFFIXES: &[&str] = &["-xhigh", "-high", "-medium", "-low", "-max", "-none"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedModel {
    /// The model ID to pass to `session/set_config_option(configId="model")`.
    pub agy_model_id: String,
    /// Optional explicit thought level override (`low`, `medium`, `high`, `xhigh`).
    pub thought_level: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ModelMapper {
    default_model: String,
    custom_map: HashMap<String, String>,
    expose_all_models: bool,
    max_input_tokens: u64,
}

impl ModelMapper {
    pub fn new(
        default_model: String,
        custom_map: HashMap<String, String>,
        expose_all_models: bool,
    ) -> Self {
        Self {
            default_model,
            custom_map,
            expose_all_models,
            max_input_tokens: 400_000,
        }
    }

    pub fn with_max_input_tokens(mut self, max_input_tokens: u64) -> Self {
        if max_input_tokens > 0 {
            self.max_input_tokens = max_input_tokens;
        }
        self
    }

    /// Resolve a requested Anthropic or `agy` model ID into the best `agy` model + thought level.
    pub fn resolve(
        &self,
        requested: &str,
        thinking: Option<&ThinkingConfig>,
        output_config: Option<&OutputConfig>,
        available: &[AcpModelInfo],
    ) -> ResolvedModel {
        let req_lower = requested.trim().to_ascii_lowercase();
        let desired_level = compute_thought_level(thinking, output_config);

        // 1. User-configured explicit mapping wins first (exact ID, without [1m]/-1m, or tier shorthand).
        let stripped_1m = strip_context_suffix(&req_lower);
        let mapped_opt = self
            .custom_map
            .get(requested)
            .or_else(|| self.custom_map.get(&req_lower))
            .or_else(|| self.custom_map.get(stripped_1m))
            .or_else(|| {
                // Match tier shorthands ("fable", "opus", "sonnet", "haiku") when requested is a Claude model
                if req_lower.contains("fable") {
                    self.custom_map.get("fable")
                } else if req_lower.contains("opus") {
                    self.custom_map.get("opus")
                } else if req_lower.contains("haiku") {
                    self.custom_map.get("haiku")
                } else if req_lower.contains("sonnet") {
                    self.custom_map.get("sonnet")
                } else {
                    None
                }
            });

        if let Some(mapped) = mapped_opt {
            let mapped_lower = mapped.trim().to_ascii_lowercase();
            // If mapped explicitly pins an effort suffix (e.g. "gemini-4-hydrogen-low"),
            // keep that exact model and pin its effort rather than overriding upward!
            if let Some(exact) = available
                .iter()
                .find(|m| m.model_id.eq_ignore_ascii_case(&mapped_lower))
            {
                let pinned_level = extract_effort_suffix(&exact.model_id);
                return ResolvedModel {
                    agy_model_id: exact.model_id.clone(),
                    thought_level: pinned_level.or(desired_level),
                };
            }
            // If mapped names a base family (e.g. "gemini-4-carbon", "gemini-4-neon", "gemini-helium"),
            // resolve with the caller's requested thinking/effort level!
            if let Some(family_match) =
                resolve_base_family(&mapped_lower, desired_level.as_deref(), available)
            {
                return ResolvedModel {
                    agy_model_id: family_match,
                    thought_level: desired_level,
                };
            }
            return ResolvedModel {
                agy_model_id: pick_existing_or_fallback(mapped, available, &self.default_model),
                thought_level: desired_level,
            };
        }

        // 2. Exact match against available agy models.
        if let Some(exact) = available
            .iter()
            .find(|m| m.model_id.eq_ignore_ascii_case(stripped_1m))
        {
            return ResolvedModel {
                agy_model_id: exact.model_id.clone(),
                thought_level: desired_level,
            };
        }

        // 3. Claude-prefixed aliases for non-Claude agy models (used so Claude Desktop's
        //    `claude-*` UI filter displays Google/Antigravity models in its picker).
        let normalized_req = if let Some(rest) = stripped_1m.strip_prefix("claude-gemini-") {
            format!("gemini-{rest}")
        } else if stripped_1m == "claude-agy-orchestrator"
            || stripped_1m.contains("agy-orchestrator")
        {
            "gemini-pro-orchestrator-neon".to_string()
        } else {
            stripped_1m.to_string()
        };

        // Re-check exact match after normalization (e.g. `claude-agy-orchestrator`)
        if let Some(exact) = available
            .iter()
            .find(|m| m.model_id.eq_ignore_ascii_case(&normalized_req))
        {
            return ResolvedModel {
                agy_model_id: exact.model_id.clone(),
                thought_level: desired_level,
            };
        }

        // 4. Base agy model name (e.g. "gemini-4-neon", "claude-opus-5-5", "claude-sonnet-5-5")
        if let Some(matched) =
            resolve_base_family(&normalized_req, desired_level.as_deref(), available)
        {
            return ResolvedModel {
                agy_model_id: matched,
                thought_level: desired_level,
            };
        }

        // 4. Smart heuristic mapping for Claude tiers (fable / opus / sonnet / haiku) & shorthands.
        let preferred_candidates: Vec<String> = if req_lower.contains("fable") {
            let lv = desired_level.as_deref().unwrap_or("high");
            vec![
                format!("claude-fable-5-2-{lv}"),
                "claude-fable-5-2".to_string(),
                format!("claude-opus-5-5-{lv}"),
                "claude-opus-5-5-high".to_string(),
                "gemini-4-neon-xhigh".to_string(),
                "gemini-4-neon-high".to_string(),
            ]
        } else if req_lower.contains("opus") {
            let lv = desired_level.as_deref().unwrap_or("high");
            vec![
                format!("claude-opus-5-5-{lv}"),
                "claude-opus-5-5-high".to_string(),
                "claude-opus-5-5-medium".to_string(),
                "gemini-4-neon-high".to_string(),
            ]
        } else if req_lower.contains("haiku")
            || req_lower.contains("fast")
            || req_lower.contains("mini")
        {
            let lv = desired_level.as_deref().unwrap_or("low");
            vec![
                format!("claude-haiku-5-5-{lv}"),
                "claude-haiku-5-5".to_string(),
                format!("gemini-4-carbon-{lv}"),
                "gemini-4-carbon-low".to_string(),
                "claude-sonnet-5-5-low".to_string(),
            ]
        } else if req_lower.contains("sonnet") || req_lower.contains("claude") {
            let lv = desired_level.as_deref().unwrap_or("medium");
            vec![
                format!("claude-sonnet-5-5-{lv}"),
                "claude-sonnet-5-5-medium".to_string(),
                "claude-sonnet-5-5-high".to_string(),
                "gemini-4-neon-medium".to_string(),
            ]
        } else {
            vec![self.default_model.clone()]
        };

        for cand in &preferred_candidates {
            if let Some(m) = available
                .iter()
                .find(|m| m.model_id.eq_ignore_ascii_case(cand))
            {
                return ResolvedModel {
                    agy_model_id: m.model_id.clone(),
                    thought_level: desired_level,
                };
            }
        }

        // 5. Fallback to configured default (or first available model).
        let fallback =
            pick_existing_or_fallback(&self.default_model, available, &self.default_model);
        ResolvedModel {
            agy_model_id: fallback,
            thought_level: desired_level,
        }
    }

    /// Build the `GET /v1/models` catalogue.
    /// - Compact default (`expose_all_models = false`): Latest Claude (Fable 5.2, Opus 5.5, Sonnet 5.5, Haiku 5.5)
    ///   + deduplicated Google / Antigravity families (no `-low/-medium/-high/-xhigh` spam, no legacy Claude).
    /// - Full mode (`expose_all_models = true`): Everything (latest + legacy Claude aliases + all raw `agy` variants).
    pub fn list_models(&self, available: &[AcpModelInfo]) -> Vec<ModelInfo> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();

        // 1. Always include the 4 latest Claude models
        for (id, display, created) in CLAUDE_LATEST_MODELS {
            seen.insert((*id).to_string());
            out.push(make_model_info(id, display, created, self.max_input_tokens));
        }

        // 2. Include any explicit user-defined custom aliases (skipping tier shorthands already represented above)
        for id in self.custom_map.keys() {
            if matches!(
                id.to_ascii_lowercase().as_str(),
                "fable" | "opus" | "sonnet" | "haiku"
            ) {
                continue;
            }
            if seen.insert(id.clone()) {
                out.push(make_model_info(
                    id,
                    &format!("{id} (custom)"),
                    "2026-01-01T00:00:00Z",
                    self.max_input_tokens,
                ));
            }
        }

        if self.expose_all_models {
            // Full mode: legacy Claude aliases + every raw agy model variant
            for (id, display, created) in CLAUDE_LEGACY_ALIASES {
                if seen.insert((*id).to_string()) {
                    out.push(make_model_info(id, display, created, self.max_input_tokens));
                }
            }
            for m in available {
                if seen.insert(m.model_id.clone()) {
                    out.push(make_model_info(
                        &m.model_id,
                        &m.name,
                        "2026-01-01T00:00:00Z",
                        self.max_input_tokens,
                    ));
                }
            }
        } else {
            // Compact mode: add deduplicated Google / Antigravity families (skipping Claude variants already listed above)
            let mut orchestrator_added = false;
            for m in available {
                let id_lower = m.model_id.to_ascii_lowercase();
                if id_lower.starts_with("claude-") {
                    continue;
                }
                // Collapse multiple orchestrator variants down to the single flagship orchestrator
                if id_lower.contains("orchestrator") {
                    if orchestrator_added {
                        continue;
                    }
                    orchestrator_added = true;
                    let exposed_id = "claude-agy-orchestrator".to_string();
                    if seen.insert(exposed_id.clone()) {
                        out.push(make_model_info(
                            &exposed_id,
                            &format!("Antigravity {}", m.name),
                            "2026-01-01T00:00:00Z",
                            self.max_input_tokens,
                        ));
                    }
                    continue;
                }

                // Deduplicate effort suffixes (`gemini-4-neon-high` -> `claude-gemini-4-neon`)
                // Prefix with `claude-` so Claude Desktop's UI model picker displays them!
                let base_id = strip_effort_suffix(&m.model_id);
                let exposed_id = if base_id.to_ascii_lowercase().starts_with("claude-") {
                    base_id
                } else {
                    format!("claude-{base_id}")
                };
                if seen.insert(exposed_id.clone()) {
                    let clean_name = strip_paren_effort(&m.name);
                    out.push(make_model_info(
                        &exposed_id,
                        &clean_name,
                        "2026-01-01T00:00:00Z",
                        self.max_input_tokens,
                    ));
                }
            }
        }

        out
    }

    /// Look up a single model by ID (accepts compact models, legacy aliases, and raw `agy` slugs).
    pub fn get_model(&self, model_id: &str, available: &[AcpModelInfo]) -> Option<ModelInfo> {
        if let Some(m) = self
            .list_models(available)
            .into_iter()
            .find(|m| m.id.eq_ignore_ascii_case(model_id))
        {
            return Some(m);
        }
        if let Some((id, display, created)) = CLAUDE_LEGACY_ALIASES
            .iter()
            .find(|(id, _, _)| id.eq_ignore_ascii_case(model_id))
        {
            return Some(make_model_info(id, display, created, self.max_input_tokens));
        }
        if let Some(m) = available
            .iter()
            .find(|m| m.model_id.eq_ignore_ascii_case(model_id))
        {
            return Some(make_model_info(
                &m.model_id,
                &m.name,
                "2026-01-01T00:00:00Z",
                self.max_input_tokens,
            ));
        }
        None
    }
}

fn make_model_info(
    id: &str,
    display_name: &str,
    created_at: &str,
    max_input_tokens: u64,
) -> ModelInfo {
    let lower = id.to_ascii_lowercase();
    let line = if lower.contains("fable") {
        Some("fable".to_string())
    } else if lower.contains("opus") {
        Some("opus".to_string())
    } else if lower.contains("sonnet") {
        Some("sonnet".to_string())
    } else if lower.contains("haiku") {
        Some("haiku".to_string())
    } else {
        None
    };
    let owned_by = if lower.contains("gemini") || lower.contains("agy") {
        "google"
    } else {
        "anthropic"
    };
    let created = chrono::DateTime::parse_from_rfc3339(created_at)
        .map(|dt| dt.timestamp())
        .unwrap_or(1767225600);

    ModelInfo {
        id: id.to_string(),
        kind: "model".to_string(),
        object: "model".to_string(),
        display_name: display_name.to_string(),
        line,
        created_at: created_at.to_string(),
        created,
        owned_by: owned_by.to_string(),
        max_input_tokens,
        max_tokens: 128_000,
        capabilities: serde_json::json!({
            "text_input": true,
            "image_input": true,
            "document_input": true,
            "tool_use": true,
            "batch": true,
            "thinking": {
                "supported": true,
                "types": {
                    "enabled": { "supported": true },
                    "adaptive": { "supported": true },
                    "disabled": { "supported": true }
                }
            }
        }),
    }
}

fn strip_effort_suffix(model_id: &str) -> String {
    let lower = model_id.to_ascii_lowercase();
    for suffix in EFFORT_SUFFIXES {
        if lower.ends_with(suffix) && model_id.len() > suffix.len() {
            return model_id[..model_id.len() - suffix.len()].to_string();
        }
    }
    model_id.to_string()
}

fn extract_effort_suffix(model_id: &str) -> Option<String> {
    let lower = model_id.to_ascii_lowercase();
    for suffix in EFFORT_SUFFIXES {
        if lower.ends_with(suffix) && model_id.len() > suffix.len() {
            return Some(suffix.trim_start_matches('-').to_string());
        }
    }
    None
}

fn strip_context_suffix(model_id: &str) -> &str {
    model_id
        .strip_suffix("[1m]")
        .or_else(|| model_id.strip_suffix("-1m"))
        .unwrap_or(model_id)
}

fn strip_paren_effort(name: &str) -> String {
    for tag in [" (XHigh)", " (High)", " (Medium)", " (Low)", " (Max)"] {
        if let Some(stripped) = name.strip_suffix(tag) {
            return stripped.to_string();
        }
    }
    name.to_string()
}

fn resolve_base_family(
    base_lower: &str,
    desired_level: Option<&str>,
    available: &[AcpModelInfo],
) -> Option<String> {
    let order: [&str; 4] = match desired_level {
        Some("xhigh") => ["xhigh", "high", "medium", "low"],
        Some("high") => ["high", "xhigh", "medium", "low"],
        Some("medium") => ["medium", "high", "low", "xhigh"],
        Some("low") => ["low", "medium", "high", "xhigh"],
        _ => {
            // Preferred default effort per family when caller didn't specify thinking/effort
            if base_lower.contains("carbon") || base_lower.contains("haiku") {
                ["medium", "low", "high", "xhigh"]
            } else if base_lower.contains("sonnet") || base_lower.contains("helium") {
                ["medium", "high", "low", "xhigh"]
            } else {
                ["high", "medium", "xhigh", "low"]
            }
        }
    };
    for lv in order {
        let cand = format!("{base_lower}-{lv}");
        if let Some(m) = available
            .iter()
            .find(|m| m.model_id.eq_ignore_ascii_case(&cand))
        {
            return Some(m.model_id.clone());
        }
    }
    available
        .iter()
        .find(|m| {
            m.model_id
                .to_ascii_lowercase()
                .starts_with(&format!("{base_lower}-"))
        })
        .map(|m| m.model_id.clone())
}

fn pick_existing_or_fallback(
    preferred: &str,
    available: &[AcpModelInfo],
    default_model: &str,
) -> String {
    if available.is_empty() {
        return preferred.to_string();
    }
    if let Some(m) = available
        .iter()
        .find(|m| m.model_id.eq_ignore_ascii_case(preferred))
    {
        return m.model_id.clone();
    }
    if let Some(m) = available
        .iter()
        .find(|m| m.model_id.eq_ignore_ascii_case(default_model))
    {
        return m.model_id.clone();
    }
    available[0].model_id.clone()
}

fn compute_thought_level(
    thinking: Option<&ThinkingConfig>,
    output_config: Option<&OutputConfig>,
) -> Option<String> {
    if let Some(effort) = output_config.and_then(|c| c.effort.as_deref()) {
        return Some(match effort.to_ascii_lowercase().as_str() {
            "none" | "minimal" | "low" => "low".to_string(),
            "medium" => "medium".to_string(),
            "high" => "high".to_string(),
            "xhigh" | "max" => "xhigh".to_string(),
            _ => "medium".to_string(),
        });
    }

    match thinking {
        Some(ThinkingConfig::Disabled {}) => Some("low".to_string()),
        Some(ThinkingConfig::Adaptive {}) => Some("high".to_string()),
        Some(ThinkingConfig::Enabled { budget_tokens }) => {
            let level = match budget_tokens.unwrap_or(8192) {
                0..=2048 => "low",
                2049..=8192 => "medium",
                8193..=24576 => "high",
                _ => "xhigh",
            };
            Some(level.to_string())
        }
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_models() -> Vec<AcpModelInfo> {
        vec![
            AcpModelInfo {
                model_id: "gemini-4-neon-high".into(),
                name: "Gemini 4 Neon (High)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-4-neon-low".into(),
                name: "Gemini 4 Neon (Low)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-4-carbon-medium".into(),
                name: "Gemini 4 Carbon (Medium)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-4-carbon-low".into(),
                name: "Gemini 4 Carbon (Low)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-helium-medium".into(),
                name: "Gemini Helium (Medium)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-4-hydrogen-high".into(),
                name: "Gemini 4 Hydrogen (High)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-pro-orchestrator-neon".into(),
                name: "Orchestrator (Neon)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-pro-orchestrator".into(),
                name: "Orchestrator (Carbon)".into(),
            },
            AcpModelInfo {
                model_id: "claude-opus-5-5-high".into(),
                name: "Claude Opus 5.5 (High)".into(),
            },
            AcpModelInfo {
                model_id: "claude-sonnet-5-5-medium".into(),
                name: "Claude Sonnet 5.5 (Medium)".into(),
            },
            AcpModelInfo {
                model_id: "claude-sonnet-5-5-high".into(),
                name: "Claude Sonnet 5.5 (High)".into(),
            },
        ]
    }

    #[test]
    fn compact_list_is_clean_and_deduplicated() {
        let mapper = ModelMapper::new("claude-sonnet-5-5-medium".into(), HashMap::new(), false);
        let avail = sample_models();
        let list = mapper.list_models(&avail);
        let ids: Vec<&str> = list.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "claude-fable-5-2",
                "claude-opus-5-5",
                "claude-sonnet-5-5",
                "claude-haiku-5-5",
                "claude-gemini-4-neon",
                "claude-gemini-4-carbon",
                "claude-gemini-helium",
                "claude-gemini-4-hydrogen",
                "claude-agy-orchestrator",
            ]
        );
    }

    #[test]
    fn full_list_exposes_all_models_when_enabled() {
        let mapper = ModelMapper::new("claude-sonnet-5-5-medium".into(), HashMap::new(), true);
        let avail = sample_models();
        let list = mapper.list_models(&avail);
        assert!(list.len() >= 18);
    }

    #[test]
    fn maps_claude_fable_opus_sonnet_haiku_and_google_base_ids() {
        let mapper = ModelMapper::new("claude-sonnet-5-5-medium".into(), HashMap::new(), false);
        let avail = sample_models();

        assert_eq!(
            mapper
                .resolve("claude-fable-5-2", None, None, &avail)
                .agy_model_id,
            "claude-opus-5-5-high"
        );
        assert_eq!(
            mapper
                .resolve("claude-opus-5-5", None, None, &avail)
                .agy_model_id,
            "claude-opus-5-5-high"
        );
        assert_eq!(
            mapper
                .resolve("claude-sonnet-5-5", None, None, &avail)
                .agy_model_id,
            "claude-sonnet-5-5-medium"
        );
        assert_eq!(
            mapper
                .resolve("claude-haiku-5-5", None, None, &avail)
                .agy_model_id,
            "gemini-4-carbon-low"
        );
        assert_eq!(
            mapper
                .resolve("gemini-4-neon", None, None, &avail)
                .agy_model_id,
            "gemini-4-neon-high"
        );
        assert_eq!(
            mapper
                .resolve("claude-gemini-4-neon", None, None, &avail)
                .agy_model_id,
            "gemini-4-neon-high"
        );
        assert_eq!(
            mapper
                .resolve("claude-gemini-4-carbon", None, None, &avail)
                .agy_model_id,
            "gemini-4-carbon-medium"
        );
        assert_eq!(
            mapper
                .resolve("claude-agy-orchestrator", None, None, &avail)
                .agy_model_id,
            "gemini-pro-orchestrator-neon"
        );
        assert_eq!(
            mapper
                .resolve("gemini-4-carbon", None, None, &avail)
                .agy_model_id,
            "gemini-4-carbon-medium"
        );

        let sonnet_think = mapper.resolve(
            "claude-sonnet-5-5",
            Some(&ThinkingConfig::Enabled {
                budget_tokens: Some(16000),
            }),
            None,
            &avail,
        );
        assert_eq!(sonnet_think.agy_model_id, "claude-sonnet-5-5-high");
        assert_eq!(sonnet_think.thought_level.as_deref(), Some("high"));
    }

    #[test]
    fn honors_custom_map() {
        let mut map = HashMap::new();
        map.insert("claude-fable-5-2".into(), "gemini-4-neon-high".into());
        let mapper = ModelMapper::new("claude-sonnet-5-5-medium".into(), map, false);
        let avail = sample_models();

        let r = mapper.resolve("claude-fable-5-2", None, None, &avail);
        assert_eq!(r.agy_model_id, "gemini-4-neon-high");
    }

    #[test]
    fn honors_tier_shorthand_custom_routing_and_pinned_effort() {
        let mut map = HashMap::new();
        map.insert("fable".into(), "gemini-4-carbon".into());
        map.insert("opus".into(), "gemini-4-neon".into());
        map.insert("sonnet".into(), "gemini-helium".into());
        map.insert("haiku".into(), "gemini-4-hydrogen-low".into());
        let mapper = ModelMapper::new("gemini-helium-medium".into(), map, false);

        let mut avail = sample_models();
        avail.push(AcpModelInfo {
            model_id: "gemini-4-carbon-high".into(),
            name: "Gemini 4 Carbon (High)".into(),
        });
        avail.push(AcpModelInfo {
            model_id: "gemini-helium-high".into(),
            name: "Gemini Helium (High)".into(),
        });
        avail.push(AcpModelInfo {
            model_id: "gemini-4-hydrogen-medium".into(),
            name: "Gemini 4 Hydrogen (Medium)".into(),
        });
        avail.push(AcpModelInfo {
            model_id: "gemini-4-hydrogen-low".into(),
            name: "Gemini 4 Hydrogen (Low)".into(),
        });

        // Fable -> Carbon (effort-aware, including [1m] suffix and xhigh fallback -> high)
        let fable_max = mapper.resolve(
            "claude-fable-5-2[1m]",
            None,
            Some(&OutputConfig {
                effort: Some("max".into()),
                format: None,
            }),
            &avail,
        );
        assert_eq!(fable_max.agy_model_id, "gemini-4-carbon-high");

        // Opus -> Neon (effort-aware)
        let opus_low = mapper.resolve(
            "claude-opus-5-5",
            None,
            Some(&OutputConfig {
                effort: Some("low".into()),
                format: None,
            }),
            &avail,
        );
        assert_eq!(opus_low.agy_model_id, "gemini-4-neon-low");

        // Sonnet -> Helium (effort-aware, handles claude-sonnet-5 too)
        let sonnet_med = mapper.resolve(
            "claude-sonnet-5",
            Some(&ThinkingConfig::Enabled {
                budget_tokens: Some(4096),
            }),
            None,
            &avail,
        );
        assert_eq!(sonnet_med.agy_model_id, "gemini-helium-medium");

        // Haiku -> Hydrogen Low (pinned low even if caller sends Adaptive thinking!)
        let haiku_pinned = mapper.resolve(
            "claude-haiku-5-5",
            Some(&ThinkingConfig::Adaptive {}),
            None,
            &avail,
        );
        assert_eq!(haiku_pinned.agy_model_id, "gemini-4-hydrogen-low");
        assert_eq!(haiku_pinned.thought_level.as_deref(), Some("low"));

        // Orchestrator remains untouched as its own separate model
        let orch = mapper.resolve("claude-agy-orchestrator[1m]", None, None, &avail);
        assert_eq!(orch.agy_model_id, "gemini-pro-orchestrator-neon");

        // Tier shorthand keys must not duplicate models in GET /v1/models
        let ids: Vec<String> = mapper
            .list_models(&avail)
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert!(!ids.contains(&"fable".to_string()));
        assert!(!ids.contains(&"opus".to_string()));
        assert!(!ids.contains(&"sonnet".to_string()));
        assert!(!ids.contains(&"haiku".to_string()));
        assert!(ids.contains(&"claude-agy-orchestrator".to_string()));
    }
}
