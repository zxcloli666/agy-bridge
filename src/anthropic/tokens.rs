use crate::anthropic::types::{
    ContentBlock, CountTokensRequest, DocumentSource, ImageSource, MessageContent, SystemPrompt,
    ToolDefinition, ToolResultContent,
};

/// Estimate tokens for a text string using a multilingual heuristic:
/// - ASCII characters average ~4 chars per token
/// - Non-ASCII (Cyrillic, CJK, emoji) average ~1.5-2 chars per token
pub fn estimate_text_tokens(text: &str) -> u64 {
    if text.is_empty() {
        return 0;
    }
    let mut ascii_chars = 0usize;
    let mut non_ascii_chars = 0usize;
    for ch in text.chars() {
        if ch.is_ascii() {
            ascii_chars += 1;
        } else {
            non_ascii_chars += 1;
        }
    }
    let ascii_tokens = (ascii_chars as f64 / 3.8).ceil() as u64;
    let non_ascii_tokens = (non_ascii_chars as f64 / 1.7).ceil() as u64;
    (ascii_tokens + non_ascii_tokens).max(1)
}

fn estimate_image_tokens(source: &ImageSource) -> u64 {
    match source {
        ImageSource::Base64 { data, .. } => {
            // Rough decoded byte length -> Anthropic vision tile cost (~85 to ~1600 tokens)
            let bytes = (data.len() * 3) / 4;
            if bytes < 20_000 {
                256
            } else if bytes < 150_000 {
                768
            } else {
                1568
            }
        }
        ImageSource::Url { .. } => 1024,
    }
}

fn estimate_document_tokens(source: &DocumentSource) -> u64 {
    match source {
        DocumentSource::Text { data, .. } => estimate_text_tokens(data),
        DocumentSource::Base64 { data, media_type } => {
            let bytes = (data.len() * 3) / 4;
            if media_type.contains("pdf") {
                // Approximate ~1500 tokens per ~50KB page
                ((bytes as f64 / 50_000.0).ceil() as u64).max(1) * 1500
            } else {
                (bytes as u64 / 4).max(64)
            }
        }
        DocumentSource::Content { content } => content.iter().map(estimate_block_tokens).sum(),
        DocumentSource::Url { .. } => 1500,
    }
}

fn estimate_block_tokens(block: &ContentBlock) -> u64 {
    match block {
        ContentBlock::Text { text, .. } => estimate_text_tokens(text),
        ContentBlock::Image { source, .. } => estimate_image_tokens(source),
        ContentBlock::Document {
            source,
            title,
            context,
            ..
        } => {
            let mut total = estimate_document_tokens(source);
            if let Some(t) = title {
                total += estimate_text_tokens(t);
            }
            if let Some(c) = context {
                total += estimate_text_tokens(c);
            }
            total
        }
        ContentBlock::ToolUse { name, input, .. } => {
            16 + estimate_text_tokens(name) + estimate_text_tokens(&input.to_string())
        }
        ContentBlock::ToolResult { content, .. } => {
            12 + match content {
                Some(ToolResultContent::Text(s)) => estimate_text_tokens(s),
                Some(ToolResultContent::Blocks(bs)) => bs.iter().map(estimate_block_tokens).sum(),
                None => 0,
            }
        }
        ContentBlock::Thinking { thinking, .. } => estimate_text_tokens(thinking),
        ContentBlock::RedactedThinking { data } => (data.len() as u64 / 4).max(16),
        ContentBlock::ServerToolUse { name, input, .. } => {
            16 + estimate_text_tokens(name) + estimate_text_tokens(&input.to_string())
        }
        ContentBlock::WebSearchToolResult { content, .. } => {
            16 + estimate_text_tokens(&content.to_string())
        }
        ContentBlock::Other => 8,
    }
}

fn estimate_tools_tokens(tools: &[ToolDefinition]) -> u64 {
    if tools.is_empty() {
        return 0;
    }
    let mut total = 48u64; // Tool system framing overhead
    for t in tools {
        total += 16 + estimate_text_tokens(&t.name);
        if let Some(desc) = &t.description {
            total += estimate_text_tokens(desc);
        }
        total += estimate_text_tokens(&t.effective_input_schema().to_string());
    }
    total
}

pub fn estimate_request_tokens(req: &CountTokensRequest) -> u64 {
    let mut total = 8u64; // Base conversation framing

    if let Some(sys) = &req.system {
        total += match sys {
            SystemPrompt::Text(s) => estimate_text_tokens(s) + 4,
            SystemPrompt::Blocks(_) => estimate_text_tokens(&sys.to_plain_text()) + 4,
        };
    }

    if let Some(tools) = &req.tools {
        total += estimate_tools_tokens(tools);
    }

    for msg in &req.messages {
        total += 6; // Per-message role & framing
        total += match &msg.content {
            MessageContent::Text(s) => estimate_text_tokens(s),
            MessageContent::Blocks(blocks) => blocks.iter().map(estimate_block_tokens).sum(),
        };
    }

    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::anthropic::types::Message;

    #[test]
    fn counts_text_and_tools() {
        let req = CountTokensRequest {
            model: "claude-sonnet-4-6".into(),
            system: Some(SystemPrompt::Text("You are a helpful assistant.".into())),
            messages: vec![Message {
                role: "user".into(),
                content: MessageContent::Text("Привет! Расскажи про Rust.".into()),
            }],
            tools: None,
            thinking: None,
        };
        let n = estimate_request_tokens(&req);
        assert!(n > 15 && n < 100, "unexpected estimate: {n}");
    }
}
