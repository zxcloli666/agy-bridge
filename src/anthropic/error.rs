use axum::Json;
use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

#[derive(Debug, Clone)]
pub struct ApiError {
    pub status: StatusCode,
    pub error_type: &'static str,
    pub message: String,
    pub retry_after_secs: Option<u64>,
    pub agy_model: Option<String>,
}

#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    error: ErrorBody<'a>,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    #[serde(rename = "type")]
    error_type: &'static str,
    message: &'a str,
}

impl ApiError {
    pub fn invalid_request(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            error_type: "invalid_request_error",
            message: msg.into(),
            retry_after_secs: None,
            agy_model: None,
        }
    }

    pub fn authentication(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            error_type: "authentication_error",
            message: msg.into(),
            retry_after_secs: None,
            agy_model: None,
        }
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            error_type: "not_found_error",
            message: msg.into(),
            retry_after_secs: None,
            agy_model: None,
        }
    }

    pub fn rate_limit(msg: impl Into<String>) -> Self {
        Self::rate_limit_with_retry(msg, 60)
    }

    pub fn rate_limit_with_retry(msg: impl Into<String>, retry_after_secs: u64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            error_type: "rate_limit_error",
            message: msg.into(),
            retry_after_secs: Some(retry_after_secs.max(1)),
            agy_model: None,
        }
    }

    pub fn overloaded(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            error_type: "overloaded_error",
            message: msg.into(),
            retry_after_secs: None,
            agy_model: None,
        }
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            error_type: "api_error",
            message: msg.into(),
            retry_after_secs: None,
            agy_model: None,
        }
    }

    pub fn with_agy_model(mut self, model: impl Into<String>) -> Self {
        self.agy_model = Some(model.into());
        self
    }

    pub fn to_sse_json(&self) -> String {
        serde_json::to_string(&ErrorEnvelope {
            kind: "error",
            error: ErrorBody {
                error_type: self.error_type,
                message: &self.message,
            },
        })
        .unwrap_or_else(|_| {
            r#"{"type":"error","error":{"type":"api_error","message":"Internal serialization error"}}"#
                .to_string()
        })
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.error_type, self.message)
    }
}

impl std::error::Error for ApiError {}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorEnvelope {
            kind: "error",
            error: ErrorBody {
                error_type: self.error_type,
                message: &self.message,
            },
        };
        let mut resp = (self.status, Json(body)).into_response();
        if let Some(secs) = self.retry_after_secs {
            if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                resp.headers_mut().insert(header::RETRY_AFTER, val);
            }
            resp.headers_mut().insert(
                HeaderName::from_static("x-agy-rate-limited"),
                HeaderValue::from_static("true"),
            );
        }
        if let Some(ref model) = self.agy_model {
            if let Ok(val) = HeaderValue::from_str(model) {
                resp.headers_mut()
                    .insert(HeaderName::from_static("x-agy-model"), val);
            }
        }
        resp
    }
}
