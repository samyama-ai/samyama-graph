//! NLQ Client for LLM interactions

use crate::nlq::{NLQError, NLQResult};
use crate::persistence::tenant::{LLMProvider, NLQConfig};
use crate::outbound::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::sync::Arc;
use crate::clock::{Duration, Instant};

use crate::breaker::{self, Breaker, Permit, Unavailable};

/// Tokens a model reports for one call (COST-07, #1790).
///
/// Each field is what the provider said, or `None` when it said nothing:
/// a missing count is not a count of 0. OpenAI sends `usage`, Ollama
/// `prompt_eval_count` and `eval_count`, Gemini `usageMetadata`; the Claude
/// Code CLI's plain-text output carries none, and the mock calls no model.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct TokenUsage {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

impl TokenUsage {
    /// Prompt and completion counts, with the total the provider gave or,
    /// when it gave none, their sum.
    fn from_counts(prompt: Option<u64>, completion: Option<u64>, total: Option<u64>) -> Self {
        let total = total.or_else(|| Some(prompt? + completion?));
        Self {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: total,
        }
    }

    /// Whether the provider reported anything at all.
    pub fn is_reported(&self) -> bool {
        self.prompt_tokens.is_some()
            || self.completion_tokens.is_some()
            || self.total_tokens.is_some()
    }
}

/// One model call: its text, the tokens it used and how long it took.
#[derive(Clone, Debug)]
pub struct Completion {
    pub text: String,
    pub usage: TokenUsage,
    /// Wall-clock time of the call, from sending the request to having the
    /// parsed answer.
    pub latency: Duration,
    /// Whether a requested [`ResponseSchema`] was actually sent to the
    /// provider, so the answer is constrained by construction.
    ///
    /// `false` both when no schema was asked for and when one was asked for
    /// and the provider cannot take it -- see [`supports_response_schema`].
    /// A caller that needs the guarantee must read this rather than assume
    /// it: asking for a schema and being handed free text is the case a
    /// silent `Ok` would hide, and the answer still has to be validated.
    pub schema_enforced: bool,
}

/// A JSON Schema an answer must satisfy, for schema-constrained decoding
/// (`EVAL-09`, #1743; the runner that uses it is #2130).
///
/// The same schema is spelled differently by each HTTP provider, and
/// **they do not accept the same dialect**:
///
/// | provider | field | dialect |
/// |---|---|---|
/// | OpenAI / vLLM | `response_format.json_schema` | JSON Schema, and `strict` requires `additionalProperties: false` with every property listed in `required` |
/// | Ollama | `format` | JSON Schema |
/// | Anthropic | `output_config.format` | JSON Schema, with `additionalProperties: false` on every object and no size or range limits |
/// | Gemini | `generationConfig.responseSchema` | an OpenAPI 3.0 subset, which rejects `additionalProperties` among others |
///
/// Callers provide the common supported subset. The client closes objects
/// and checks required fields for OpenAI strict mode, converts type names and
/// rejects unsupported keywords for Gemini, and passes the schema unchanged to
/// Ollama. Unsupported constructs fail before a provider request is sent.
#[derive(Clone, Debug)]
pub struct ResponseSchema {
    /// A short name for the schema. OpenAI requires one; the others ignore it.
    pub name: String,
    /// The JSON Schema itself.
    pub schema: serde_json::Value,
}

/// Whether a provider can be asked for schema-constrained output at all.
///
/// The Claude Code CLI takes a prompt and returns text with no request body
/// to carry a schema, and the mock calls no model, so for those two a
/// requested schema is dropped and [`Completion::schema_enforced`] is
/// `false`. They are not errors: a caller that can validate and repair its
/// own output still works against them, which is why this reports a
/// capability instead of refusing the call.
pub fn supports_response_schema(provider: &LLMProvider) -> bool {
    match provider {
        LLMProvider::OpenAI
        | LLMProvider::Ollama
        | LLMProvider::Gemini
        | LLMProvider::Anthropic => true,
        LLMProvider::ClaudeCode | LLMProvider::Mock => false,
        // Refused by `new`, so not reachable through a constructed client.
        LLMProvider::AzureOpenAI => false,
    }
}

/// Convert the common signature schema subset to the dialect a provider
/// accepts. OpenAI strict mode requires closed objects and every property to
/// be required; Gemini uses uppercase OpenAPI types and rejects
/// `additionalProperties`; Anthropic requires closed objects and rejects size
/// and range limits; Ollama accepts JSON Schema objects directly.
fn provider_schema(schema: &Value, provider: &LLMProvider) -> NLQResult<Value> {
    match provider {
        LLMProvider::OpenAI => normalize_openai_schema(schema, "$"),
        LLMProvider::Gemini => normalize_gemini_schema(schema, "$"),
        LLMProvider::Anthropic => Ok(normalize_anthropic_schema(schema)),
        LLMProvider::Ollama => Ok(schema.clone()),
        _ => Ok(schema.clone()),
    }
    .map_err(|message| NLQError::ConfigError(format!("unsupported response schema: {message}")))
}

/// Close every object and drop the limits Anthropic refuses. Dropping them
/// loses no check: `SignatureRunner` validates the answer against the caller's
/// own schema.
fn normalize_anthropic_schema(schema: &Value) -> Value {
    let Some(source) = schema.as_object() else {
        return schema.clone();
    };
    let mut result = Map::new();
    for (key, value) in source {
        match key.as_str() {
            "minimum" | "maximum" | "minLength" | "maxLength" | "minItems" | "maxItems" => {}
            "properties" => {
                let properties = value.as_object().map(|properties| {
                    properties
                        .iter()
                        .map(|(name, property)| (name.clone(), normalize_anthropic_schema(property)))
                        .collect()
                });
                result.insert(key.clone(), properties.map_or_else(|| value.clone(), Value::Object));
            }
            "items" => {
                result.insert(key.clone(), normalize_anthropic_schema(value));
            }
            _ => {
                result.insert(key.clone(), value.clone());
            }
        }
    }
    if source.get("type").and_then(Value::as_str) == Some("object") {
        result.insert("additionalProperties".into(), Value::Bool(false));
    }
    Value::Object(result)
}

fn normalize_openai_schema(schema: &Value, path: &str) -> Result<Value, String> {
    let source = schema
        .as_object()
        .ok_or_else(|| format!("{path} must be a schema object"))?;
    let mut result = Map::new();
    for key in source.keys() {
        if !matches!(
            key.as_str(),
            "type"
                | "properties"
                | "required"
                | "items"
                | "enum"
                | "const"
                | "minimum"
                | "maximum"
                | "minLength"
                | "maxLength"
                | "minItems"
                | "maxItems"
                | "description"
                | "additionalProperties"
        ) {
            return Err(format!("keyword `{key}` is not supported at {path}"));
        }
    }
    if source
        .get("additionalProperties")
        .is_some_and(|value| value != &Value::Bool(false))
    {
        return Err(format!(
            "{path}.additionalProperties must be false in OpenAI strict mode"
        ));
    }
    for key in [
        "type",
        "enum",
        "const",
        "minimum",
        "maximum",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "description",
    ] {
        if let Some(value) = source.get(key) {
            result.insert(key.into(), value.clone());
        }
    }
    match source.get("type").and_then(Value::as_str) {
        Some("object") => {
            let properties = source
                .get("properties")
                .and_then(Value::as_object)
                .ok_or_else(|| format!("{path}.properties must be an object"))?;
            let required: Vec<String> = source
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            if properties.keys().any(|name| !required.contains(name)) {
                return Err(format!("{path} has optional fields; OpenAI strict mode requires every property in `required`"));
            }
            let mut normalized = Map::new();
            for (name, property) in properties {
                normalized.insert(
                    name.clone(),
                    normalize_openai_schema(property, &format!("{path}.properties.{name}"))?,
                );
            }
            result.insert("properties".into(), Value::Object(normalized));
            result.insert(
                "required".into(),
                Value::Array(required.into_iter().map(Value::String).collect()),
            );
            result.insert("additionalProperties".into(), Value::Bool(false));
        }
        Some("array") => {
            let items = source
                .get("items")
                .ok_or_else(|| format!("{path}.items is required for arrays"))?;
            result.insert(
                "items".into(),
                normalize_openai_schema(items, &format!("{path}.items"))?,
            );
        }
        Some("string" | "integer" | "number" | "boolean" | "null") => {}
        Some(other) => return Err(format!("unsupported type `{other}` at {path}")),
        None => return Err(format!("{path}.type is required")),
    }
    Ok(Value::Object(result))
}

fn normalize_gemini_schema(schema: &Value, path: &str) -> Result<Value, String> {
    let source = schema
        .as_object()
        .ok_or_else(|| format!("{path} must be a schema object"))?;
    let mut result = Map::new();
    for key in source.keys() {
        if !matches!(
            key.as_str(),
            "type"
                | "properties"
                | "required"
                | "items"
                | "enum"
                | "description"
                | "nullable"
                | "format"
        ) {
            return Err(format!(
                "keyword `{key}` is not supported by Gemini at {path}"
            ));
        }
    }
    if let Some(kind) = source.get("type").and_then(Value::as_str) {
        let upper = match kind {
            "object" => "OBJECT",
            "array" => "ARRAY",
            "string" => "STRING",
            "integer" => "INTEGER",
            "number" => "NUMBER",
            "boolean" => "BOOLEAN",
            "null" => "NULL",
            other => return Err(format!("unsupported type `{other}` at {path}")),
        };
        result.insert("type".into(), Value::String(upper.into()));
    } else {
        return Err(format!("{path}.type is required"));
    }
    for key in ["required", "enum", "description", "nullable", "format"] {
        if let Some(value) = source.get(key) {
            result.insert(key.into(), value.clone());
        }
    }
    if let Some(properties) = source.get("properties") {
        let properties = properties
            .as_object()
            .ok_or_else(|| format!("{path}.properties must be an object"))?;
        let mut normalized = Map::new();
        for (name, property) in properties {
            normalized.insert(
                name.clone(),
                normalize_gemini_schema(property, &format!("{path}.properties.{name}"))?,
            );
        }
        result.insert("properties".into(), Value::Object(normalized));
    }
    if let Some(items) = source.get("items") {
        result.insert(
            "items".into(),
            normalize_gemini_schema(items, &format!("{path}.items"))?,
        );
    }
    Ok(Value::Object(result))
}

fn mock_structured_response(name: &str) -> String {
    match name {
        "smriti_tool_planner_v1" => r#"{"calls":[]}"#.into(),
        "smriti_nlq_cypher_v1" => r#"{"cypher":"MATCH (n) RETURN n LIMIT 10"}"#.into(),
        "smriti_gak_enrich_scalar_v1" => r#"{"value":"UNKNOWN"}"#.into(),
        "smriti_gak_enrich_relationship_v1" => r#"{"targets":[]}"#.into(),
        _ => "MATCH (n) RETURN n LIMIT 10".into(),
    }
}

pub struct NLQClient {
    client: Client,
    config: NLQConfig,
    api_base_url: String,
    breaker: Arc<Breaker>,
    /// Nobody waits for the answer, so calls are not refused.
    background: bool,
    cli_timeout: Duration,
}

/// Default timeout for `NLQClient` HTTP requests and `claude -p` subprocesses.
const DEFAULT_LLM_TIMEOUT_SECS: u64 = 60;
/// Maximum diagnostic excerpt included from failed CLI/HTTP responses.
const MAX_ERROR_EXCERPT_CHARS: usize = 512;

/// Refuse a provider `generate_cypher` has no implementation for.
///
/// `azure` parses because the name is shared with embedding and agent configs,
/// but NLQ has no client for it yet and refuses it at construction time.
pub fn check_implemented(provider: &LLMProvider) -> NLQResult<()> {
    match provider {
        LLMProvider::OpenAI
        | LLMProvider::Anthropic
        | LLMProvider::Ollama
        | LLMProvider::Gemini
        | LLMProvider::ClaudeCode
        | LLMProvider::Mock => Ok(()),
        LLMProvider::AzureOpenAI => Err(NLQError::ConfigError(format!(
            "NLQ provider {provider:?} is not implemented; use openai, anthropic, ollama, gemini, \
             claudecode or mock"
        ))),
    }
}

/// Where requests for `config` go: `NLQ_API_BASE_URL` when set, the
/// provider's public endpoint otherwise. Empty for a provider with no network
/// endpoint (Claude Code, Mock) and for Azure, which has no default and must be
/// configured. `samyama-cli doctor` reads this so it checks the address the
/// server would call, not a copy of it (#2082).
pub fn api_base_url(config: &NLQConfig) -> String {
    config.api_base_url.clone().unwrap_or_else(|| {
        match config.provider {
            LLMProvider::OpenAI => "https://api.openai.com/v1".to_string(),
            LLMProvider::Ollama => "http://localhost:11434".to_string(),
            LLMProvider::Gemini => "https://generativelanguage.googleapis.com/v1beta".to_string(),
            LLMProvider::AzureOpenAI => String::new(),
            LLMProvider::Anthropic => "https://api.anthropic.com/v1".to_string(),
            LLMProvider::ClaudeCode => String::new(),
            LLMProvider::Mock => String::new(),
        }
    })
}

impl NLQClient {
    pub fn new(config: &NLQConfig) -> NLQResult<Self> {
        check_implemented(&config.provider)?;
        let timeout_secs = std::env::var("NLQ_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&s| s > 0)
            .unwrap_or(DEFAULT_LLM_TIMEOUT_SECS);
        let timeout = Duration::from_secs(timeout_secs);
        let client = Client::builder()
            .timeout(timeout)
            .connect_timeout(breaker::CONNECT_TIMEOUT)
            .build()
            .map_err(|e| NLQError::ConfigError(e.to_string()))?;

        let api_base_url = api_base_url(config);

        let breaker = breaker::for_backend(&format!("language model ({:?})", config.provider), &api_base_url);
        Ok(Self {
            client,
            breaker,
            background: false,
            config: config.clone(),
            api_base_url,
            cli_timeout: timeout,
        })
    }

    /// For work nobody waits on: calls go out even while the provider is
    /// known to be failing (see [`crate::breaker`]).
    pub fn for_background(mut self) -> Self {
        self.background = true;
        self
    }

    /// Why calls are being refused without being sent, if they are.
    pub fn unavailable(&self) -> Option<Unavailable> {
        self.breaker.unavailable()
    }

    /// The model's answer to `prompt`. See [`Self::complete`] for its tokens
    /// and latency.
    pub async fn generate_cypher(&self, prompt: &str) -> NLQResult<String> {
        self.complete(prompt).await.map(|c| c.text)
    }

    /// The model's answer to `prompt`, with the tokens it used and how long
    /// the call took. Every call is also counted in `/metrics`
    /// ([`crate::nlq::metrics`]), so agent and enrichment calls through this
    /// client are counted as well as NLQ.
    /// Whether this client's provider can be asked for schema-constrained
    /// output at all -- [`supports_response_schema`] for the provider this
    /// client was built for.
    ///
    /// A caller that can read free text is better off asking for it when this
    /// is `false`: asking for JSON a provider has no way to be held to spends
    /// the repair budget to arrive at the same text it would have returned
    /// first time.
    pub fn supports_response_schema(&self) -> bool {
        supports_response_schema(&self.config.provider)
    }

    pub async fn complete(&self, prompt: &str) -> NLQResult<Completion> {
        self.complete_structured(prompt, None).await
    }

    /// The model's answer to `prompt`, asked to satisfy `schema`.
    ///
    /// When `schema` is `Some` and the provider can take one
    /// ([`supports_response_schema`]), it is sent in that provider's own
    /// field and the answer comes back constrained by construction, with
    /// [`Completion::schema_enforced`] set. When the provider cannot take
    /// one, the call still goes out unconstrained and `schema_enforced` is
    /// `false` -- the caller is told rather than refused, because a caller
    /// that validates its own output works either way.
    ///
    /// The answer is **not** validated against `schema` here. A provider can
    /// return something that does not satisfy it (and Gemini and OpenAI
    /// disagree about which schemas they will even accept), so validating
    /// and repairing belongs to the caller. That is #2130's `SignatureRunner`;
    /// this is the transport it needs.
    pub async fn complete_structured(
        &self,
        prompt: &str,
        schema: Option<&ResponseSchema>,
    ) -> NLQResult<Completion> {
        let started = Instant::now();
        let prepared_schema = schema
            .filter(|_| supports_response_schema(&self.config.provider))
            .map(|schema| {
                Ok(ResponseSchema {
                    name: schema.name.clone(),
                    schema: provider_schema(&schema.schema, &self.config.provider)?,
                })
            })
            .transpose()?;
        let sent = prepared_schema.as_ref();
        // Before the metrics: a refused call reached no model, and would count
        // as a very fast one.
        let permit = if self.background {
            self.breaker.admit_background()
        } else {
            self.breaker.admit().map_err(|u| NLQError::NetworkError(u.to_string()))?
        };
        // One span per model call (#2077), so a trace shows an NLQ request's
        // time in the provider beside the graph work. Tokens and latency are
        // recorded once the answer is in.
        let span = tracing::info_span!(
            "samyama.ai.llm_call",
            provider = ?self.config.provider,
            model = %self.config.model,
            prompt_tokens = tracing::field::Empty,
            completion_tokens = tracing::field::Empty,
            latency_ms = tracing::field::Empty,
            failed = tracing::field::Empty,
        );
        let answer = tracing::Instrument::instrument(async { match self.config.provider {
            LLMProvider::OpenAI => self.openai_chat(prompt, sent, &permit).await,
            LLMProvider::Anthropic => self.anthropic_chat(prompt, sent, &permit).await,
            LLMProvider::Ollama => self.ollama_chat(prompt, sent, &permit).await,
            LLMProvider::Gemini => self.gemini_chat(prompt, sent, &permit).await,
            LLMProvider::ClaudeCode => self.claude_code_generate(prompt).await,
            LLMProvider::Mock => Ok((
                schema.map_or_else(
                    || "MATCH (n) RETURN n LIMIT 10".to_string(),
                    |schema| mock_structured_response(&schema.name),
                ),
                TokenUsage::default(),
            )),
            // Refused by `new`, so not reachable through a constructed client.
            LLMProvider::AzureOpenAI => {
                check_implemented(&self.config.provider)
                    .map(|()| (String::new(), TokenUsage::default()))
            }
        } }, span.clone()).await;
        let latency = started.elapsed();
        span.record("latency_ms", latency.as_millis() as i64);
        span.record("failed", answer.is_err());
        if let Ok((_, usage)) = &answer {
            if let Some(n) = usage.prompt_tokens {
                span.record("prompt_tokens", n as i64);
            }
            if let Some(n) = usage.completion_tokens {
                span.record("completion_tokens", n as i64);
            }
        }
        match answer {
            Ok((text, usage)) => {
                crate::nlq::metrics::record_call(latency, &usage);
                Ok(Completion {
                    text,
                    usage,
                    latency,
                    schema_enforced: sent.is_some(),
                })
            }
            Err(e) => {
                crate::nlq::metrics::record_failure(latency);
                Err(e)
            }
        }
    }

    async fn openai_chat(
        &self,
        prompt: &str,
        schema: Option<&ResponseSchema>,
        permit: &Permit,
    ) -> NLQResult<(String, TokenUsage)> {
        #[derive(Serialize)]
        struct Message {
            role: String,
            content: String,
        }

        #[derive(Serialize)]
        struct Request<'a> {
            model: &'a str,
            messages: Vec<Message>,
            temperature: f32,
            /// Omitted entirely when no schema was asked for, so a request
            /// without one is byte-for-byte what it was before.
            #[serde(skip_serializing_if = "Option::is_none")]
            response_format: Option<ResponseFormat<'a>>,
        }

        #[derive(Serialize)]
        struct ResponseFormat<'a> {
            #[serde(rename = "type")]
            kind: &'static str,
            json_schema: JsonSchema<'a>,
        }

        #[derive(Serialize)]
        struct JsonSchema<'a> {
            name: &'a str,
            schema: &'a serde_json::Value,
            /// `strict` is what makes the decode constrained rather than
            /// merely requested, which is the point of `EVAL-09`. OpenAI
            /// only accepts it for a schema with
            /// `additionalProperties: false` and every property in
            /// `required`; a schema without those is rejected with a 400
            /// rather than silently relaxed.
            strict: bool,
        }

        #[derive(Deserialize)]
        struct Response {
            choices: Vec<Choice>,
            #[serde(default)]
            usage: Option<Usage>,
        }

        #[derive(Deserialize)]
        struct Usage {
            prompt_tokens: Option<u64>,
            completion_tokens: Option<u64>,
            total_tokens: Option<u64>,
        }

        #[derive(Deserialize)]
        struct Choice {
            message: MessageContent,
        }

        #[derive(Deserialize)]
        struct MessageContent {
            content: String,
        }

        let api_key = self
            .config
            .api_key
            .as_ref()
            .ok_or_else(|| NLQError::ConfigError("OpenAI requires API key".to_string()))?;
        let system_prompt = self
            .config
            .system_prompt
            .clone()
            .unwrap_or_else(|| "You are a Cypher expert.".to_string());

        let url = format!("{}/chat/completions", self.api_base_url);
        let request = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {}", api_key))
            .json(&Request {
                model: &self.config.model,
                messages: vec![
                    Message {
                        role: "system".to_string(),
                        content: system_prompt,
                    },
                    Message {
                        role: "user".to_string(),
                        content: prompt.to_string(),
                    },
                ],
                temperature: 0.0,
                response_format: schema.map(|s| ResponseFormat {
                    kind: "json_schema",
                    json_schema: JsonSchema {
                        name: &s.name,
                        schema: &s.schema,
                        strict: true,
                    },
                }),
            });
        let resp = permit.send(request).await.map_err(NLQError::NetworkError)?;

        if !resp.status.is_success() {
            return Err(NLQError::ApiError(format!(
                "OpenAI error: {}",
                resp.status
            )));
        }

        let result: Response = resp.json()
            .map_err(|e| NLQError::SerializationError(e.to_string()))?;
        let usage = result.usage.map_or_else(TokenUsage::default, |u| {
            TokenUsage::from_counts(u.prompt_tokens, u.completion_tokens, u.total_tokens)
        });
        let text = result
            .choices
            .first()
            .map(|c| c.message.content.clone())
            .unwrap_or_default();
        Ok((text, usage))
    }

    async fn ollama_chat(
        &self,
        prompt: &str,
        schema: Option<&ResponseSchema>,
        permit: &Permit,
    ) -> NLQResult<(String, TokenUsage)> {
        #[derive(Serialize)]
        struct Request<'a> {
            model: &'a str,
            prompt: String,
            system: String,
            stream: bool,
            /// Ollama takes the JSON Schema itself here, not a wrapper, and
            /// has no name for it. Omitted when no schema was asked for.
            #[serde(skip_serializing_if = "Option::is_none")]
            format: Option<&'a serde_json::Value>,
        }

        #[derive(Deserialize)]
        struct Response {
            response: String,
            /// Tokens in the prompt; Ollama omits it when the prompt was cached.
            prompt_eval_count: Option<u64>,
            /// Tokens generated.
            eval_count: Option<u64>,
        }

        let system_prompt = self
            .config
            .system_prompt
            .clone()
            .unwrap_or_else(|| "You are a Cypher expert.".to_string());

        let url = format!("{}/api/generate", self.api_base_url);
        let request = self
            .client
            .post(&url)
            .json(&Request {
                model: &self.config.model,
                prompt: prompt.to_string(),
                system: system_prompt,
                stream: false,
                format: schema.map(|s| &s.schema),
            });
        let resp = permit.send(request).await.map_err(NLQError::NetworkError)?;

        if !resp.status.is_success() {
            return Err(NLQError::ApiError(format!(
                "Ollama error: {}",
                resp.status
            )));
        }

        let result: Response = resp.json()
            .map_err(|e| NLQError::SerializationError(e.to_string()))?;
        let usage = TokenUsage::from_counts(result.prompt_eval_count, result.eval_count, None);
        Ok((result.response, usage))
    }

    async fn anthropic_chat(
        &self,
        prompt: &str,
        schema: Option<&ResponseSchema>,
        permit: &Permit,
    ) -> NLQResult<(String, TokenUsage)> {
        /// Room for the answer and for the thinking current models do first,
        /// which counts against the same limit.
        const MAX_TOKENS: u32 = 16_000;

        #[derive(Serialize)]
        struct Message<'a> {
            role: &'static str,
            content: &'a str,
        }

        #[derive(Serialize)]
        struct OutputFormat<'a> {
            #[serde(rename = "type")]
            kind: &'static str,
            schema: &'a serde_json::Value,
        }

        #[derive(Serialize)]
        struct OutputConfig<'a> {
            format: OutputFormat<'a>,
        }

        // No `temperature` and no forced `tool_choice`: current Claude models
        // answer either with a 400. `output_config.format` is the field that
        // holds the answer to a schema on every supported model.
        #[derive(Serialize)]
        struct Request<'a> {
            model: &'a str,
            max_tokens: u32,
            system: String,
            messages: Vec<Message<'a>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            output_config: Option<OutputConfig<'a>>,
        }

        #[derive(Deserialize)]
        struct Response {
            #[serde(default)]
            content: Vec<ContentBlock>,
            #[serde(default)]
            usage: Option<Usage>,
            #[serde(default)]
            stop_reason: Option<String>,
        }

        #[derive(Deserialize)]
        #[serde(tag = "type")]
        enum ContentBlock {
            #[serde(rename = "text")]
            Text { text: String },
            #[serde(other)]
            Other,
        }

        #[derive(Deserialize)]
        struct Usage {
            input_tokens: Option<u64>,
            #[serde(default)]
            cache_creation_input_tokens: Option<u64>,
            #[serde(default)]
            cache_read_input_tokens: Option<u64>,
            output_tokens: Option<u64>,
        }

        let api_key = self
            .config
            .api_key
            .as_ref()
            .ok_or_else(|| NLQError::ConfigError("Anthropic requires API key".to_string()))?;
        let system_prompt = self
            .config
            .system_prompt
            .clone()
            .unwrap_or_else(|| "You are a Cypher expert.".to_string());

        let url = format!("{}/messages", self.api_base_url);
        let request = self
            .client
            .post(&url)
            .header("x-api-key", api_key)
            .header("anthropic-version", "2023-06-01")
            .json(&Request {
                model: &self.config.model,
                max_tokens: MAX_TOKENS,
                system: system_prompt,
                messages: vec![Message {
                    role: "user",
                    content: prompt,
                }],
                output_config: schema.map(|s| OutputConfig {
                    format: OutputFormat {
                        kind: "json_schema",
                        schema: &s.schema,
                    },
                }),
            });
        let resp = permit.send(request).await.map_err(NLQError::NetworkError)?;

        let status = resp.status;
        if !status.is_success() {
            let body = resp.text();
            let excerpt = truncate_diagnostic(&body);
            let detail = if excerpt.is_empty() {
                format!("Anthropic error: {status}")
            } else {
                format!("Anthropic error ({status}): {excerpt}")
            };
            return Err(NLQError::ApiError(detail));
        }

        let result: Response = resp.json()
            .map_err(|e| NLQError::SerializationError(e.to_string()))?;

        let usage = result.usage.map_or_else(TokenUsage::default, |u| {
            let prompt = u.input_tokens.map(|n| {
                n.saturating_add(u.cache_creation_input_tokens.unwrap_or(0))
                    .saturating_add(u.cache_read_input_tokens.unwrap_or(0))
            });
            TokenUsage::from_counts(prompt, u.output_tokens, None)
        });

        // These arrive as HTTP 200 with a partial or empty answer.
        if let Some(reason @ ("refusal" | "max_tokens" | "schema_enforcement_failed")) =
            result.stop_reason.as_deref()
        {
            return Err(NLQError::ApiError(format!(
                "Anthropic stopped without a usable answer (stop_reason: {reason})"
            )));
        }

        let mut texts = Vec::new();
        for block in result.content {
            if let ContentBlock::Text { text } = block {
                texts.push(text);
            }
        }
        Ok((texts.join(""), usage))
    }

    #[cfg(not(feature = "server"))]
    async fn claude_code_generate(&self, _prompt: &str) -> NLQResult<(String, TokenUsage)> {
        Err(NLQError::ConfigError(
            "Claude Code runs as a process, which needs a build with the `server` feature".to_string(),
        ))
    }

    #[cfg(feature = "server")]
    async fn claude_code_generate(&self, prompt: &str) -> NLQResult<(String, TokenUsage)> {
        run_claude_code_subprocess(
            "claude",
            &[
                "-p",
                prompt,
                "--max-turns",
                "2",
                // JSON, so the answer comes with its token counts (#1732); the
                // plain-text form carried none and every call read as unknown.
                "--output-format",
                "json",
                // Stateless headless execution: do not accumulate session files on every query (#2693).
                "--no-session-persistence",
            ],
            self.cli_timeout,
        )
        .await
    }

    async fn gemini_chat(
        &self,
        prompt: &str,
        schema: Option<&ResponseSchema>,
        permit: &Permit,
    ) -> NLQResult<(String, TokenUsage)> {
        #[derive(Serialize)]
        struct Request<'a> {
            contents: Vec<Content>,
            #[serde(rename = "generationConfig")]
            generation_config: GenerationConfig<'a>,
        }

        #[derive(Serialize, Deserialize)]
        struct Content {
            role: Option<String>,
            parts: Vec<Part>,
        }

        #[derive(Serialize, Deserialize)]
        struct Part {
            text: String,
        }

        #[derive(Serialize)]
        struct GenerationConfig<'a> {
            temperature: f32,
            /// Gemini constrains the decode only when *both* of these are
            /// set: the schema alone is ignored without the MIME type.
            /// Both are omitted when no schema was asked for.
            #[serde(rename = "responseMimeType", skip_serializing_if = "Option::is_none")]
            response_mime_type: Option<&'static str>,
            /// An OpenAPI 3.0 schema subset, converted from the common
            /// signature schema before this request is built.
            #[serde(rename = "responseSchema", skip_serializing_if = "Option::is_none")]
            response_schema: Option<&'a serde_json::Value>,
        }

        #[derive(Deserialize)]
        struct Response {
            candidates: Option<Vec<Candidate>>,
            #[serde(rename = "usageMetadata")]
            usage_metadata: Option<UsageMetadata>,
        }

        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct UsageMetadata {
            prompt_token_count: Option<u64>,
            candidates_token_count: Option<u64>,
            total_token_count: Option<u64>,
        }

        #[derive(Deserialize)]
        struct Candidate {
            content: Content,
        }

        let api_key = self
            .config
            .api_key
            .as_ref()
            .ok_or_else(|| NLQError::ConfigError("Gemini requires API key".to_string()))?;
        let system_prompt = self
            .config
            .system_prompt
            .clone()
            .unwrap_or_else(|| "You are a Cypher expert.".to_string());

        // Combine system prompt and user prompt because Gemini v1beta doesn't strictly have 'system' role in all endpoints
        // or effectively treats user/model turns.
        // A simple approach is prepending the system instruction.
        let full_prompt = format!("{}\n\nQuestion: {}", system_prompt, prompt);

        let url = format!(
            "{}/models/{}:generateContent?key={}",
            self.api_base_url, self.config.model, api_key
        );

        let request = self
            .client
            .post(&url)
            .json(&Request {
                contents: vec![Content {
                    role: Some("user".to_string()),
                    parts: vec![Part { text: full_prompt }],
                }],
                generation_config: GenerationConfig {
                    temperature: 0.0,
                    response_mime_type: schema.map(|_| "application/json"),
                    response_schema: schema.map(|s| &s.schema),
                },
            });
        let resp = permit.send(request).await.map_err(NLQError::NetworkError)?;

        if !resp.status.is_success() {
            let text = resp.text();
            return Err(NLQError::ApiError(format!("Gemini error: {}", text)));
        }

        let result: Response = resp.json()
            .map_err(|e| NLQError::SerializationError(e.to_string()))?;
        let usage = result.usage_metadata.map_or_else(TokenUsage::default, |u| {
            TokenUsage::from_counts(
                u.prompt_token_count,
                u.candidates_token_count,
                u.total_token_count,
            )
        });

        if let Some(candidates) = result.candidates {
            if let Some(first) = candidates.first() {
                if let Some(part) = first.content.parts.first() {
                    return Ok((part.text.clone(), usage));
                }
            }
        }

        Ok((String::new(), usage))
    }
}

/// The answer and token counts from `claude -p --output-format json` (#1732).
///
/// The CLI prints one JSON object: `result` is the answer, and `usage` has
/// `input_tokens`, `output_tokens` and the cache counts. Every input token is a
/// prompt token whether it was read from the cache, written to it or neither,
/// so the three are summed. Output that is not that object -- an older CLI
/// that ignored the flag -- is taken as the answer itself, with no counts,
/// as before.
fn parse_claude_code_output(stdout: &str) -> NLQResult<(String, TokenUsage)> {
    let text = stdout.trim();
    let Ok(serde_json::Value::Object(v)) = serde_json::from_str::<serde_json::Value>(text) else {
        return Ok((text.to_string(), TokenUsage::default()));
    };
    let Some(answer) = v.get("result").and_then(|r| r.as_str()) else {
        return Ok((text.to_string(), TokenUsage::default()));
    };
    if v.get("is_error").and_then(|e| e.as_bool()) == Some(true) {
        return Err(NLQError::ApiError(format!("Claude Code CLI reported an error: {answer}")));
    }
    let usage = v.get("usage");
    let count = |k: &str| usage.and_then(|u| u.get(k)).and_then(|n| n.as_u64());
    let prompt = count("input_tokens").map(|n| {
        n + count("cache_creation_input_tokens").unwrap_or(0) + count("cache_read_input_tokens").unwrap_or(0)
    });
    Ok((answer.trim().to_string(), TokenUsage::from_counts(prompt, count("output_tokens"), None)))
}

fn truncate_diagnostic(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= MAX_ERROR_EXCERPT_CHARS {
        trimmed.to_string()
    } else {
        let prefix: String = trimmed.chars().take(MAX_ERROR_EXCERPT_CHARS).collect();
        format!("{prefix}...")
    }
}

/// Extract a concise diagnostic from `claude -p` stdout on non-zero exit:
/// if stdout is a JSON envelope carrying `"result"` or `"error"`, prefer that
/// message; otherwise use trimmed stdout directly (#2693).
fn extract_cli_stdout_diagnostic(stdout: &str) -> String {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed) {
        if let Some(res) = map.get("result").and_then(Value::as_str) {
            if !res.trim().is_empty() {
                return truncate_diagnostic(res);
            }
        }
        if let Some(err) = map.get("error") {
            if let Some(s) = err.as_str() {
                if !s.trim().is_empty() {
                    return truncate_diagnostic(s);
                }
            } else if let Some(s) = err.get("message").and_then(Value::as_str) {
                if !s.trim().is_empty() {
                    return truncate_diagnostic(s);
                }
            }
        }
    }
    truncate_diagnostic(trimmed)
}

#[cfg(feature = "server")]
async fn run_claude_code_subprocess(
    program: &str,
    args: &[&str],
    timeout: Duration,
) -> NLQResult<(String, TokenUsage)> {
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .env_remove("CLAUDECODE")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);

    let child = cmd
        .spawn()
        .map_err(|e| NLQError::ApiError(format!("Claude Code CLI error: {e}")))?;

    let output = tokio::time::timeout(timeout, child.wait_with_output())
        .await
        .map_err(|_| {
            NLQError::ApiError(format!(
                "Claude Code CLI timed out after {:.1}s (subprocess killed)",
                timeout.as_secs_f64()
            ))
        })?
        .map_err(|e| NLQError::ApiError(format!("Claude Code CLI error: {e}")))?;

    if !output.status.success() {
        let status_desc = match output.status.code() {
            Some(code) => format!("exit status {code}"),
            None => format!("{}", output.status),
        };
        let stderr = truncate_diagnostic(&String::from_utf8_lossy(&output.stderr));
        let stdout = extract_cli_stdout_diagnostic(&String::from_utf8_lossy(&output.stdout));
        let detail = match (stderr.is_empty(), stdout.is_empty()) {
            (false, false) => format!("stderr: {stderr}; stdout: {stdout}"),
            (false, true) => stderr,
            (true, false) => stdout,
            (true, true) => "no output on stderr or stdout".to_string(),
        };
        return Err(NLQError::ApiError(format!(
            "Claude Code CLI failed ({status_desc}): {detail}"
        )));
    }

    parse_claude_code_output(&String::from_utf8_lossy(&output.stdout))
}

#[cfg(test)]
#[path = "client_cov_tests.rs"]
mod cov_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn mock_config() -> NLQConfig {
        NLQConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock-model".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        }
    }

    #[test]
    fn test_nlq_client_new_mock() {
        let config = mock_config();
        let client = NLQClient::new(&config);
        assert!(client.is_ok());
    }

    #[tokio::test]
    async fn test_nlq_client_generate_cypher_mock() {
        let config = mock_config();
        let client = NLQClient::new(&config).unwrap();
        let result = client.generate_cypher("Who knows Alice?").await;
        assert!(result.is_ok());
        let cypher = result.unwrap();
        assert!(cypher.contains("MATCH")); // Mock returns "MATCH (n) RETURN n LIMIT 10"
    }

    #[test]
    fn test_nlq_client_new_openai() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::OpenAI,
            model: "gpt-4o".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: None,
            system_prompt: Some("You are a Cypher expert.".to_string()),
        };
        let client = NLQClient::new(&config);
        assert!(client.is_ok());
    }

    #[test]
    fn test_nlq_client_new_ollama() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Ollama,
            model: "llama3".to_string(),
            api_key: None,
            api_base_url: Some("http://localhost:11434".to_string()),
            system_prompt: None,
        };
        let client = NLQClient::new(&config);
        assert!(client.is_ok());
    }

    #[test]
    fn test_nlq_client_new_gemini() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Gemini,
            model: "gemini-pro".to_string(),
            api_key: Some("test-key".to_string()),
            api_base_url: None,
            system_prompt: None,
        };
        let client = NLQClient::new(&config);
        assert!(client.is_ok());
    }

    #[test]
    fn test_nlq_client_new_anthropic() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Anthropic,
            model: "claude-sonnet-4-5".to_string(),
            api_key: Some("test-key".to_string()),
            api_base_url: None,
            system_prompt: None,
        };
        let client = NLQClient::new(&config).expect("Anthropic HTTP client implemented");
        assert_eq!(client.api_base_url, "https://api.anthropic.com/v1");
    }

    #[test]
    fn test_nlq_client_new_azure() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::AzureOpenAI,
            model: "gpt-4".to_string(),
            api_key: Some("test-key".to_string()),
            api_base_url: Some("https://myendpoint.openai.azure.com".to_string()),
            system_prompt: None,
        };
        let client = NLQClient::new(&config);
        assert!(client.is_err());
    }

    #[test]
    fn test_nlq_client_new_claude_code() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::ClaudeCode,
            model: "claude".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        };
        let client = NLQClient::new(&config);
        assert!(client.is_ok());
    }

    #[test]
    fn test_nlq_client_custom_base_url() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::OpenAI,
            model: "gpt-4".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: Some("https://custom.api.example.com/v1".to_string()),
            system_prompt: Some("Custom system prompt".to_string()),
        };
        let client = NLQClient::new(&config);
        assert!(client.is_ok());
    }

    #[test]
    fn test_unimplemented_provider_is_refused_at_construction() {
        for provider in [LLMProvider::AzureOpenAI] {
            let config = NLQConfig {
                enabled: true,
                provider: provider.clone(),
                model: "m".to_string(),
                api_key: Some("test-key".to_string()),
                api_base_url: Some("https://test.example.com".to_string()),
                system_prompt: None,
            };
            let err = NLQClient::new(&config).err().expect("refused");
            let msg = err.to_string();
            assert!(
                msg.contains("not implemented") && msg.contains("ollama"),
                "{msg}"
            );
            assert!(
                crate::nlq::NLQPipeline::new(config).is_err(),
                "{provider:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_generate_cypher_mock_returns_valid_cypher() {
        let config = mock_config();
        let client = NLQClient::new(&config).unwrap();
        let result = client.generate_cypher("Find all people").await.unwrap();
        assert_eq!(result, "MATCH (n) RETURN n LIMIT 10");
    }

    // ========== Coverage batch: additional NLQ client tests ==========

    #[test]
    fn test_nlq_client_default_base_urls() {
        // OpenAI default base URL
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::OpenAI,
            model: "gpt-4".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: None,
            system_prompt: None,
        };
        let client = NLQClient::new(&config).unwrap();
        assert_eq!(client.api_base_url, "https://api.openai.com/v1");

        // Ollama default base URL
        let config_ollama = NLQConfig {
            enabled: true,
            provider: LLMProvider::Ollama,
            model: "llama3".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        };
        let client_ollama = NLQClient::new(&config_ollama).unwrap();
        assert_eq!(client_ollama.api_base_url, "http://localhost:11434");

        // Gemini default base URL
        let config_gemini = NLQConfig {
            enabled: true,
            provider: LLMProvider::Gemini,
            model: "gemini-pro".to_string(),
            api_key: Some("key".to_string()),
            api_base_url: None,
            system_prompt: None,
        };
        let client_gemini = NLQClient::new(&config_gemini).unwrap();
        assert_eq!(
            client_gemini.api_base_url,
            "https://generativelanguage.googleapis.com/v1beta"
        );

        // ClaudeCode default (empty)
        let config_cc = NLQConfig {
            enabled: true,
            provider: LLMProvider::ClaudeCode,
            model: "claude".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        };
        let client_cc = NLQClient::new(&config_cc).unwrap();
        assert_eq!(client_cc.api_base_url, "");

        // Mock default (empty)
        let client_mock = NLQClient::new(&mock_config()).unwrap();
        assert_eq!(client_mock.api_base_url, "");
    }

    #[test]
    fn test_nlq_client_custom_base_url_overrides_default() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::OpenAI,
            model: "gpt-4".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: Some("https://custom.openai.proxy.com/v1".to_string()),
            system_prompt: None,
        };
        let client = NLQClient::new(&config).unwrap();
        assert_eq!(client.api_base_url, "https://custom.openai.proxy.com/v1");
    }

    #[tokio::test]
    async fn test_generate_cypher_mock_with_various_prompts() {
        let config = mock_config();
        let client = NLQClient::new(&config).unwrap();

        // Mock always returns the same regardless of prompt
        let r1 = client.generate_cypher("Find Alice").await.unwrap();
        let r2 = client.generate_cypher("Count all nodes").await.unwrap();
        assert_eq!(r1, r2);
        assert_eq!(r1, "MATCH (n) RETURN n LIMIT 10");
    }

    #[test]
    fn test_nlq_client_with_system_prompt() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: Some(
                "You are a graph database expert specialized in medical data.".to_string(),
            ),
        };
        let client = NLQClient::new(&config);
        assert!(client.is_ok());
    }

    #[test]
    fn test_nlq_error_display() {
        let e1 = NLQError::ApiError("test api error".to_string());
        assert!(format!("{}", e1).contains("LLM API error"));

        let e2 = NLQError::ConfigError("test config error".to_string());
        assert!(format!("{}", e2).contains("Configuration error"));

        let e3 = NLQError::NetworkError("test network error".to_string());
        assert!(format!("{}", e3).contains("Network error"));

        let e4 = NLQError::SerializationError("test serialization error".to_string());
        assert!(format!("{}", e4).contains("Serialization error"));

        let e5 = NLQError::ValidationError("test validation error".to_string());
        assert!(format!("{}", e5).contains("Validation error"));
    }
}
