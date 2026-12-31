//! Natural Language Querying (NLQ)
//!
//! Implements Text-to-Cypher translation using LLMs.

pub mod constraints;
pub mod cache;
pub mod client;
pub mod ir;
pub mod pricing;
pub mod metrics;
pub mod repair;
#[cfg(test)]
#[path = "test_http_cov.rs"]
pub(crate) mod test_http;

use crate::persistence::tenant::{LLMProvider, NLQConfig};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum NLQError {
    #[error("LLM API error: {0}")]
    ApiError(String),
    #[error("Configuration error: {0}")]
    ConfigError(String),
    #[error("Network error: {0}")]
    NetworkError(String),
    #[error("Serialization error: {0}")]
    SerializationError(String),
    #[error("Validation error: {0}")]
    ValidationError(String),
}

pub type NLQResult<T> = Result<T, NLQError>;

impl NLQError {
    /// Stable machine-readable error kind for HTTP and SDK clients (#2692).
    pub fn error_kind(&self) -> &'static str {
        match self {
            NLQError::ApiError(_) => "api_error",
            NLQError::ConfigError(_) => "config_error",
            NLQError::NetworkError(_) => "network_error",
            NLQError::SerializationError(_) => "serialization_error",
            NLQError::ValidationError(_) => "validation_error",
        }
    }
}

/// An NLQ translation failure together with the rejected generated Cypher text,
/// when the model produced a candidate query that failed parsing or the
/// read-only safety check (#2362).
#[derive(Debug)]
pub struct TranslationError {
    pub error: NLQError,
    pub cypher: Option<String>,
}

impl From<NLQError> for TranslationError {
    fn from(error: NLQError) -> Self {
        let cypher = match &error {
            NLQError::ValidationError(msg) => extract_tagged_cypher(msg),
            _ => None,
        };
        let error = match (error, &cypher) {
            (NLQError::ValidationError(msg), Some(_)) => {
                NLQError::ValidationError(strip_tagged_cypher(&msg))
            }
            (other, _) => other,
        };
        Self { error, cypher }
    }
}

fn extract_tagged_cypher(msg: &str) -> Option<String> {
    let start = msg.find(" [cypher: ")?;
    let rest = &msg[start + " [cypher: ".len()..];
    let inner = rest.strip_suffix(']')?;
    let trimmed = inner.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn strip_tagged_cypher(msg: &str) -> String {
    match msg.find(" [cypher: ") {
        Some(idx) if msg.ends_with(']') => msg[..idx].to_string(),
        _ => msg.to_string(),
    }
}

fn signature_error_to_nlq(error: crate::agent::AgentError) -> NLQError {
    match error {
        crate::agent::AgentError::ConfigError(message) => NLQError::ConfigError(message),
        crate::agent::AgentError::LLMError(message) => {
            for (prefix, map) in [
                (
                    "Network error: ",
                    NLQError::NetworkError as fn(String) -> NLQError,
                ),
                (
                    "Serialization error: ",
                    NLQError::SerializationError as fn(String) -> NLQError,
                ),
                (
                    "Configuration error: ",
                    NLQError::ConfigError as fn(String) -> NLQError,
                ),
                (
                    "Validation error: ",
                    NLQError::ValidationError as fn(String) -> NLQError,
                ),
                (
                    "LLM API error: ",
                    NLQError::ApiError as fn(String) -> NLQError,
                ),
            ] {
                if let Some(detail) = message.strip_prefix(prefix) {
                    return map(detail.to_string());
                }
            }
            NLQError::ApiError(message)
        }
        crate::agent::AgentError::ExecutionError(message) => NLQError::ValidationError(message),
        crate::agent::AgentError::ToolError(message) => NLQError::ValidationError(message),
    }
}

/// A question translated to Cypher, with what the model call cost.
#[derive(Clone, Debug)]
pub struct Translation {
    pub cypher: String,
    /// Tokens the provider reported; see [`client::TokenUsage`].
    pub usage: client::TokenUsage,
    /// How long the model call took. The schema summary and the safety check
    /// around it are not included. Zero when `cached`.
    pub llm_latency: std::time::Duration,
    /// Answered from the translation cache (AI-13): no model was called, so
    /// `usage` reports no tokens.
    pub cached: bool,
    /// How the model was held to its answer (EVAL-09, #1743).
    pub decoding: Decoding,
}

/// How a translation's Cypher was produced, so a caller can tell a
/// constrained answer from a free one (EVAL-09, #1743).
///
/// Whatever the value, the Cypher has been through the engine's own parser
/// and was refused if it did not parse or would write: a translation that
/// reaches the caller is always one read-only statement. What differs is
/// *where* the shape was enforced -- by the provider while the model was
/// writing, or only by the engine afterwards.
///
/// | value | the model was | then |
/// |---|---|---|
/// | `json_schema` | sent a JSON Schema and answered in it | the `cypher` field was parsed |
/// | `schema_ignored` | sent a JSON Schema and answered with text anyway | the text was read as Cypher and parsed |
/// | `unconstrained` | given no schema: the provider takes none | the text was read as Cypher and parsed |
/// | `cached` | not called: the answer came from the translation cache | it had been parsed when first made |
///
/// The schema constrains the answer's *envelope* -- one object with a
/// `cypher` string -- not the Cypher grammar itself. None of the providers
/// the engine speaks to (OpenAI, Ollama, Gemini) takes a grammar for the text
/// inside a field, so the grammar is enforced by the parser after decoding,
/// with up to two repair attempts in which the model is told what failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Decoding {
    JsonSchema,
    SchemaIgnored,
    Unconstrained,
    Cached,
}

impl Decoding {
    /// The name the HTTP response carries.
    pub fn as_str(self) -> &'static str {
        match self {
            Decoding::JsonSchema => "json_schema",
            Decoding::SchemaIgnored => "schema_ignored",
            Decoding::Unconstrained => "unconstrained",
            Decoding::Cached => "cached",
        }
    }

    /// Whether the provider held the model to a schema while it wrote.
    pub fn constrained_at_decode(self) -> bool {
        matches!(self, Decoding::JsonSchema)
    }
}

/// One model answer on its way to becoming a [`Translation`].
struct Decoded {
    cypher: String,
    usage: client::TokenUsage,
    latency: std::time::Duration,
    decoding: Decoding,
}

#[derive(Deserialize)]
struct StructuredCypherOutput {
    cypher: String,
}

pub struct NLQPipeline {
    client: client::NLQClient,
    model: cache::ModelKey,
    cache: &'static cache::TranslationCache,
}

impl NLQPipeline {
    /// A pipeline that remembers its translations in the process-wide cache
    /// ([`cache::shared`]).
    pub fn new(config: NLQConfig) -> NLQResult<Self> {
        let client = client::NLQClient::new(&config)?;
        Ok(Self {
            client,
            model: cache::ModelKey::of(&config),
            cache: cache::shared(),
        })
    }

    /// The same pipeline, remembering translations in `cache` instead.
    pub fn with_cache(mut self, cache: &'static cache::TranslationCache) -> Self {
        self.cache = cache;
        self
    }

    /// Why calls to the model are being refused without being sent, if they are.
    pub fn unavailable(&self) -> Option<crate::breaker::Unavailable> {
        self.client.unavailable()
    }

    pub async fn text_to_cypher(&self, question: &str, schema_summary: &str) -> NLQResult<String> {
        self.translate(question, schema_summary)
            .await
            .map(|t| t.cypher)
    }

    /// [`Self::text_to_cypher`], with what the model call cost (COST-07).
    ///
    /// A question already translated over the same schema by the same model is
    /// answered from the cache, without a model call (AI-13). Only a
    /// translation that passed the safety check is remembered, so a cached
    /// answer is one a fresh call would also have returned.
    pub async fn translate(&self, question: &str, schema_summary: &str) -> NLQResult<Translation> {
        self.translate_detailed(question, schema_summary)
            .await
            .map_err(|e| e.error)
    }

    /// [`Self::translate`], also preserving the rejected generated Cypher text
    /// when validation fails so `/api/nlq` can return it for auditing (#2362).
    pub async fn translate_detailed(
        &self,
        question: &str,
        schema_summary: &str,
    ) -> Result<Translation, TranslationError> {
        self.translate_observed(question, schema_summary, |_| {}).await
    }

    /// [`Self::translate_detailed`], reporting every model call as it returns:
    /// `Some(&usage)` when the provider answered, `None` when the call failed.
    /// Calls behind a translation that is then refused are reported too, which
    /// the returned error cannot say (#2689).
    pub async fn translate_observed(
        &self,
        question: &str,
        schema_summary: &str,
        mut on_call: impl FnMut(Option<&client::TokenUsage>) + Send,
    ) -> Result<Translation, TranslationError> {
        let key = cache::CacheKey::new(question, schema_summary, &self.model);
        if let Some(cypher) = self.cache.get(&key) {
            return Ok(Translation {
                cypher,
                usage: client::TokenUsage::default(),
                llm_latency: std::time::Duration::ZERO,
                cached: true,
                decoding: Decoding::Cached,
            });
        }

        let Decoded {
            cypher: cleaned_cypher,
            usage,
            latency: llm_latency,
            decoding,
        } = if self.client.supports_response_schema() {
            self.translate_structured(question, schema_summary, &mut on_call)
                .await
                .map_err(TranslationError::from)?
        } else {
            self.translate_as_text(question, schema_summary, &mut on_call)
                .await
                .map_err(TranslationError::from)?
        };

        match Self::validate_read_only_query(&cleaned_cypher) {
            Ok(()) => {
                self.cache.put(key, cleaned_cypher.clone());
                Ok(Translation {
                    cypher: cleaned_cypher,
                    usage,
                    llm_latency,
                    cached: false,
                    decoding,
                })
            }
            Err(reason) => Err(TranslationError {
                error: NLQError::ValidationError(reason),
                cypher: (!cleaned_cypher.is_empty()).then_some(cleaned_cypher),
            }),
        }
    }

    /// Translate `question` via the structured [`ir::QueryIr`] (`"smriti.nlq_ir.v1"`)
    /// and deterministic OpenCypher compiler, with controlled fallback to
    /// direct Cypher ([`Self::translate`]) when the provider does not support
    /// JSON response schemas, when the model flags `unsupported_reason`, or
    /// when IR schema validation cannot compile the query.
    pub async fn translate_via_ir(
        &self,
        question: &str,
        schema_summary: &str,
        policy: &ir::CompilePolicy,
    ) -> NLQResult<ir::IrTranslationOutcome> {
        let key = cache::CacheKey::new(question, schema_summary, &self.model);
        if let Some(cypher) = self.cache.get(&key) {
            return Ok(ir::IrTranslationOutcome {
                cypher,
                compiled: None,
                used_fallback: false,
                fallback_reason: None,
                usage: client::TokenUsage::default(),
                llm_latency: std::time::Duration::ZERO,
                cached: true,
            });
        }

        if !self.client.supports_response_schema() {
            let direct = self.translate(question, schema_summary).await?;
            return Ok(ir::IrTranslationOutcome {
                cypher: direct.cypher,
                compiled: None,
                used_fallback: true,
                fallback_reason: Some("provider_ lacks_response_schema".trim().replace(' ', "")),
                usage: direct.usage,
                llm_latency: direct.llm_latency,
                cached: direct.cached,
            });
        }

        let signature = crate::agent::signature::SignatureSpec {
            id: ir::NLQ_IR_SIGNATURE_ID,
            instruction: Self::build_ir_prompt(question, schema_summary),
            input_schema: serde_json::json!({"type": "object"}),
            output_schema: ir::QueryIr::json_schema(),
            demos: vec![],
            invariants: vec![],
        };

        let outcome = crate::agent::signature::SignatureRunner::default()
            .invoke_without_store::<_, ir::QueryIr>(
                &self.client,
                &signature,
                &serde_json::json!({"question": question, "schema_summary": schema_summary}),
            )
            .await;

        let ir_schema = ir::IrSchema::from_summary(schema_summary);
        match outcome {
            Ok(ir_out) => match ir::compile_inline(&ir_out.output, Some(&ir_schema), policy) {
                Ok(compiled) if self.is_safe_query(&compiled.cypher) => {
                    self.cache.put(key, compiled.cypher.clone());
                    Ok(ir::IrTranslationOutcome {
                        cypher: compiled.cypher.clone(),
                        compiled: Some(compiled),
                        used_fallback: false,
                        fallback_reason: None,
                        usage: ir_out.usage,
                        llm_latency: ir_out.latency,
                        cached: false,
                    })
                }
                Ok(_) => Err(NLQError::ValidationError(
                    "Compiled IR failed read-only safety check".to_string(),
                )),
                Err(ir_err) => {
                    let reason = ir_err.to_string();
                    let direct = self.translate(question, schema_summary).await?;
                    Ok(ir::IrTranslationOutcome {
                        cypher: direct.cypher,
                        compiled: None,
                        used_fallback: true,
                        fallback_reason: Some(reason),
                        usage: client::TokenUsage {
                            prompt_tokens: match (
                                ir_out.usage.prompt_tokens,
                                direct.usage.prompt_tokens,
                            ) {
                                (Some(a), Some(b)) => Some(a + b),
                                (a, b) => a.or(b),
                            },
                            completion_tokens: match (
                                ir_out.usage.completion_tokens,
                                direct.usage.completion_tokens,
                            ) {
                                (Some(a), Some(b)) => Some(a + b),
                                (a, b) => a.or(b),
                            },
                            total_tokens: match (
                                ir_out.usage.total_tokens,
                                direct.usage.total_tokens,
                            ) {
                                (Some(a), Some(b)) => Some(a + b),
                                (a, b) => a.or(b),
                            },
                        },
                        llm_latency: ir_out.latency + direct.llm_latency,
                        cached: false,
                    })
                }
            },
            Err(crate::agent::AgentError::ExecutionError(msg)) => {
                let direct = self.translate(question, schema_summary).await?;
                Ok(ir::IrTranslationOutcome {
                    cypher: direct.cypher,
                    compiled: None,
                    used_fallback: true,
                    fallback_reason: Some(msg),
                    usage: direct.usage,
                    llm_latency: direct.llm_latency,
                    cached: direct.cached,
                })
            }
            Err(other) => Err(signature_error_to_nlq(other)),
        }
    }

    /// Build the structured `QueryIr` prompt for `"smriti.nlq_ir.v1"`.
    pub fn build_ir_prompt(question: &str, schema_summary: &str) -> String {
        format!(
            "You translate natural-language graph questions into a structured QueryIr v0 JSON object.\n\n\
            Graph Schema:\n{schema_summary}\n\n\
            Rules:\n\
            - Declare every node variable in `nodes` using labels from Node Labels.\n\
            - Connect variables in `edges` using exact Relationship Patterns (`direction`: `out`, `in`, or `undirected`).\n\
            - Place pre-aggregation property filters in `filter` and post-aggregation filters over aggregate aliases in `having`.\n\
            - If the question requires `CALL algo.*`, subqueries, or path `reduce(...)` outside IR v0, set `unsupported_reason`.\n\n\
            Question: \"{question}\""
        )
    }

    /// Ask a provider that can be held to a schema for the structured answer,
    /// and read its text as Cypher if it answers with something else anyway.
    ///
    /// The salvage is not belt-and-braces. `Completion::schema_enforced` is
    /// `sent.is_some()`, so an OpenAI-compatible endpoint that *accepts*
    /// `response_format` and does not honour it -- LocalAI, llama.cpp, a
    /// gateway that strips the field -- reports the schema as enforced and
    /// returns bare Cypher. The runner only knows how to `serde_json::from_str`
    /// that, so it spent its whole repair budget and then refused the
    /// question. Reading the text is what the pipeline did before the
    /// signature runner was wired in, and it is still the right answer for a
    /// provider that gave us text.
    ///
    /// The original error is kept for the case where the fallback cannot help,
    /// because "failed after 3 attempt(s)" names the real problem and a second
    /// empty answer does not.
    async fn translate_structured(
        &self,
        question: &str,
        schema_summary: &str,
        on_call: &mut (impl FnMut(Option<&client::TokenUsage>) + Send),
    ) -> NLQResult<Decoded> {
        let signature = crate::agent::signature::SignatureSpec {
            id: "smriti.nlq_cypher.v1",
            instruction: Self::build_prompt(question, schema_summary, true),
            input_schema: serde_json::json!({"type":"object"}),
            output_schema: serde_json::json!({
                "type":"object",
                "properties":{"cypher":{"type":"string"}},
                "required":["cypher"]
            }),
            demos: vec![],
            invariants: vec![
                crate::agent::signature::OutputInvariant::ValidCypherReadOnly {
                    field: "cypher".into(),
                },
            ],
        };
        let outcome = crate::agent::signature::SignatureRunner::default()
            .invoke_without_store_observed::<_, StructuredCypherOutput, _>(
                &self.client,
                &signature,
                &serde_json::json!({"question":question, "schema_summary":schema_summary}),
                |usage, _| on_call(usage),
            )
            .await;

        match outcome {
            Ok(outcome) => Ok(Decoded {
                cypher: outcome.output.cypher.trim().to_string(),
                usage: outcome.usage,
                latency: outcome.latency,
                decoding: Decoding::JsonSchema,
            }),
            // Only the runner giving up on the *shape* of the answer is worth
            // a text call. `LLMError` is the provider call itself failing --
            // a 503, a refused connection, a bad key -- and asking the same
            // endpoint the same question in a different format will fail the
            // same way, so it is reported rather than retried.
            //
            // An invariant violation arrives as `ExecutionError` too, so a
            // model that keeps returning a write in well-formed JSON also
            // reaches the text call. That costs one request on a translation
            // that has already failed, and cannot pass anything unsafe: the
            // salvaged text goes through `is_safe_query` like any other.
            Err(crate::agent::AgentError::ExecutionError(message)) => {
                match self.translate_as_text(question, schema_summary, on_call).await {
                    Ok(text) if !text.cypher.is_empty() => Ok(Decoded {
                        decoding: Decoding::SchemaIgnored,
                        ..text
                    }),
                    _ => Err(signature_error_to_nlq(
                        crate::agent::AgentError::ExecutionError(message),
                    )),
                }
            }
            Err(other) => Err(signature_error_to_nlq(other)),
        }
    }

    /// Ask for the Cypher as text and read it out of the answer.
    ///
    /// Reached two ways: as the only path for a provider
    /// [`client::supports_response_schema`] refuses -- the Claude Code CLI
    /// takes a prompt and returns text with no request body to carry a
    /// schema, and the mock calls no model, so asking either for JSON cannot
    /// be enforced -- and as [`Self::translate_structured`]'s salvage when a
    /// provider that accepted a schema answers with text anyway.
    async fn translate_as_text(
        &self,
        question: &str,
        schema_summary: &str,
        on_call: &mut (impl FnMut(Option<&client::TokenUsage>) + Send),
    ) -> NLQResult<Decoded> {
        let prompt = Self::build_prompt(question, schema_summary, false);
        let completion = self.client.complete(&prompt).await;
        on_call(completion.as_ref().ok().map(|c| &c.usage));
        let completion = completion?;
        Ok(Decoded {
            cypher: Self::extract_cypher(&completion.text),
            usage: completion.usage,
            latency: completion.latency,
            decoding: Decoding::Unconstrained,
        })
    }

    /// The prompt sent to the model for `question` over `schema_summary`.
    ///
    /// There used to be a rule here telling the model that `count(DISTINCT x)`
    /// is not supported and to write `count(x)` instead. It is supported, so
    /// the rule turned every "how many different ..." question into a count of
    /// rows with duplicates (#438).
    ///
    /// `want_json` asks for the `{"cypher": "..."}` object the signature
    /// runner parses. It is `false` for a provider that cannot be held to a
    /// schema, which is asked for the query itself instead: telling a model
    /// to answer in JSON and then reading its answer as Cypher would leave a
    /// `{"cypher":` prefix in the query.
    fn build_prompt(question: &str, schema_summary: &str, want_json: bool) -> String {
        let output_rule = if want_json {
            "- Return a JSON object with the Cypher query in its `cypher` string field"
        } else {
            "- Return ONLY the Cypher query, no markdown, no explanations"
        };
        format!(
            "You are a Cypher query expert for a graph database. Given this schema:\n\n{}\n\n\
            Rules:\n\
            - Follow the Relationship Patterns EXACTLY — do not invent edges between labels that aren't listed\n\
            - When a question involves two unrelated labels (e.g. Country + DiseaseCategory), join them through a shared node (e.g. Trial)\n\
            - Use property names from the Key Properties section\n\
            - To filter on aggregated values, use WITH to compute the aggregation first, then WHERE, then RETURN — never place WHERE after RETURN\n\
            {}\n\n\
            Question: \"{}\"",
            schema_summary,
            output_rule,
            question
        )
    }

    /// Extract a Cypher query from an LLM response that may contain markdown
    /// fences, explanations, or multiple code blocks.
    ///
    /// This was `#[cfg(test)]` from the commit that wired the signature runner
    /// into this pipeline: the production path went through the runner, so the
    /// ~20 tests below went on passing over code nothing called any more, and
    /// the loss of the text path was invisible. It is reached again by
    /// [`Self::translate_as_text`].
    fn extract_cypher(response: &str) -> String {
        let trimmed = response.trim();
        if trimmed.starts_with('{') {
            if let Ok(parsed) = serde_json::from_str::<StructuredCypherOutput>(trimmed) {
                return parsed.cypher.trim().to_string();
            }
        }

        // If response contains a fenced code block, extract the first one
        if let Some(start) = trimmed.find("```") {
            let after_fence = &trimmed[start + 3..];
            // Skip language tag (e.g. "cypher\n")
            let code_start = after_fence.find('\n').map(|i| i + 1).unwrap_or(0);
            if let Some(end) = after_fence[code_start..].find("```") {
                return after_fence[code_start..code_start + end].trim().to_string();
            }
        }

        // No fences — take lines that look like Cypher (start with MATCH/RETURN/WITH/etc.)
        let cypher_keywords = ["MATCH", "RETURN", "WITH", "UNWIND", "CALL", "OPTIONAL"];
        let lines: Vec<&str> = trimmed
            .lines()
            .filter(|line| {
                let upper = line.trim().to_uppercase();
                cypher_keywords.iter().any(|kw| upper.starts_with(kw))
                    || upper.starts_with("WHERE")
                    || upper.starts_with("ORDER")
                    || upper.starts_with("LIMIT")
            })
            .collect();

        if !lines.is_empty() {
            return lines.join(" ");
        }

        // Fallback: strip outer fences and return as-is
        trimmed
            .trim_start_matches("```cypher")
            .trim_start_matches("```")
            .trim_end_matches("```")
            .trim()
            .to_string()
    }

    /// Whether a model-generated statement may be executed (AI-12).
    ///
    /// This used to be a prefix check on the uppercased text: a statement was
    /// safe if it began with MATCH, RETURN, UNWIND, CALL or WITH. Almost every
    /// destructive Cypher statement begins with MATCH, so
    /// `MATCH (n) DETACH DELETE n` passed, as did `MATCH (n) SET ...`,
    /// `MATCH ... MERGE ...` and `MATCH (n) REMOVE ...`. The tests did not
    /// catch it because every negative case *started* with a write keyword --
    /// they tested the check as written rather than the property it claims
    /// (#1156).
    ///
    /// The engine already had the right answer. `Query::is_write()` reads the
    /// parsed clause list, so it sees a write wherever it appears.
    ///
    /// Fails closed: a statement that does not parse is not safe. The old check
    /// would accept unparseable text beginning with MATCH, leaving the parser
    /// to reject it later -- which is a different component deciding a security
    /// question by accident.
    pub fn is_safe_query(&self, query: &str) -> bool {
        Self::validate_read_only_query(query).is_ok()
    }

    /// Validate that a generated Cypher statement parses and is strictly
    /// read-only, distinguishing parse errors from write operations and naming
    /// the offending write clause (#2362).
    pub fn validate_read_only_query(query: &str) -> Result<(), String> {
        let parsed = crate::query::parse_query(query)
            .map_err(|e| format!("Generated query does not parse: {e}"))?;
        if parsed.is_write() {
            let clause = parsed.first_write_operation().unwrap_or("WRITE");
            return Err(format!(
                "Generated query contains write operations ({clause})"
            ));
        }
        Ok(())
    }
}

/// The environment variable a provider's API key is read from, or `None` for
/// a provider that takes no key.
///
/// Every NLQ path used to read `OPENAI_API_KEY` whatever the provider, so a
/// Gemini deployment had to put its Google key in a variable named for
/// OpenAI -- and an operator who set both sent the OpenAI key to Google (#438).
pub fn api_key_var(provider: &LLMProvider) -> Option<&'static str> {
    match provider {
        LLMProvider::OpenAI => Some("OPENAI_API_KEY"),
        LLMProvider::Gemini => Some("GEMINI_API_KEY"),
        LLMProvider::Anthropic => Some("ANTHROPIC_API_KEY"),
        LLMProvider::AzureOpenAI => Some("AZURE_OPENAI_API_KEY"),
        LLMProvider::Ollama | LLMProvider::ClaudeCode | LLMProvider::Mock => None,
    }
}

/// The NLQ configuration the process environment describes: `NLQ_PROVIDER`
/// (no default), `NLQ_MODEL` (default `gpt-4o`, or `claude-opus-5-6` for Anthropic), the provider's own key
/// variable (see [`api_key_var`]) and optional `NLQ_API_BASE_URL`.
///
/// One reader for `POST /api/nlq`, `GRAPH.NLQ` and the enrichment worker, so
/// the three cannot disagree about which variable holds what.
pub fn config_from_env() -> Result<NLQConfig, String> {
    config_from(|var| std::env::var(var).ok())
}

/// As [`config_from_env`], reading variables through `get`.
///
/// Refuses a provider that is accepted by name but not implemented, and a
/// provider that needs a key when its variable is unset, naming the variable:
/// both used to surface only at the first request, as a generic error from
/// deep inside the client.
pub fn config_from(get: impl Fn(&str) -> Option<String>) -> Result<NLQConfig, String> {
    let provider = LLMProvider::parse(&get("NLQ_PROVIDER").unwrap_or_default())?;
    client::check_implemented(&provider).map_err(|e| e.to_string())?;
    let api_key = match api_key_var(&provider) {
        None => None,
        Some(var) => match get(var).filter(|k| !k.trim().is_empty()) {
            Some(key) => Some(key),
            None => {
                return Err(format!(
                    "NLQ_PROVIDER is {provider:?}, which needs an API key in {var}, and {var} is \
                     not set. Each provider reads its own variable; OPENAI_API_KEY is only \
                     read for OpenAI."
                ))
            }
        },
    };
    // A default must be a model the provider serves.
    let default_model = match provider {
        LLMProvider::Anthropic => "claude-opus-5-6",
        _ => "gpt-4o",
    };
    Ok(NLQConfig {
        enabled: true,
        provider,
        model: get("NLQ_MODEL").unwrap_or_else(|| default_model.to_string()),
        api_key,
        api_base_url: get("NLQ_API_BASE_URL"),
        system_prompt: None,
    })
}

/// The NLQ configuration for `graph`: the tenant's own saved [`NLQConfig`] when
/// it has one, the process environment otherwise.
///
/// A tenant's config was write-only until #438 — `update_nlq_config` stored it
/// and `PATCH /api/tenants/:id` round-tripped it, but every request built its
/// config from the environment, so setting a tenant's provider changed nothing.
/// Both `POST /api/nlq` and `GRAPH.NLQ` now read it through here.
pub fn config_for_tenant(
    tenants: &crate::persistence::tenant::TenantManager,
    graph: &str,
) -> Result<NLQConfig, String> {
    let saved = tenants.get_tenant(graph).ok().and_then(|t| t.nlq_config);
    config_for(saved, |var| std::env::var(var).ok())
}

/// As [`config_for_tenant`], with the tenant's saved config and the variable
/// reader passed in so tests do not touch the process environment.
///
/// Three cases, and the middle one is a deliberate refusal rather than a
/// fallback: a tenant whose NLQ is switched off must not be served from the
/// environment, or disabling it for one tenant would silently do nothing.
///
///   * no saved config  -> the environment, exactly as before
///   * `enabled: false` -> refused, naming the tenant setting
///   * `enabled: true`  -> the saved config, with the API key still read from
///     the environment unless the tenant carries one
///
/// The key is resolved the same way `config_from` resolves it, and for the same
/// reason it is preferred from the environment: a key written into the tenant
/// registry is a key that `GET /api/tenants` can hand back.
pub fn config_for(
    saved: Option<NLQConfig>,
    get: impl Fn(&str) -> Option<String>,
) -> Result<NLQConfig, String> {
    let Some(mut saved) = saved else {
        return config_from(get);
    };
    if !saved.enabled {
        return Err(concat!(
            "NLQ is disabled for this graph (its tenant has `nlq_config.enabled: false`). ",
            "Enable it with PATCH /api/tenants/:id, or remove the tenant's nlq_config to ",
            "fall back to the NLQ_* environment variables.",
        )
        .to_string());
    }
    client::check_implemented(&saved.provider).map_err(|e| e.to_string())?;
    saved.api_key = match api_key_var(&saved.provider) {
        None => None,
        Some(var) => {
            let from_tenant = saved.api_key.take().filter(|k| !k.trim().is_empty());
            let from_env = get(var).filter(|k| !k.trim().is_empty());
            match from_tenant.or(from_env) {
                Some(key) => Some(key),
                None => {
                    return Err(format!(
                        "This graph's tenant asks for {:?}, which needs an API key. \
                         The tenant carries none, and {var} is not set.",
                        saved.provider
                    ))
                }
            }
        }
    };
    Ok(saved)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::tenant::{LLMProvider, NLQConfig};

    fn make_pipeline() -> NLQPipeline {
        NLQPipeline::new(NLQConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        })
        .unwrap()
    }

    // --- config_for: the tenant's saved NLQConfig, else the environment (#438) ---
    //
    // The bug these cover: `update_nlq_config` persisted a tenant's provider and
    // every request path then built its config from the environment, so the saved
    // one was write-only. A test that only checked the setter round-trips through
    // storage passed throughout.

    fn saved(provider: LLMProvider, api_key: Option<&str>) -> NLQConfig {
        NLQConfig {
            enabled: true,
            provider,
            model: "tenant-model".to_string(),
            api_key: api_key.map(str::to_string),
            api_base_url: Some("https://tenant.example".to_string()),
            system_prompt: Some("tenant prompt".to_string()),
        }
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn config_for_without_a_saved_config_reads_the_environment() {
        let got = config_for(None, |v| match v {
            "NLQ_PROVIDER" => Some("ollama".to_string()),
            "NLQ_MODEL" => Some("llama3".to_string()),
            _ => None,
        })
        .expect("ollama needs no key");
        assert_eq!(got.provider, LLMProvider::Ollama);
        assert_eq!(got.model, "llama3");
    }

    #[test]
    fn config_for_prefers_the_tenants_saved_config_over_the_environment() {
        // The environment names a different provider and model. If the saved
        // config were ignored -- the #438 defect -- these would come back as
        // ollama/llama3.
        let got = config_for(Some(saved(LLMProvider::Mock, None)), |v| match v {
            "NLQ_PROVIDER" => Some("ollama".to_string()),
            "NLQ_MODEL" => Some("llama3".to_string()),
            _ => None,
        })
        .expect("mock needs no key");
        assert_eq!(got.provider, LLMProvider::Mock);
        assert_eq!(got.model, "tenant-model");
        assert_eq!(got.api_base_url.as_deref(), Some("https://tenant.example"));
        assert_eq!(got.system_prompt.as_deref(), Some("tenant prompt"));
    }

    #[test]
    fn config_for_refuses_a_tenant_whose_nlq_is_disabled() {
        // Not a fallback: if a disabled tenant were served from the environment,
        // turning NLQ off for one tenant would silently do nothing.
        let mut off = saved(LLMProvider::Mock, None);
        off.enabled = false;
        let err = config_for(Some(off), |v| match v {
            "NLQ_PROVIDER" => Some("ollama".to_string()),
            _ => None,
        })
        .expect_err("a disabled tenant must be refused, not served from the environment");
        assert!(
            err.contains("disabled") && err.contains("nlq_config.enabled"),
            "the error should name the setting that turned it off, got: {err}"
        );
    }

    #[test]
    fn config_for_takes_the_api_key_from_the_environment_when_the_tenant_carries_none() {
        // Deliberate: a key written into the tenant registry is a key that
        // `GET /api/tenants` can hand back.
        let got = config_for(Some(saved(LLMProvider::OpenAI, None)), |v| match v {
            "OPENAI_API_KEY" => Some("sk-from-env".to_string()),
            _ => None,
        })
        .expect("the key is in the environment");
        assert_eq!(got.api_key.as_deref(), Some("sk-from-env"));
        assert_eq!(got.provider, LLMProvider::OpenAI);
    }

    #[test]
    fn config_for_prefers_a_key_the_tenant_carries() {
        let got = config_for(
            Some(saved(LLMProvider::OpenAI, Some("sk-from-tenant"))),
            |v| match v {
                "OPENAI_API_KEY" => Some("sk-from-env".to_string()),
                _ => None,
            },
        )
        .expect("the tenant carries a key");
        assert_eq!(got.api_key.as_deref(), Some("sk-from-tenant"));
    }

    #[test]
    fn config_for_ignores_a_blank_key_and_falls_back_to_the_environment() {
        let got = config_for(Some(saved(LLMProvider::OpenAI, Some("   "))), |v| match v {
            "OPENAI_API_KEY" => Some("sk-from-env".to_string()),
            _ => None,
        })
        .expect("a blank tenant key is not a key");
        assert_eq!(got.api_key.as_deref(), Some("sk-from-env"));
    }

    #[test]
    fn config_for_names_the_missing_variable_when_no_key_is_available() {
        let err = config_for(Some(saved(LLMProvider::OpenAI, None)), no_env)
            .expect_err("openai needs a key");
        assert!(
            err.contains("OPENAI_API_KEY"),
            "the error should name the variable to set, got: {err}"
        );
    }

    #[test]
    fn config_for_refuses_a_saved_provider_that_is_not_implemented() {
        // A tenant row can hold AzureOpenAI -- the enum has it -- and the request
        // path must refuse it rather than build a client for it, whereas Anthropic
        // is now implemented (#2693).
        let err = config_for(Some(saved(LLMProvider::AzureOpenAI, Some("k"))), no_env)
            .expect_err("azure is not implemented");
        assert!(err.contains("not implemented"), "unexpected error: {err}");
        let ok = config_for(Some(saved(LLMProvider::Anthropic, Some("k"))), no_env)
            .expect("anthropic is implemented");
        assert_eq!(ok.provider, LLMProvider::Anthropic);
    }

    #[test]
    fn config_for_does_not_need_a_key_for_a_keyless_provider() {
        let got = config_for(Some(saved(LLMProvider::Ollama, None)), no_env)
            .expect("ollama reads no key variable");
        assert!(got.api_key.is_none());
    }

    // --- is_safe_query tests (via pipeline) ---

    #[test]
    fn test_safe_read_queries() {
        let pipeline = make_pipeline();
        assert!(pipeline.is_safe_query("MATCH (n:Person) RETURN n.name"));
        assert!(pipeline.is_safe_query("MATCH (a)-[:KNOWS]->(b) RETURN a, b"));
        assert!(pipeline.is_safe_query("MATCH (n) WHERE n.age > 30 RETURN count(n)"));
        assert!(pipeline.is_safe_query("RETURN 1"));
        assert!(pipeline.is_safe_query("UNWIND [1,2,3] AS x RETURN x"));
        assert!(pipeline.is_safe_query("WITH 1 AS x RETURN x"));
        assert!(pipeline.is_safe_query("CALL db.labels()"));
        // Regression: property value containing write keyword must be safe
        assert!(pipeline.is_safe_query("MATCH (n:Person) WHERE n.name = 'SET' RETURN n"));
        assert!(pipeline.is_safe_query("MATCH (n) WHERE n.status = 'CREATED' RETURN n"));
        assert!(pipeline.is_safe_query("match (n) return n")); // lowercase
    }

    #[test]
    fn test_unsafe_write_queries() {
        let pipeline = make_pipeline();
        assert!(!pipeline.is_safe_query("CREATE (n:Person {name: 'Alice'})"));
        assert!(!pipeline.is_safe_query("DELETE n"));
        assert!(!pipeline.is_safe_query("SET n.name = 'Bob'"));
        assert!(!pipeline.is_safe_query("MERGE (n:Person {name: 'Alice'})"));
        assert!(!pipeline.is_safe_query("DROP INDEX my_index"));
        assert!(!pipeline.is_safe_query("REMOVE n.age"));
    }

    /// The gap the old prefix check left wide open (#1156).
    ///
    /// Every case here begins with MATCH, so the previous implementation --
    /// "safe if it starts with MATCH" -- returned true for all of them. These
    /// are not exotic: they are the ordinary way to write a destructive
    /// statement in Cypher, and the NLQ pipeline runs whatever the model
    /// returns once this says yes.
    #[test]
    fn a_write_that_begins_with_match_is_not_safe() {
        let pipeline = make_pipeline();
        for q in [
            "MATCH (n) DETACH DELETE n",
            "MATCH (n) DELETE n",
            "MATCH (n:Person) SET n.pwned = 1 RETURN n",
            "MATCH (a:Person) MERGE (b:Backdoor {x: 1}) RETURN a",
            "MATCH (n) REMOVE n.age RETURN n",
        ] {
            assert!(
                !pipeline.is_safe_query(q),
                "accepted a destructive statement because it begins with MATCH: {q}"
            );
        }
    }

    /// Every write form the parser classifies, asserted through the gate rather
    /// than through `is_write` directly — #438 asks for a negative test per write
    /// keyword, and `test_unsafe_write_queries` covers six of them.
    ///
    /// The ones here are the forms a keyword blacklist would miss: a write buried
    /// in a FOREACH, the CREATE-side DDL (only DROP INDEX was covered), and a
    /// CALL to a procedure that writes a property.
    ///
    /// A write in a UNION branch is deliberately absent: the grammar refuses
    /// every spelling of it (`... UNION MATCH (m) SET m.v = 1 RETURN m` does not
    /// parse), so `is_write`'s `union_queries` arm is unreachable through
    /// `parse_query` and such text fails the gate as unparseable instead --
    /// which `text_that_does_not_parse_is_not_safe` already covers.
    #[test]
    fn the_gate_refuses_every_write_form_the_parser_knows() {
        let pipeline = make_pipeline();
        for q in [
            // FOREACH -- the write is inside the loop body, not the outer clause.
            "MATCH (n) FOREACH (x IN [1,2] | SET n.v = x)",
            "MATCH (n) FOREACH (x IN [1] | CREATE (:Tag {v: x}))",
            // DETACH DELETE, which the covered DELETE case does not spell.
            "MATCH (n) DETACH DELETE n",
            // Schema changes mutate the store. Only DROP INDEX was asserted.
            "CREATE INDEX ON :Person(name)",
            "CREATE CONSTRAINT ON (p:Person) ASSERT p.email IS UNIQUE",
            // A procedure that writes an embedding as a node property (#1468).
            "CALL algo.fastRP({embeddingDimension: 4})",
            "CALL algo.node2vec({embeddingDimension: 4})",
        ] {
            // A parse failure also fails the gate, which would make this test
            // pass for the wrong reason -- so require that the engine parses it.
            assert!(
                crate::query::parse_query(q).is_ok(),
                "this test proves nothing if the query does not parse: {q:?}"
            );
            assert!(
                !pipeline.is_safe_query(q),
                "the read-only gate accepted a write: {q:?}"
            );
        }
    }

    /// Fail closed. The old check accepted unparseable text that began with a
    /// permitted keyword and left the parser to refuse it later, which makes a
    /// security decision a side effect of parsing.
    #[test]
    fn text_that_does_not_parse_is_not_safe() {
        let pipeline = make_pipeline();
        for q in ["MATCH (((", "MATCH n RETURN", "WITH", ""] {
            assert!(
                !pipeline.is_safe_query(q),
                "accepted unparseable text: {q:?}"
            );
        }
    }

    // --- extract_cypher tests ---

    #[test]
    fn test_extract_cypher_plain_query() {
        let input = "MATCH (n:Person) RETURN n.name";
        let result = NLQPipeline::extract_cypher(input);
        assert_eq!(result, "MATCH (n:Person) RETURN n.name");
    }

    #[test]
    fn test_extract_cypher_markdown_fenced() {
        let input =
            "Here is the query:\n```cypher\nMATCH (n:Person) RETURN n.name\n```\nHope this helps!";
        let result = NLQPipeline::extract_cypher(input);
        assert_eq!(result, "MATCH (n:Person) RETURN n.name");
    }

    #[test]
    fn test_extract_cypher_markdown_no_language_tag() {
        let input = "```\nMATCH (n) RETURN n\n```";
        let result = NLQPipeline::extract_cypher(input);
        assert_eq!(result, "MATCH (n) RETURN n");
    }

    #[test]
    fn test_extract_cypher_mixed_with_explanation() {
        let input = "To find all people, use this:\nMATCH (n:Person)\nWHERE n.age > 30\nRETURN n.name\nThis returns names of people over 30.";
        let result = NLQPipeline::extract_cypher(input);
        assert!(result.contains("MATCH (n:Person)"));
        assert!(result.contains("WHERE n.age > 30"));
        assert!(result.contains("RETURN n.name"));
        assert!(!result.contains("To find all people"));
    }

    #[test]
    fn test_extract_cypher_with_optional_match() {
        let input = "OPTIONAL MATCH (n:Person)-[:KNOWS]->(m)\nRETURN n, m";
        let result = NLQPipeline::extract_cypher(input);
        assert!(result.contains("OPTIONAL MATCH"));
        assert!(result.contains("RETURN"));
    }

    #[test]
    fn test_extract_cypher_with_order_and_limit() {
        let input = "MATCH (n:Person)\nRETURN n.name\nORDER BY n.name\nLIMIT 10";
        let result = NLQPipeline::extract_cypher(input);
        assert!(result.contains("MATCH"));
        assert!(result.contains("ORDER BY"));
        assert!(result.contains("LIMIT 10"));
    }

    #[test]
    fn test_extract_cypher_whitespace_trimming() {
        let input = "  \n  MATCH (n) RETURN n  \n  ";
        let result = NLQPipeline::extract_cypher(input);
        assert_eq!(result, "MATCH (n) RETURN n");
    }

    // ========== Coverage batch: additional NLQ pipeline tests ==========

    #[test]
    fn test_pipeline_creation_with_mock() {
        let pipeline = make_pipeline();
        // Just verify it was created successfully (constructor exercises NLQClient::new)
        assert!(pipeline.is_safe_query("MATCH (n) RETURN n"));
    }

    #[test]
    fn test_is_safe_query_call_prefix() {
        let pipeline = make_pipeline();
        assert!(pipeline.is_safe_query("CALL algo.pageRank({}) YIELD node"));
        assert!(pipeline.is_safe_query("CALL db.labels()"));
    }

    #[test]
    fn test_is_safe_query_with_prefix() {
        let pipeline = make_pipeline();
        assert!(pipeline.is_safe_query("WITH 1 AS x MATCH (n) RETURN n"));
    }

    #[test]
    fn test_is_safe_query_return_only() {
        let pipeline = make_pipeline();
        assert!(pipeline.is_safe_query("RETURN 42"));
        assert!(pipeline.is_safe_query("RETURN datetime()"));
    }

    #[test]
    fn test_is_safe_query_rejects_create() {
        let pipeline = make_pipeline();
        assert!(!pipeline.is_safe_query("CREATE (:Person {name: 'Eve'})"));
    }

    #[test]
    fn test_is_safe_query_rejects_drop() {
        let pipeline = make_pipeline();
        assert!(!pipeline.is_safe_query("DROP INDEX myIdx"));
    }

    #[test]
    fn test_is_safe_query_rejects_set_at_start() {
        let pipeline = make_pipeline();
        assert!(!pipeline.is_safe_query("SET n.name = 'test'"));
    }

    #[test]
    fn test_is_safe_query_rejects_remove_at_start() {
        let pipeline = make_pipeline();
        assert!(!pipeline.is_safe_query("REMOVE n.age"));
    }

    #[test]
    fn test_is_safe_query_whitespace_handling() {
        let pipeline = make_pipeline();
        assert!(pipeline.is_safe_query("  MATCH (n) RETURN n  "));
        assert!(pipeline.is_safe_query("  RETURN 1  "));
    }

    #[test]
    fn test_is_safe_query_empty_string() {
        let pipeline = make_pipeline();
        assert!(!pipeline.is_safe_query(""));
    }

    #[test]
    fn test_extract_cypher_multiple_fenced_blocks() {
        // extract_cypher should return the first fenced code block
        let input = "First block:\n```cypher\nMATCH (a) RETURN a\n```\nSecond:\n```cypher\nMATCH (b) RETURN b\n```";
        let result = NLQPipeline::extract_cypher(input);
        assert_eq!(result, "MATCH (a) RETURN a");
    }

    #[test]
    fn test_extract_cypher_fenced_without_closing() {
        // If there's no closing ```, the fallback should handle it
        let input = "Here:\n```cypher\nMATCH (n) RETURN n";
        let result = NLQPipeline::extract_cypher(input);
        // With no closing ```, fallback to line-based extraction
        assert!(result.contains("MATCH"));
        assert!(result.contains("RETURN"));
    }

    #[test]
    fn test_extract_cypher_only_non_cypher_text() {
        // No cypher keywords at line starts => fallback to trimmed input
        let input = "I think you should look at the data.";
        let result = NLQPipeline::extract_cypher(input);
        assert_eq!(result, "I think you should look at the data.");
    }

    #[test]
    fn test_extract_cypher_unwind_at_start() {
        let input = "UNWIND range(1, 10) AS i\nRETURN i";
        let result = NLQPipeline::extract_cypher(input);
        assert!(result.contains("UNWIND"));
        assert!(result.contains("RETURN"));
    }

    #[test]
    fn test_extract_cypher_call_at_start() {
        let input = "CALL db.labels()";
        let result = NLQPipeline::extract_cypher(input);
        assert!(result.contains("CALL"));
    }

    #[test]
    fn test_extract_cypher_with_clause_lines() {
        let input = "MATCH (n:Person)\nWITH n.city AS city\nRETURN city";
        let result = NLQPipeline::extract_cypher(input);
        assert!(result.contains("MATCH"));
        assert!(result.contains("WITH"));
        assert!(result.contains("RETURN"));
    }

    #[tokio::test]
    async fn test_text_to_cypher_with_mock() {
        let pipeline = make_pipeline();
        let schema = "Labels: Person, Company\nRelationships: WORKS_AT";
        let result = pipeline.text_to_cypher("Find all people", schema).await;
        // Mock returns "MATCH (n) RETURN n LIMIT 10", which starts with MATCH => safe
        assert!(result.is_ok());
        let cypher = result.unwrap();
        assert!(cypher.contains("MATCH"));
    }

    #[tokio::test]
    async fn test_text_to_cypher_validates_safety() {
        // The mock always returns "MATCH (n) RETURN n LIMIT 10" which is safe
        // We can only test that the pipeline works end-to-end with mock
        let pipeline = make_pipeline();
        let result = pipeline.text_to_cypher("test question", "schema").await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_extract_cypher_plain_fence_no_lang_tag() {
        let input = "```\nRETURN 42\n```";
        let result = NLQPipeline::extract_cypher(input);
        assert_eq!(result, "RETURN 42");
    }

    #[test]
    fn test_extract_cypher_mixed_case_keywords() {
        let input = "match (n:Person)\nwhere n.age > 30\nreturn n.name";
        let result = NLQPipeline::extract_cypher(input);
        // Keywords are checked case-insensitively (via to_uppercase)
        assert!(result.contains("match") || result.contains("MATCH"));
    }

    #[test]
    fn test_nlq_pipeline_new_with_different_providers() {
        // Test with OpenAI provider
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::OpenAI,
            model: "gpt-4".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: None,
            system_prompt: None,
        };
        let pipeline = NLQPipeline::new(config);
        assert!(pipeline.is_ok());
    }

    #[test]
    fn test_is_safe_query_unwind_prefix() {
        let pipeline = make_pipeline();
        assert!(pipeline.is_safe_query("UNWIND [1,2,3] AS x RETURN x"));
    }

    // --- prompt and environment config (#438) ---

    #[test]
    fn the_prompt_does_not_forbid_count_distinct_and_asks_for_with_before_where() {
        let prompt = NLQPipeline::build_prompt("how many cities?", "Labels: City", true);
        // count(DISTINCT x) is supported (tests/aggregate_identity_grouping.rs);
        // telling the model otherwise made it count duplicates.
        assert!(!prompt.contains("DISTINCT"), "{prompt}");
        assert!(!prompt.contains("not supported"), "{prompt}");
        assert!(
            prompt.contains("use WITH to compute the aggregation first, then WHERE, then RETURN"),
            "{prompt}"
        );
        assert!(
            prompt.contains("never place WHERE after RETURN"),
            "{prompt}"
        );
        assert!(prompt.contains("Labels: City") && prompt.contains("how many cities?"));
    }

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
    }

    #[test]
    fn each_provider_reads_its_own_key_variable() {
        let cases = [("openai", "OPENAI_API_KEY"), ("gemini", "GEMINI_API_KEY")];
        for (name, var) in cases {
            // Every key variable set, each to a different value: the one that
            // arrives in the config says which variable was read.
            let all = [
                ("NLQ_PROVIDER", name),
                ("OPENAI_API_KEY", "OPENAI_API_KEY"),
                ("GEMINI_API_KEY", "GEMINI_API_KEY"),
                ("ANTHROPIC_API_KEY", "ANTHROPIC_API_KEY"),
                ("AZURE_OPENAI_API_KEY", "AZURE_OPENAI_API_KEY"),
            ];
            let config = config_from(env(&all)).unwrap();
            assert_eq!(config.api_key.as_deref(), Some(var), "{name}");
        }
        for name in ["ollama", "claudecode", "mock"] {
            let config =
                config_from(env(&[("NLQ_PROVIDER", name), ("OPENAI_API_KEY", "sk")])).unwrap();
            assert_eq!(
                config.api_key, None,
                "{name} takes no key and must not be sent one"
            );
        }
        assert_eq!(
            api_key_var(&LLMProvider::Anthropic),
            Some("ANTHROPIC_API_KEY")
        );
        assert_eq!(
            api_key_var(&LLMProvider::AzureOpenAI),
            Some("AZURE_OPENAI_API_KEY")
        );
    }

    #[test]
    fn a_missing_key_is_refused_naming_the_variable() {
        // The Gemini case is the old defect: OPENAI_API_KEY set, and read.
        let err =
            config_from(env(&[("NLQ_PROVIDER", "gemini"), ("OPENAI_API_KEY", "sk")])).unwrap_err();
        assert!(err.contains("GEMINI_API_KEY"), "{err}");
        let err =
            config_from(env(&[("NLQ_PROVIDER", "openai"), ("OPENAI_API_KEY", " ")])).unwrap_err();
        assert!(err.contains("OPENAI_API_KEY"), "{err}");
    }

    #[test]
    fn the_rest_of_the_config_comes_from_the_environment() {
        let config = config_from(env(&[
            ("NLQ_PROVIDER", "ollama"),
            ("NLQ_MODEL", "llama3"),
            ("NLQ_API_BASE_URL", "http://127.0.0.1:1"),
        ]))
        .unwrap();
        assert_eq!(config.provider, LLMProvider::Ollama);
        assert_eq!(config.model, "llama3");
        assert_eq!(config.api_base_url.as_deref(), Some("http://127.0.0.1:1"));
        let unset = config_from(env(&[])).unwrap_err();
        assert!(unset.contains("NLQ_PROVIDER"), "{unset}");
    }

    #[test]
    fn an_unimplemented_provider_is_refused_before_its_key_is_asked_for() {
        for name in ["azure"] {
            let err = config_from(env(&[("NLQ_PROVIDER", name)])).unwrap_err();
            assert!(err.contains("not implemented"), "{name}: {err}");
            assert!(!err.contains("API_KEY"), "{name}: {err}");
        }
        // Anthropic is now implemented (#2693) and requires ANTHROPIC_API_KEY.
        let err = config_from(env(&[("NLQ_PROVIDER", "anthropic")])).unwrap_err();
        assert!(err.contains("ANTHROPIC_API_KEY"), "{err}");
        let ok = config_from(env(&[
            ("NLQ_PROVIDER", "anthropic"),
            ("ANTHROPIC_API_KEY", "test-placeholder"),
        ]))
        .expect("anthropic config resolves with ANTHROPIC_API_KEY");
        assert_eq!(ok.provider, LLMProvider::Anthropic);
    }
}

/// The two ways a provider can hand this pipeline Cypher as text rather than
/// as the JSON the signature runner asks for, and what it does about each.
///
/// Both regressed together when the runner was wired in: `translate` went
/// through it unconditionally, so a text answer spent the repair budget and
/// then raised `signature smriti.nlq_cypher.v1 failed after 3 attempt(s):
/// expected value at line 1 column 1`. No workflow ran
/// `sdk/python/tests/test_nlq_embedded.py`, so the first execution of the
/// tests that catch it was inside the v1.17.0 wheel job, after the tag -- the
/// wheels failed their test step and PyPI took the sdist alone.
#[cfg(test)]
mod text_answers_are_read_as_cypher {
    use super::*;
    use crate::nlq::test_http::MockHttp;
    use crate::persistence::tenant::{LLMProvider, NLQConfig};

    fn cfg(provider: LLMProvider, base: Option<&str>) -> NLQConfig {
        NLQConfig {
            enabled: true,
            provider,
            model: "test-model".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: base.map(str::to_string),
            system_prompt: None,
        }
    }

    fn openai_says(content: &str) -> String {
        serde_json::json!({ "choices": [ { "message": { "content": content } } ] }).to_string()
    }

    /// A provider that cannot carry a schema is asked for the query itself.
    ///
    /// `supports_response_schema` is false for the Claude Code CLI and the
    /// mock, so asking them for JSON can never be enforced. The prompt has to
    /// match what they can give, or the answer arrives with a `{"cypher":`
    /// around it and is not Cypher.
    #[test]
    fn a_provider_that_cannot_be_constrained_is_asked_for_bare_cypher() {
        let json = NLQPipeline::build_prompt("q", "Labels: City", true);
        let text = NLQPipeline::build_prompt("q", "Labels: City", false);

        assert!(json.contains("Return a JSON object"), "{json}");
        assert!(
            text.contains("Return ONLY the Cypher query"),
            "the text prompt still asks for JSON: {text}"
        );
        assert!(!text.contains("JSON"), "{text}");
        // The rules that are not about output shape are the same either way.
        for prompt in [&json, &text] {
            assert!(prompt.contains("Labels: City"), "{prompt}");
            assert!(prompt.contains("never place WHERE after RETURN"), "{prompt}");
        }
    }

    /// The mock takes no schema, so it goes through the text path end to end.
    #[tokio::test]
    async fn the_mock_translates_through_the_text_path() {
        let pipeline = NLQPipeline::new(cfg(LLMProvider::Mock, None)).unwrap();
        let out = pipeline
            .translate("find people", "Labels: Person")
            .await
            .expect("the mock's text answer is read as Cypher");
        assert_eq!(out.cypher, "MATCH (n) RETURN n LIMIT 10");
        assert!(!out.cached);
        assert_eq!(out.decoding, Decoding::Unconstrained);
        assert!(!out.decoding.constrained_at_decode());
    }

    /// A provider that answers in the schema it was sent reports
    /// `json_schema`, and the same question again reports `cached` -- the
    /// cache must not be mistaken for a constraint (EVAL-09, #1743).
    ///
    /// One canned answer only: a second request would mean the repeat reached
    /// the model, and `MockHttp` would have nothing to give it.
    #[tokio::test]
    async fn an_answer_in_the_schema_reports_json_schema_and_a_repeat_reports_cached() {
        let srv = MockHttp::serve(vec![(
            200,
            openai_says(r#"{"cypher":"MATCH (p:Person) RETURN p.name"}"#),
        )]);
        let cache: &'static cache::TranslationCache =
            Box::leak(Box::new(cache::TranslationCache::new(8)));
        let pipeline = NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv.base_url)))
            .unwrap()
            .with_cache(cache);

        let first = pipeline.translate("who?", "Labels: Person").await.unwrap();
        assert_eq!(first.cypher, "MATCH (p:Person) RETURN p.name");
        assert_eq!(first.decoding, Decoding::JsonSchema);
        assert!(first.decoding.constrained_at_decode());

        let again = pipeline.translate("who?", "Labels: Person").await.unwrap();
        assert!(again.cached);
        assert_eq!(again.decoding, Decoding::Cached);
        assert!(!again.decoding.constrained_at_decode());

        let reqs = srv.requests();
        assert_eq!(reqs.len(), 1, "the repeat reached the model");
        let sent = reqs[0].json();
        assert_eq!(
            sent["response_format"]["type"], "json_schema",
            "json_schema was reported but no schema was sent: {sent}"
        );
    }

    /// The names the HTTP response carries are the OpenAPI enum's, one each.
    #[test]
    fn every_decoding_has_its_own_name_and_serializes_as_it() {
        let all = [
            Decoding::JsonSchema,
            Decoding::SchemaIgnored,
            Decoding::Unconstrained,
            Decoding::Cached,
        ];
        let names: Vec<&str> = all.iter().map(|d| d.as_str()).collect();
        assert_eq!(
            names,
            ["json_schema", "schema_ignored", "unconstrained", "cached"]
        );
        for d in all {
            assert_eq!(serde_json::to_value(d).unwrap(), d.as_str());
        }
        let constrained: Vec<bool> = all.iter().map(|d| d.constrained_at_decode()).collect();
        assert_eq!(constrained, [true, false, false, false]);
    }

    /// The regression test for the v1.17.0 PyPI failure.
    ///
    /// This server is an OpenAI-compatible endpoint that accepts
    /// `response_format` and ignores it, which is what LocalAI, llama.cpp and
    /// schema-stripping gateways do. `Completion::schema_enforced` is
    /// `sent.is_some()`, so the client reports the schema as enforced and the
    /// runner still only knows how to parse JSON: before the fallback, every
    /// such provider refused every question.
    ///
    /// Four canned answers: three for the runner's attempts
    /// (`max_repairs: 2`), then one for the text call.
    #[tokio::test]
    async fn bare_cypher_from_a_schema_ignoring_provider_is_salvaged() {
        let bare = "MATCH (p:Person) RETURN p.name";
        let srv = MockHttp::serve(vec![
            (200, openai_says(bare)),
            (200, openai_says(bare)),
            (200, openai_says(bare)),
            (200, openai_says(bare)),
        ]);
        let pipeline =
            NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv.base_url))).unwrap();

        let out = pipeline
            .translate("who is there?", "Labels: Person")
            .await
            .expect("text from a schema-ignoring provider must still translate");

        assert_eq!(out.cypher, bare);
        // The schema was sent and not honoured: this answer was not
        // constrained while it was written, and must not be reported as if
        // it had been.
        assert_eq!(out.decoding, Decoding::SchemaIgnored);

        // The structured attempts really were spent first, and the last
        // request is the text one -- it carries no response_format, and asks
        // for the query rather than for JSON.
        let reqs = srv.requests();
        assert_eq!(reqs.len(), 4, "expected 3 structured attempts then 1 text");
        let last = reqs[3].json();
        assert!(
            last["response_format"].is_null(),
            "the fallback must not ask for a schema again: {}",
            last["response_format"]
        );
        let sent = last["messages"][1]["content"].as_str().unwrap_or_default();
        assert!(sent.contains("Return ONLY the Cypher query"), "{sent}");
    }

    /// An answer that salvages to nothing reports the runner's error, not a
    /// refusal about writes.
    ///
    /// Without the `!cypher.is_empty()` guard this returns `Ok("")`,
    /// `is_safe_query("")` fails to parse it, and the caller is told the model
    /// "contains write operations or unsafe keywords" -- #2362's confusion,
    /// reached by a different road. The structured error names the real
    /// problem, so it is what comes back.
    ///
    /// cargo-mutants found this: replacing the guard with `true` survived
    /// every other test in this module.
    #[tokio::test]
    async fn an_answer_that_salvages_to_nothing_reports_the_structured_error() {
        let empty = openai_says("");
        let srv = MockHttp::serve(vec![
            (200, empty.clone()),
            (200, empty.clone()),
            (200, empty.clone()),
            (200, empty),
        ]);
        let pipeline =
            NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv.base_url))).unwrap();

        let err = pipeline
            .translate("q", "")
            .await
            .expect_err("nothing to run is not a translation");
        let message = err.to_string();
        assert!(
            message.contains("failed after 3 attempt(s)"),
            "the runner's own error is the useful one: {message}"
        );
        assert!(
            !message.contains("write operations"),
            "an empty answer is not a write: {message}"
        );
    }

    /// The capability the branch in `translate` turns on, pinned per provider.
    ///
    /// `the_mock_translates_through_the_text_path` cannot stand in for this:
    /// the mock's canned structured answer is valid JSON, so it translates
    /// either way and the branch is invisible to it. cargo-mutants showed
    /// that by surviving `supports_response_schema -> true`.
    #[test]
    fn the_client_reports_whether_its_provider_can_take_a_schema() {
        for (provider, expected) in [
            (LLMProvider::OpenAI, true),
            (LLMProvider::Ollama, true),
            (LLMProvider::Gemini, true),
            (LLMProvider::Mock, false),
            (LLMProvider::ClaudeCode, false),
        ] {
            let client =
                client::NLQClient::new(&cfg(provider.clone(), Some("http://127.0.0.1:1")))
                    .expect("the provider is implemented");
            assert_eq!(
                client.supports_response_schema(),
                expected,
                "{provider:?} reported the wrong schema capability"
            );
        }
    }

    /// A provider that is failing is not asked again in another format.
    ///
    /// The fallback exists for an answer of the wrong shape, not for a
    /// provider that is down. One canned 503 and exactly one request: a
    /// second would mean a broken endpoint gets asked twice for every
    /// question, and the error reported would be about the second call.
    #[tokio::test]
    async fn a_provider_error_is_reported_not_retried_as_text() {
        let srv = MockHttp::serve(vec![(503, "{}".to_string())]);
        let pipeline =
            NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv.base_url))).unwrap();

        let err = pipeline
            .translate("q", "")
            .await
            .expect_err("a 503 is an error, not a translation");
        assert!(matches!(err, NLQError::ApiError(_)), "{err:?}");
        assert_eq!(
            srv.requests().len(),
            1,
            "a failing provider must be asked once, not once per output format"
        );
    }

    /// Fenced and chatty text is still read, which is why `extract_cypher`
    /// rather than a trim sits on the fallback.
    #[tokio::test]
    async fn a_fenced_answer_is_unwrapped_on_the_way_through() {
        let fenced = "Here you go:\n\n```cypher\nMATCH (c:City) RETURN c.name\n```";
        let srv = MockHttp::serve(vec![
            (200, openai_says(fenced)),
            (200, openai_says(fenced)),
            (200, openai_says(fenced)),
            (200, openai_says(fenced)),
        ]);
        let pipeline =
            NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv.base_url))).unwrap();

        let out = pipeline.translate("cities?", "Labels: City").await.unwrap();
        assert_eq!(out.cypher, "MATCH (c:City) RETURN c.name");
    }

    /// The fallback does not launder a write past the safety check, and it
    /// does not turn a genuinely unusable answer into a silent success: the
    /// refusal that comes back names the real problem.
    #[tokio::test]
    async fn a_write_in_salvaged_text_is_still_refused() {
        let write = "MATCH (n) DETACH DELETE n";
        let srv = MockHttp::serve(vec![
            (200, openai_says(write)),
            (200, openai_says(write)),
            (200, openai_says(write)),
            (200, openai_says(write)),
        ]);
        let pipeline =
            NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv.base_url))).unwrap();

        let err = pipeline
            .translate("delete everything", "Labels: Person")
            .await
            .expect_err("a write must not pass because it arrived as text");
        assert!(
            matches!(err, NLQError::ValidationError(ref m) if m.contains("write operations") && m.contains("(DELETE)")),
            "{err:?}"
        );
    }

    #[test]
    fn validate_read_only_query_distinguishes_parse_errors_from_named_write_clauses() {
        // #2362: unparseable read queries must say "does not parse", not "write operations".
        let unparseable = NLQPipeline::validate_read_only_query("MATCH (n WHERE RETURN")
            .expect_err("syntax error must be rejected");
        assert!(
            unparseable.contains("does not parse:"),
            "expected parse error diagnostic, got: {unparseable}"
        );
        assert!(
            !unparseable.contains("write operations"),
            "parse error must not be reported as a write: {unparseable}"
        );

        for (query, expected_clause) in [
            ("CREATE (:Person {name: 'Ada'})", "CREATE"),
            ("MATCH (n:Person) SET n.age = 42 RETURN n", "SET"),
            ("MATCH (n:Person) DETACH DELETE n", "DELETE"),
            ("MERGE (n:Person {name: 'Ada'}) RETURN n", "MERGE"),
            ("MATCH (n:Person) REMOVE n.age RETURN n", "REMOVE"),
            ("DROP INDEX ON :Person(name)", "DROP INDEX"),
        ] {
            let err = NLQPipeline::validate_read_only_query(query)
                .expect_err("write query must be rejected");
            assert!(
                err.contains(&format!("({expected_clause})")),
                "expected clause `{expected_clause}` in `{err}` for `{query}`"
            );
        }
    }

    #[tokio::test]
    async fn translate_detailed_preserves_rejected_cypher_for_unparseable_and_write_queries() {
        // 1. Write query -> carries rejected query text and names the write clause.
        let write_q = "MATCH (n:Person) SET n.admin = true RETURN n";
        let srv_w = MockHttp::serve(vec![(200, openai_says(write_q)); 4]);
        let pipe_w = NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv_w.base_url))).unwrap();
        let err_w = pipe_w
            .translate_detailed("make everyone admin", "Labels: Person")
            .await
            .expect_err("write query must be refused");
        assert_eq!(err_w.error.error_kind(), "validation_error");
        assert!(
            err_w.error.to_string().contains("(SET)"),
            "expected (SET) in {}",
            err_w.error
        );
        assert_eq!(err_w.cypher.as_deref(), Some(write_q));

        // 2. Unparseable query -> says "does not parse" (not "write operations") and carries rejected query text.
        let bad_q = "MATCH (p:Person WHERE p.name = 'Ada' RETURN p";
        let srv_u = MockHttp::serve(vec![(200, openai_says(bad_q)); 4]);
        let pipe_u = NLQPipeline::new(cfg(LLMProvider::OpenAI, Some(&srv_u.base_url))).unwrap();
        let err_u = pipe_u
            .translate_detailed("find ada", "Labels: Person")
            .await
            .expect_err("unparseable query must be refused");
        let msg_u = err_u.error.to_string();
        assert!(msg_u.contains("does not parse:"), "{msg_u}");
        assert!(!msg_u.contains("write operations"), "{msg_u}");
        assert_eq!(err_u.cypher.as_deref(), Some(bad_q));
    }
}
