//! Multi-tenancy implementation with resource quotas
//!
//! Implements REQ-TENANT-001 through REQ-TENANT-008

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use thiserror::Error;
// warn removed - was unused import causing compiler warning
use tracing::{debug, info};

#[cfg(test)]
thread_local! {
    /// Quota checks made through [`TenantManager::check_quota`], for tests that
    /// pin how many a batch of writes costs (#1109).
    pub(crate) static QUOTA_CHECKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Tenant errors
#[derive(Error, Debug)]
pub enum TenantError {
    /// Tenant already exists
    #[error("Tenant already exists: {0}")]
    AlreadyExists(String),

    /// Tenant not found
    #[error("Tenant not found: {0}")]
    NotFound(String),

    /// Embed configuration is internally inconsistent
    #[error("invalid embed config: {0}")]
    InvalidEmbedConfig(String),

    /// Quota exceeded
    #[error("Quota exceeded for tenant {tenant}: {resource}")]
    QuotaExceeded {
        tenant: String,
        resource: String,
    },

    /// Permission denied
    #[error("Permission denied for tenant {0}")]
    PermissionDenied(String),

    /// The tenant's files could not be changed on disk
    #[error("Storage error for tenant {tenant}: {message}")]
    Storage {
        tenant: String,
        message: String,
    },

    /// A setting the tenant cannot have
    #[error("Invalid setting for tenant {tenant}: {message}")]
    InvalidSetting {
        tenant: String,
        message: String,
    },
}

pub type TenantResult<T> = Result<T, TenantError>;

/// Resource quotas for a tenant
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceQuotas {
    /// Maximum number of nodes
    pub max_nodes: Option<usize>,
    /// Maximum number of edges
    pub max_edges: Option<usize>,
    /// Maximum memory in bytes
    pub max_memory_bytes: Option<usize>,
    /// Maximum storage in bytes
    pub max_storage_bytes: Option<usize>,
    /// Maximum concurrent connections
    pub max_connections: Option<usize>,
    /// Maximum query execution time in milliseconds. `None` means the tenant
    /// sets no limit of its own and the server's `SAMYAMA_QUERY_TIMEOUT`
    /// governs; `Some` is a ceiling on top of it (#2046).
    pub max_query_time_ms: Option<u64>,
}

impl Default for ResourceQuotas {
    fn default() -> Self {
        Self {
            max_nodes: Some(1_000_000),        // 1M nodes
            max_edges: Some(10_000_000),       // 10M edges
            max_memory_bytes: Some(1_073_741_824), // 1 GB
            max_storage_bytes: Some(usize::try_from(10_737_418_240u64).unwrap_or(usize::MAX)), // 10 GB, or all a 32-bit build can address
            max_connections: Some(100),
            // No limit of its own: the server's `SAMYAMA_QUERY_TIMEOUT`
            // governs. It was 60 s, and since the engine takes the shorter of
            // the two, raising `SAMYAMA_QUERY_TIMEOUT` past 60 s did nothing
            // for any tenant left at the default (#2046).
            max_query_time_ms: None,
        }
    }
}

impl ResourceQuotas {
    /// Create unlimited quotas
    pub fn unlimited() -> Self {
        Self {
            max_nodes: None,
            max_edges: None,
            max_memory_bytes: None,
            max_storage_bytes: None,
            max_connections: None,
            max_query_time_ms: None,
        }
    }
}

/// Current resource usage for a tenant
#[derive(Debug, Clone, Default)]
pub struct ResourceUsage {
    /// Current number of nodes
    pub node_count: usize,
    /// Current number of edges
    pub edge_count: usize,
    /// Current memory usage in bytes
    pub memory_bytes: usize,
    /// Current storage usage in bytes
    pub storage_bytes: usize,
    /// Current number of connections
    pub active_connections: usize,
}

impl ResourceUsage {
    fn check_quota(&self, quotas: &ResourceQuotas, resource: &str) -> TenantResult<()> {
        match resource {
            "nodes" => {
                if let Some(max) = quotas.max_nodes {
                    if self.node_count >= max {
                        return Err(TenantError::QuotaExceeded {
                            tenant: String::new(),
                            resource: format!("nodes ({}/{})", self.node_count, max),
                        });
                    }
                }
            }
            "edges" => {
                if let Some(max) = quotas.max_edges {
                    if self.edge_count >= max {
                        return Err(TenantError::QuotaExceeded {
                            tenant: String::new(),
                            resource: format!("edges ({}/{})", self.edge_count, max),
                        });
                    }
                }
            }
            "memory" => {
                if let Some(max) = quotas.max_memory_bytes {
                    if self.memory_bytes >= max {
                        return Err(TenantError::QuotaExceeded {
                            tenant: String::new(),
                            resource: format!("memory ({}/{})", self.memory_bytes, max),
                        });
                    }
                }
            }
            "connections" => {
                if let Some(max) = quotas.max_connections {
                    if self.active_connections >= max {
                        return Err(TenantError::QuotaExceeded {
                            tenant: String::new(),
                            resource: format!("connections ({}/{})", self.active_connections, max),
                        });
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Tenant configuration and metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tenant {
    /// Tenant ID (unique identifier)
    pub id: String,
    /// Display name
    pub name: String,
    /// Creation timestamp
    pub created_at: i64,
    /// Resource quotas
    pub quotas: ResourceQuotas,
    /// Enabled status
    pub enabled: bool,
    /// Auto-Embed configuration
    pub embed_config: Option<AutoEmbedConfig>,
    /// NLQ configuration
    pub nlq_config: Option<NLQConfig>,
    /// Agent configuration
    pub agent_config: Option<AgentConfig>,
}

impl Tenant {
    /// Create a new tenant
    pub fn new(id: String, name: String) -> Self {
        Self {
            id,
            name,
            created_at: chrono::Utc::now().timestamp(),
            quotas: ResourceQuotas::default(),
            enabled: true,
            embed_config: None,
            nlq_config: None,
            agent_config: None,
        }
    }

    /// Create a tenant with custom quotas
    pub fn with_quotas(id: String, name: String, quotas: ResourceQuotas) -> Self {
        Self {
            id,
            name,
            created_at: chrono::Utc::now().timestamp(),
            quotas,
            enabled: true,
            embed_config: None,
            nlq_config: None,
            agent_config: None,
        }
    }
}

/// LLM Provider options
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum LLMProvider {
    OpenAI,
    Ollama,
    Gemini,
    AzureOpenAI,
    Anthropic,
    ClaudeCode,
    Mock,
}

impl LLMProvider {
    /// Every accepted spelling, for an error message that says what to write.
    pub const NAMES: &'static [&'static str] = &[
        "openai",
        "ollama",
        "gemini",
        "azure",
        "azureopenai",
        "anthropic",
        "claudecode",
        "mock",
    ];

    /// Parse a provider name, refusing anything not on the list.
    ///
    /// **An unknown name is an error, not OpenAI.** Both callers of this used
    /// to end `_ => LLMProvider::OpenAI`, so `NLQ_PROVIDER=claudecode` — a
    /// spelling neither of them listed — sent the prompt to a third party
    /// instead of the local CLI the operator asked for, and so did a typo.
    /// Choosing where a graph's content is sent is not a defaultable decision:
    /// the failure is silent, the data is already gone, and the operator's
    /// evidence that they picked a local provider is the env var they set.
    pub fn parse(name: &str) -> Result<Self, String> {
        Self::parse_named("NLQ_PROVIDER", name)
    }

    /// As [`Self::parse`], naming the variable the value came from.
    ///
    /// `EMBED_PROVIDER` has the same shape and the same failure, and an error
    /// that names the wrong variable sends the reader to the wrong line of
    /// their config.
    pub fn parse_named(var: &str, name: &str) -> Result<Self, String> {
        let given = name.trim();
        match given.to_lowercase().as_str() {
            "openai" => Ok(LLMProvider::OpenAI),
            "ollama" => Ok(LLMProvider::Ollama),
            "gemini" => Ok(LLMProvider::Gemini),
            "azure" | "azureopenai" => Ok(LLMProvider::AzureOpenAI),
            "anthropic" => Ok(LLMProvider::Anthropic),
            "claudecode" => Ok(LLMProvider::ClaudeCode),
            "mock" => Ok(LLMProvider::Mock),
            "" => Err(format!(
                "{var} is not set. Set it to one of: {}. \
                 It has no default: openai, gemini and azure send your data to a third \
                 party, and that is not something to fall into.",
                Self::NAMES.join(", ")
            )),
            // Quoted exactly as it was set, not lowercased: the operator is
            // looking for their own typo and a normalised echo hides half of it.
            _ => Err(format!(
                "unknown {var} {given:?}. Expected one of: {}. \
                 Refused rather than defaulted: an unrecognised name used to mean openai, \
                 so a typo sent the prompt to a third party.",
                Self::NAMES.join(", ")
            )),
        }
    }
}

/// Tool definition for agents
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolConfig {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
    pub enabled: bool,
}

/// Configuration for Agentic features
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentConfig {
    /// Enabled status
    pub enabled: bool,
    /// LLM provider for the agent
    pub provider: LLMProvider,
    /// Model name
    pub model: String,
    /// API Key
    pub api_key: Option<String>,
    /// Base URL
    pub api_base_url: Option<String>,
    /// System prompt
    pub system_prompt: Option<String>,
    /// Available tools
    pub tools: Vec<ToolConfig>,
    /// Auto-trigger policies (e.g., on node creation)
    pub policies: HashMap<String, String>, // Label -> Trigger Prompt
}

/// Configuration for NLQ features
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NLQConfig {
    /// Enabled status
    pub enabled: bool,
    /// The LLM provider to use
    pub provider: LLMProvider,
    /// Model name (e.g., "gpt-4o", "llama3")
    pub model: String,
    /// API Key (optional, can be loaded from env if None)
    pub api_key: Option<String>,
    /// API Base URL (required for Ollama/Azure, optional for others)
    pub api_base_url: Option<String>,
    /// System prompt for the LLM
    pub system_prompt: Option<String>,
}

/// Configuration for Auto-Embed features
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoEmbedConfig {
    /// The LLM provider to use
    pub provider: LLMProvider,
    /// Model name (e.g., "text-embedding-3-small", "llama3")
    pub embedding_model: String,
    /// API Key (optional, can be loaded from env if None)
    pub api_key: Option<String>,
    /// API Base URL (required for Ollama/Azure, optional for others)
    pub api_base_url: Option<String>,
    /// Chunk size for text splitting
    pub chunk_size: usize,
    /// Overlap between chunks
    pub chunk_overlap: usize,
    /// Vector dimension size
    pub vector_dimension: usize,
    /// Embedding policies: Label -> `Vec<PropertyKey>` (the *source* text properties)
    pub embedding_policies: HashMap<String, Vec<String>>,
    /// Property the generated embedding is indexed under. Defaults to `embedding`.
    ///
    /// Auto-embed used to index the vector under the *source* property (`headline`), while
    /// users naturally create their vector index on the property the embedding is called
    /// (`embedding`) -- so the vectors landed in an index nobody queried, and search
    /// returned nothing (#310). Naming the target explicitly removes the guess.
    #[serde(default = "default_embedding_property")]
    pub embedding_property: String,
}

fn default_embedding_property() -> String {
    "embedding".to_string()
}

/// Native output dimension of the embedding models we can recognise.
///
/// An embedding model has exactly one output dimension, but `vector_dimension` is set by
/// hand and independently of `embedding_model`. When the two disagree the mismatch used to
/// surface far downstream -- as a bare `DimensionMismatch` at insert time, per vector, or
/// (once auto-embed was routed correctly) as a log line saying every embedding had been
/// dropped. Recognising the common models lets the contradiction be caught when the config
/// is set, which is the only point at which it can be fixed cheaply.
///
/// Unknown models are not rejected: this is a convenience check, not a whitelist, and
/// self-hosted or fine-tuned models are legitimate.
pub fn native_dimension_for_model(model: &str) -> Option<usize> {
    let normalized = model.trim().to_ascii_lowercase();
    let name = normalized.rsplit('/').next().unwrap_or(&normalized);
    let base = name.split(':').next().unwrap_or(name);
    Some(match base {
        "text-embedding-3-small" | "text-embedding-ada-002" => 1536,
        "text-embedding-3-large" => 3072,
        "nomic-embed-text" => 768,
        "mxbai-embed-large" => 1024,
        "all-minilm-l6-v2" | "all-minilm" => 384,
        "embed-english-v3.0" => 1024,
        "text-embedding-004" | "embedding-001" => 768,
        "mock" => 64,
        _ => return None,
    })
}

impl AutoEmbedConfig {
    /// Check the configuration is internally consistent before it is stored.
    ///
    /// Only catches what is knowable at config time: a declared dimension that contradicts
    /// the model's own. Vectors from *different* models are not comparable even at equal
    /// dimensions, which this cannot detect -- see #275 for the index-provenance half.
    pub fn validate(&self) -> Result<(), TenantError> {
        if self.vector_dimension == 0 {
            return Err(TenantError::InvalidEmbedConfig(
                "vector_dimension must be greater than zero".to_string(),
            ));
        }
        if let Some(native) = native_dimension_for_model(&self.embedding_model) {
            if native != self.vector_dimension {
                return Err(TenantError::InvalidEmbedConfig(format!(
                    "model `{}` produces {}-dimensional vectors but vector_dimension is {}; every embedding would be rejected at insert time",
                    self.embedding_model, native, self.vector_dimension
                )));
            }
        }
        Ok(())
    }
}

/// How long a tenant's agent memory lives (#2244, Smriti spec §13).
///
/// Kept beside the tenant rather than in [`Tenant`] or [`ResourceQuotas`] so
/// that adding it changed no existing tenant literal or stored shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryLifetime {
    /// An episode idle this long (by the later of `created_at` and
    /// `last_used`) is deleted, archive stub included, unless it is still the
    /// only support of an active fact or the evidence of a decision.
    pub retention_days: u32,
    /// A hot episode idle this long has its payload moved to
    /// `agent_memory/archive/`, leaving a stub. `None` (the default) archives
    /// nothing on age alone; consolidation (#2132) is what will decide.
    pub archive_after_days: Option<u32>,
    /// Memory snapshots kept per tenant; older ones are deleted.
    pub keep_snapshots: usize,
}

impl Default for MemoryLifetime {
    fn default() -> Self {
        Self {
            retention_days: 90,
            archive_after_days: None,
            keep_snapshots: 7,
        }
    }
}

fn default_ai_budget_period_secs() -> u64 {
    86_400
}

/// Per-tenant AI spend ceiling over a rolling period (#2689, AI-15).
///
/// Kept beside [`Tenant`] in [`TenantManager`] (like [`MemoryLifetime`]) so
/// existing struct literals and serialized tenant snapshots remain semver-compatible.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct AiBudget {
    /// Maximum dollar spend allowed within one period (`None` = unlimited dollars).
    #[serde(default)]
    pub max_cost_usd: Option<f64>,
    /// Maximum total tokens (`prompt + completion`) allowed within one period (`None` = unlimited tokens).
    #[serde(default)]
    pub max_tokens: Option<u64>,
    /// Rolling budget window in seconds (defaults to 86,400 = 24 hours).
    #[serde(default = "default_ai_budget_period_secs")]
    pub period_secs: u64,
}

impl AiBudget {
    /// Validate that the budget specifies at least one finite non-negative limit
    /// and a positive rolling period.
    pub fn validate(&self, tenant: &str) -> TenantResult<()> {
        if self.period_secs == 0 {
            return Err(TenantError::InvalidSetting {
                tenant: tenant.to_string(),
                message: "ai_budget.period_secs must be greater than zero".into(),
            });
        }
        if self.max_cost_usd.is_none() && self.max_tokens.is_none() {
            return Err(TenantError::InvalidSetting {
                tenant: tenant.to_string(),
                message: "ai_budget must set at least one of max_cost_usd or max_tokens".into(),
            });
        }
        if let Some(cost) = self.max_cost_usd {
            if !cost.is_finite() || cost < 0.0 {
                return Err(TenantError::InvalidSetting {
                    tenant: tenant.to_string(),
                    message: "ai_budget.max_cost_usd must be a finite non-negative number".into(),
                });
            }
        }
        Ok(())
    }
}

/// Observed AI usage and dollar spend for a tenant in its active budget window (#2689, AI-15).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct AiSpend {
    pub calls: u64,
    pub prompt_tokens_used: u64,
    pub completion_tokens_used: u64,
    pub tokens_used: u64,
    pub cost_usd: f64,
    /// Unix epoch milliseconds when the current accounting window started.
    pub period_started_at_ms: u64,
    /// Unix epoch milliseconds when the current window resets (`None` if no `AiBudget` is set).
    pub period_resets_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct AiSpendWindow {
    calls: u64,
    prompt_tokens_used: u64,
    completion_tokens_used: u64,
    tokens_used: u64,
    cost_usd: f64,
    started_at_ms: u64,
}

impl AiSpendWindow {
    fn new(now_ms: u64) -> Self {
        Self {
            calls: 0,
            prompt_tokens_used: 0,
            completion_tokens_used: 0,
            tokens_used: 0,
            cost_usd: 0.0,
            started_at_ms: now_ms,
        }
    }

    fn roll_if_expired(&mut self, budget: Option<AiBudget>, now_ms: u64) {
        if let Some(b) = budget {
            let period_ms = b.period_secs.saturating_mul(1_000);
            if period_ms > 0 && now_ms >= self.started_at_ms.saturating_add(period_ms) {
                *self = Self::new(now_ms);
            }
        }
    }

    fn to_public(self, budget: Option<AiBudget>) -> AiSpend {
        AiSpend {
            calls: self.calls,
            prompt_tokens_used: self.prompt_tokens_used,
            completion_tokens_used: self.completion_tokens_used,
            tokens_used: self.tokens_used,
            cost_usd: self.cost_usd,
            period_started_at_ms: self.started_at_ms,
            period_resets_at_ms: budget
                .map(|b| self.started_at_ms.saturating_add(b.period_secs.saturating_mul(1_000))),
        }
    }
}

fn unix_now_ms() -> u64 {
    crate::clock::SystemTime::now()
        .duration_since(crate::clock::UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Tenant manager - manages all tenants and their resources
pub struct TenantManager {
    /// All tenants
    tenants: Arc<RwLock<HashMap<String, Tenant>>>,
    /// Resource usage per tenant
    usage: Arc<RwLock<HashMap<String, ResourceUsage>>>,
    /// The `agent_memory/` folder whose tenant files go with the tenant
    /// (#2244). `None` without a data path.
    agent_memory: RwLock<Option<crate::agent::memory_dir::AgentMemoryDir>>,
    /// Per-tenant memory lifetimes; a tenant not here has the default.
    memory_lifetimes: RwLock<HashMap<String, MemoryLifetime>>,
    /// Optional per-tenant AI spend/token ceilings (#2689, AI-15).
    ai_budgets: RwLock<HashMap<String, AiBudget>>,
    /// Rolling per-tenant AI token and dollar spend (#2689, AI-15).
    ai_spend: RwLock<HashMap<String, AiSpendWindow>>,
}

/// A connection counted against its tenant's `max_connections`, given back
/// when dropped (#1594). From [`TenantManager::admit_connection`].
#[derive(Debug)]
pub struct ConnectionSlot {
    usage: Option<Arc<RwLock<HashMap<String, ResourceUsage>>>>,
    tenant: String,
}

impl ConnectionSlot {
    /// The tenant the connection is counted against.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        if let Some(usage) = &self.usage {
            // A poisoned lock is a panic elsewhere; the count is then the least
            // of the problems, and panicking again inside a drop would abort.
            if let Ok(mut usage) = usage.write() {
                if let Some(u) = usage.get_mut(&self.tenant) {
                    u.active_connections = u.active_connections.saturating_sub(1);
                }
            }
        }
    }
}

impl TenantManager {
    /// Create a new tenant manager
    pub fn new() -> Self {
        let mut tenants = HashMap::new();
        let mut usage = HashMap::new();

        // Create default tenant
        let default_tenant = Tenant::new("default".to_string(), "Default Tenant".to_string());
        tenants.insert("default".to_string(), default_tenant);
        usage.insert("default".to_string(), ResourceUsage::default());

        info!("Tenant manager initialized with default tenant");

        Self {
            tenants: Arc::new(RwLock::new(tenants)),
            usage: Arc::new(RwLock::new(usage)),
            agent_memory: RwLock::new(None),
            memory_lifetimes: RwLock::new(HashMap::new()),
            ai_budgets: RwLock::new(HashMap::new()),
            ai_spend: RwLock::new(HashMap::new()),
        }
    }

    /// The `agent_memory/` folder a deleted tenant's files are removed from.
    /// The persistence manager sets it to the one under its data path.
    pub fn set_agent_memory_dir(&self, dir: Option<crate::agent::memory_dir::AgentMemoryDir>) {
        *self.agent_memory.write().unwrap_or_else(|p| p.into_inner()) = dir;
    }

    /// The tenant's memory lifetime: the one set, or the default (90 days).
    pub fn memory_lifetime(&self, id: &str) -> MemoryLifetime {
        self.memory_lifetimes
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .copied()
            .unwrap_or_default()
    }

    /// Set the tenant's memory lifetime. A retention of 0 days would delete
    /// every episode on the next pass, so it is refused.
    pub fn set_memory_lifetime(&self, id: &str, lifetime: MemoryLifetime) -> TenantResult<()> {
        if !self.tenants.read().unwrap_or_else(|p| p.into_inner()).contains_key(id) {
            return Err(TenantError::NotFound(id.to_string()));
        }
        if lifetime.retention_days == 0 {
            return Err(TenantError::InvalidSetting {
                tenant: id.to_string(),
                message: "a memory retention of 0 days would delete all agent memory".into(),
            });
        }
        self.memory_lifetimes
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(id.to_string(), lifetime);
        Ok(())
    }

    /// Return the tenant's configured AI budget, if any (#2689).
    pub fn ai_budget(&self, id: &str) -> Option<AiBudget> {
        self.ai_budgets.read().unwrap_or_else(|p| p.into_inner()).get(id).copied()
    }

    /// Configure or clear (`None`) a tenant's AI budget (#2689).
    pub fn set_ai_budget(&self, id: &str, budget: Option<AiBudget>) -> TenantResult<()> {
        self.set_ai_budget_at(id, budget, unix_now_ms())
    }

    /// As [`Self::set_ai_budget`], anchored at `now_ms` for deterministic period testing.
    pub fn set_ai_budget_at(
        &self,
        id: &str,
        budget: Option<AiBudget>,
        now_ms: u64,
    ) -> TenantResult<()> {
        if !self.tenants.read().unwrap_or_else(|p| p.into_inner()).contains_key(id) {
            return Err(TenantError::NotFound(id.to_string()));
        }
        if let Some(b) = &budget {
            b.validate(id)?;
        }
        let mut budgets = self.ai_budgets.write().unwrap_or_else(|p| p.into_inner());
        let mut spend = self.ai_spend.write().unwrap_or_else(|p| p.into_inner());
        match budget {
            Some(b) => {
                budgets.insert(id.to_string(), b);
                let win = spend
                    .entry(id.to_string())
                    .or_insert_with(|| AiSpendWindow::new(now_ms));
                win.roll_if_expired(Some(b), now_ms);
            }
            None => {
                budgets.remove(id);
            }
        }
        Ok(())
    }

    /// Current AI spend for `id` in its active window (#2689).
    pub fn ai_spend(&self, id: &str) -> AiSpend {
        self.ai_spend_at(id, unix_now_ms())
    }

    /// As [`Self::ai_spend`], evaluated at `now_ms`.
    pub fn ai_spend_at(&self, id: &str, now_ms: u64) -> AiSpend {
        let budget = self.ai_budget(id);
        let mut spend = self.ai_spend.write().unwrap_or_else(|p| p.into_inner());
        let win = spend
            .entry(id.to_string())
            .or_insert_with(|| AiSpendWindow::new(now_ms));
        win.roll_if_expired(budget, now_ms);
        win.to_public(budget)
    }

    /// Check whether `id` is permitted to start another AI call (`Ok(())`), or
    /// refuse with a clear diagnostic naming the tenant and its budget (#2689).
    pub fn check_ai_budget(&self, id: &str) -> Result<(), String> {
        self.check_ai_budget_at(id, unix_now_ms())
    }

    /// As [`Self::check_ai_budget`], evaluated at `now_ms`.
    pub fn check_ai_budget_at(&self, id: &str, now_ms: u64) -> Result<(), String> {
        let Some(budget) = self.ai_budget(id) else {
            return Ok(());
        };
        let mut spend = self.ai_spend.write().unwrap_or_else(|p| p.into_inner());
        let win = spend
            .entry(id.to_string())
            .or_insert_with(|| AiSpendWindow::new(now_ms));
        win.roll_if_expired(Some(budget), now_ms);

        if let Some(max_cost) = budget.max_cost_usd {
            if win.cost_usd >= max_cost {
                return Err(format!(
                    "AI budget exceeded for tenant '{id}': spend ${:.6} has reached max_cost_usd ${:.6} in the current {}s period",
                    win.cost_usd, max_cost, budget.period_secs
                ));
            }
        }
        if let Some(max_tokens) = budget.max_tokens {
            if win.tokens_used >= max_tokens {
                return Err(format!(
                    "AI budget exceeded for tenant '{id}': {} tokens used has reached max_tokens {} in the current {}s period",
                    win.tokens_used, max_tokens, budget.period_secs
                ));
            }
        }
        Ok(())
    }

    /// Record tokens and dollar cost spent by an AI operation on `id` (#2689).
    pub fn record_ai_spend(
        &self,
        id: &str,
        calls: u64,
        usage: &crate::nlq::client::TokenUsage,
        cost_usd: Option<f64>,
    ) {
        self.record_ai_spend_at(id, calls, usage, cost_usd, unix_now_ms());
    }

    /// As [`Self::record_ai_spend`], evaluated at `now_ms`.
    pub fn record_ai_spend_at(
        &self,
        id: &str,
        calls: u64,
        usage: &crate::nlq::client::TokenUsage,
        cost_usd: Option<f64>,
        now_ms: u64,
    ) {
        if calls == 0 {
            return;
        }
        let budget = self.ai_budget(id);
        let mut spend = self.ai_spend.write().unwrap_or_else(|p| p.into_inner());
        let win = spend
            .entry(id.to_string())
            .or_insert_with(|| AiSpendWindow::new(now_ms));
        win.roll_if_expired(budget, now_ms);
        win.calls = win.calls.saturating_add(calls);
        let p = usage.prompt_tokens.unwrap_or(0);
        let c = usage.completion_tokens.unwrap_or(0);
        let total = usage.total_tokens.unwrap_or_else(|| p.saturating_add(c));
        win.prompt_tokens_used = win.prompt_tokens_used.saturating_add(p);
        win.completion_tokens_used = win.completion_tokens_used.saturating_add(c);
        win.tokens_used = win.tokens_used.saturating_add(total);
        if let Some(cost) = cost_usd {
            if cost.is_finite() && cost > 0.0 {
                win.cost_usd += cost;
            }
        }
    }

    /// Create a new tenant
    pub fn create_tenant(&self, id: String, name: String, quotas: Option<ResourceQuotas>) -> TenantResult<()> {
        let mut tenants = self.tenants.write().unwrap_or_else(|p| p.into_inner());
        let mut usage = self.usage.write().unwrap_or_else(|p| p.into_inner());

        if tenants.contains_key(&id) {
            return Err(TenantError::AlreadyExists(id));
        }

        let tenant = if let Some(quotas) = quotas {
            Tenant::with_quotas(id.clone(), name, quotas)
        } else {
            Tenant::new(id.clone(), name)
        };

        tenants.insert(id.clone(), tenant);
        usage.insert(id.clone(), ResourceUsage::default());

        info!("Created tenant: {}", id);

        Ok(())
    }

    /// Delete a tenant
    pub fn delete_tenant(&self, id: &str) -> TenantResult<()> {
        if id == "default" {
            return Err(TenantError::PermissionDenied("Cannot delete default tenant".to_string()));
        }

        let mut tenants = self.tenants.write().unwrap_or_else(|p| p.into_inner());
        let mut usage = self.usage.write().unwrap_or_else(|p| p.into_inner());

        if !tenants.contains_key(id) {
            return Err(TenantError::NotFound(id.to_string()));
        }

        // Its agent memory files go first (#2244): if they cannot be removed
        // the tenant stays, so the delete can be retried rather than leaving
        // its conversations on disk under a tenant that no longer exists.
        if let Some(dir) = self.agent_memory.read().unwrap_or_else(|p| p.into_inner()).as_ref() {
            dir.remove_tenant(id).map_err(|e| TenantError::Storage {
                tenant: id.to_string(),
                message: format!("could not remove its agent_memory files: {e}"),
            })?;
        }

        tenants.remove(id);
        usage.remove(id);
        self.memory_lifetimes.write().unwrap_or_else(|p| p.into_inner()).remove(id);
        self.ai_budgets.write().unwrap_or_else(|p| p.into_inner()).remove(id);
        self.ai_spend.write().unwrap_or_else(|p| p.into_inner()).remove(id);

        info!("Deleted tenant: {}", id);

        Ok(())
    }

    /// Get tenant information
    pub fn get_tenant(&self, id: &str) -> TenantResult<Tenant> {
        let tenants = self.tenants.read().unwrap_or_else(|p| p.into_inner());
        tenants.get(id)
            .cloned()
            .ok_or_else(|| TenantError::NotFound(id.to_string()))
    }

    /// How long one of the tenant's queries may run: its `max_query_time_ms`,
    /// or `None` for no limit of its own or a tenant that does not exist. The
    /// query engine takes the shorter of this and the server's (#1593).
    pub fn query_time_limit(&self, id: &str) -> Option<std::time::Duration> {
        let tenants = self.tenants.read().unwrap_or_else(|p| p.into_inner());
        tenants
            .get(id)?
            .quotas
            .max_query_time_ms
            .map(std::time::Duration::from_millis)
    }

    /// List all tenants
    pub fn list_tenants(&self) -> Vec<Tenant> {
        let tenants = self.tenants.read().unwrap_or_else(|p| p.into_inner());
        tenants.values().cloned().collect()
    }

    /// Check if a tenant exists and is enabled
    pub fn is_tenant_enabled(&self, id: &str) -> bool {
        let tenants = self.tenants.read().unwrap_or_else(|p| p.into_inner());
        tenants.get(id)
            .map(|t| t.enabled)
            .unwrap_or(false)
    }

    /// Check and enforce resource quota
    pub fn check_quota(&self, tenant_id: &str, resource: &str) -> TenantResult<()> {
        #[cfg(test)]
        QUOTA_CHECKS.with(|c| c.set(c.get() + 1));
        let tenants = self.tenants.read().unwrap_or_else(|p| p.into_inner());
        let usage = self.usage.read().unwrap_or_else(|p| p.into_inner());

        let tenant = tenants.get(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        if !tenant.enabled {
            return Err(TenantError::PermissionDenied(format!("Tenant {} is disabled", tenant_id)));
        }

        let current_usage = usage.get(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        current_usage.check_quota(&tenant.quotas, resource)
            .map_err(|e| match e {
                TenantError::QuotaExceeded { tenant: _, resource } => {
                    TenantError::QuotaExceeded {
                        tenant: tenant_id.to_string(),
                        resource,
                    }
                }
                e => e,
            })
    }

    /// Would `new_nodes` nodes and `new_edges` edges all pass
    /// [`Self::check_quota`], checked one at a time as each is counted (#1109)?
    ///
    /// One check for a batch in place of one per row. `true` means every
    /// per-row check would have passed, so the caller may skip them; `false`
    /// means at least one might not — or the tenant is unknown or disabled —
    /// and the caller must check each row to fail at the same row with the same
    /// error. A resource with nothing new is not consulted, as `check_quota` is
    /// never called for it.
    pub fn admits_batch(&self, tenant_id: &str, new_nodes: usize, new_edges: usize) -> bool {
        #[cfg(test)]
        QUOTA_CHECKS.with(|c| c.set(c.get() + 1));
        if new_nodes == 0 && new_edges == 0 {
            return true;
        }
        let tenants = self.tenants.read().unwrap_or_else(|p| p.into_inner());
        let usage = self.usage.read().unwrap_or_else(|p| p.into_inner());
        let (Some(tenant), Some(used)) = (tenants.get(tenant_id), usage.get(tenant_id)) else {
            return false;
        };
        // Row k of n passes `used + k - 1 < max`; all of them pass iff `used + n <= max`.
        let fits = |n: usize, used: usize, max: Option<usize>| {
            n == 0 || max.is_none_or(|max| used.saturating_add(n) <= max)
        };
        tenant.enabled
            && fits(new_nodes, used.node_count, tenant.quotas.max_nodes)
            && fits(new_edges, used.edge_count, tenant.quotas.max_edges)
    }

    /// Count one connection against the tenant's `max_connections`, or refuse
    /// it at the limit (#1594).
    ///
    /// The check and the increment are one step under the usage lock, so two
    /// connections arriving together cannot both take the last slot. The slot
    /// gives the connection back when it is dropped, which is what makes every
    /// way a connection can end -- a clean close, an error, a panic in its task
    /// -- release it.
    ///
    /// A tenant that does not exist has no quota to count against, and is
    /// admitted with a slot that counts nothing.
    pub fn admit_connection(&self, tenant_id: &str) -> TenantResult<ConnectionSlot> {
        let max = match self.tenants.read().unwrap_or_else(|p| p.into_inner()).get(tenant_id) {
            Some(t) => t.quotas.max_connections,
            None => {
                return Ok(ConnectionSlot {
                    usage: None,
                    tenant: tenant_id.to_string(),
                })
            }
        };
        let mut usage = self.usage.write().unwrap_or_else(|p| p.into_inner());
        let tenant_usage = usage.entry(tenant_id.to_string()).or_default();
        if let Some(max) = max {
            if tenant_usage.active_connections >= max {
                return Err(TenantError::QuotaExceeded {
                    tenant: tenant_id.to_string(),
                    resource: format!("connections ({}/{})", tenant_usage.active_connections, max),
                });
            }
        }
        tenant_usage.active_connections += 1;
        Ok(ConnectionSlot {
            usage: Some(Arc::clone(&self.usage)),
            tenant: tenant_id.to_string(),
        })
    }

    /// Increment resource usage
    pub fn increment_usage(&self, tenant_id: &str, resource: &str, amount: usize) -> TenantResult<()> {
        let mut usage = self.usage.write().unwrap_or_else(|p| p.into_inner());

        let tenant_usage = usage.get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        match resource {
            "nodes" => tenant_usage.node_count += amount,
            "edges" => tenant_usage.edge_count += amount,
            "memory" => tenant_usage.memory_bytes += amount,
            "storage" => tenant_usage.storage_bytes += amount,
            "connections" => tenant_usage.active_connections += amount,
            _ => {}
        }

        debug!("Incremented {} for tenant {} by {}", resource, tenant_id, amount);

        Ok(())
    }

    /// Apply a run of `+1`/`-1` changes to the node or edge count in one
    /// update (#1109).
    ///
    /// `net` is the run's sum and `low` the lowest its running sum reached
    /// (`<= 0`). The result is what applying each change in turn through
    /// `increment_usage` and `decrement_usage` would leave, including a
    /// decrement that stops at zero part way through the run.
    pub fn apply_usage_run(
        &self,
        tenant_id: &str,
        resource: &str,
        net: i64,
        low: i64,
    ) -> TenantResult<()> {
        let mut usage = self.usage.write().unwrap_or_else(|p| p.into_inner());

        let tenant_usage = usage
            .get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        let count = match resource {
            "nodes" => &mut tenant_usage.node_count,
            "edges" => &mut tenant_usage.edge_count,
            _ => return Ok(()),
        };
        let start = *count as i64;
        // Every step below zero was a decrement that saturated, so it did not count.
        let lost = (-(start + low)).max(0);
        *count = (start + net + lost) as usize;

        debug!(
            "Applied {} (low {}) to {} for tenant {}",
            net, low, resource, tenant_id
        );

        Ok(())
    }

    /// Decrement resource usage
    pub fn decrement_usage(&self, tenant_id: &str, resource: &str, amount: usize) -> TenantResult<()> {
        let mut usage = self.usage.write().unwrap_or_else(|p| p.into_inner());

        let tenant_usage = usage.get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        match resource {
            "nodes" => tenant_usage.node_count = tenant_usage.node_count.saturating_sub(amount),
            "edges" => tenant_usage.edge_count = tenant_usage.edge_count.saturating_sub(amount),
            "memory" => tenant_usage.memory_bytes = tenant_usage.memory_bytes.saturating_sub(amount),
            "storage" => tenant_usage.storage_bytes = tenant_usage.storage_bytes.saturating_sub(amount),
            "connections" => tenant_usage.active_connections = tenant_usage.active_connections.saturating_sub(amount),
            _ => {}
        }

        debug!("Decremented {} for tenant {} by {}", resource, tenant_id, amount);

        Ok(())
    }

    /// Set resource usage to a known value.
    ///
    /// `recover()` used to *increment* by the number of rows it had just read, which
    /// is right exactly once (#1113). A second call — a diagnostic read, a second
    /// tenant load — added the whole graph again, and since the counter gates
    /// `check_quota`, a graph that had not grown drifted toward refusing writes.
    ///
    /// A count read from storage is the truth, not a delta to apply to whatever the
    /// counter happens to hold, so it is assigned.
    pub fn set_usage(&self, tenant_id: &str, resource: &str, amount: usize) -> TenantResult<()> {
        let mut usage = self.usage.write().unwrap_or_else(|p| p.into_inner());

        let tenant_usage = usage
            .get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        match resource {
            "nodes" => tenant_usage.node_count = amount,
            "edges" => tenant_usage.edge_count = amount,
            "memory" => tenant_usage.memory_bytes = amount,
            "storage" => tenant_usage.storage_bytes = amount,
            "connections" => tenant_usage.active_connections = amount,
            _ => {}
        }

        debug!("Set {} for tenant {} to {}", resource, tenant_id, amount);

        Ok(())
    }

    /// Get resource usage for a tenant
    pub fn get_usage(&self, tenant_id: &str) -> TenantResult<ResourceUsage> {
        let usage = self.usage.read().unwrap_or_else(|p| p.into_inner());
        usage.get(tenant_id)
            .cloned()
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))
    }

    /// Update tenant quotas
    pub fn update_quotas(&self, tenant_id: &str, quotas: ResourceQuotas) -> TenantResult<()> {
        let mut tenants = self.tenants.write().unwrap_or_else(|p| p.into_inner());

        let tenant = tenants.get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        tenant.quotas = quotas;

        info!("Updated quotas for tenant: {}", tenant_id);

        Ok(())
    }

    /// Update Auto-Embed configuration for a tenant
    pub fn update_embed_config(&self, tenant_id: &str, config: Option<AutoEmbedConfig>) -> TenantResult<()> {
        let mut tenants = self.tenants.write().unwrap_or_else(|p| p.into_inner());

        let tenant = tenants.get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        // Reject a config that cannot work, rather than accepting it and dropping every
        // embedding it produces.
        if let Some(cfg) = &config {
            cfg.validate()?;
        }

        tenant.embed_config = config;

        info!("Updated Auto-Embed config for tenant: {}", tenant_id);

        Ok(())
    }

    /// Update NLQ configuration for a tenant
    pub fn update_nlq_config(&self, tenant_id: &str, config: Option<NLQConfig>) -> TenantResult<()> {
        let mut tenants = self.tenants.write().unwrap_or_else(|p| p.into_inner());

        let tenant = tenants.get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        tenant.nlq_config = config;

        info!("Updated NLQ config for tenant: {}", tenant_id);

        Ok(())
    }

    /// Update Agent configuration for a tenant
    pub fn update_agent_config(&self, tenant_id: &str, config: Option<AgentConfig>) -> TenantResult<()> {
        let mut tenants = self.tenants.write().unwrap_or_else(|p| p.into_inner());

        let tenant = tenants.get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        tenant.agent_config = config;

        info!("Updated Agent config for tenant: {}", tenant_id);

        Ok(())
    }

    /// Enable/disable a tenant
    pub fn set_enabled(&self, tenant_id: &str, enabled: bool) -> TenantResult<()> {
        if tenant_id == "default" {
            return Err(TenantError::PermissionDenied("Cannot disable default tenant".to_string()));
        }

        let mut tenants = self.tenants.write().unwrap_or_else(|p| p.into_inner());

        let tenant = tenants.get_mut(tenant_id)
            .ok_or_else(|| TenantError::NotFound(tenant_id.to_string()))?;

        tenant.enabled = enabled;

        info!("Set tenant {} enabled status to: {}", tenant_id, enabled);

        Ok(())
    }
}

impl Default for TenantManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tenant_manager_creation() {
        let manager = TenantManager::new();
        assert!(manager.is_tenant_enabled("default"));
    }

    #[test]
    fn test_create_tenant() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), None).unwrap();

        let tenant = manager.get_tenant("tenant1").unwrap();
        assert_eq!(tenant.id, "tenant1");
        assert_eq!(tenant.name, "Tenant 1");
        assert!(tenant.enabled);
    }

    #[test]
    fn test_duplicate_tenant() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), None).unwrap();

        let result = manager.create_tenant("tenant1".to_string(), "Tenant 1 Duplicate".to_string(), None);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::AlreadyExists(_)));
    }

    #[test]
    fn test_delete_tenant() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), None).unwrap();

        manager.delete_tenant("tenant1").unwrap();
        assert!(manager.get_tenant("tenant1").is_err());
    }

    #[test]
    fn memory_lifetime_defaults_to_ninety_days_and_goes_with_the_tenant() {
        let manager = TenantManager::new();
        manager
            .create_tenant("t1".to_string(), "T1".to_string(), None)
            .unwrap();
        assert_eq!(manager.memory_lifetime("t1").retention_days, 90);

        let short = MemoryLifetime {
            retention_days: 7,
            ..MemoryLifetime::default()
        };
        manager.set_memory_lifetime("t1", short).unwrap();
        assert_eq!(manager.memory_lifetime("t1"), short);
        assert!(matches!(
            manager.set_memory_lifetime(
                "t1",
                MemoryLifetime {
                    retention_days: 0,
                    ..short
                }
            ),
            Err(TenantError::InvalidSetting { .. })
        ));
        assert!(matches!(
            manager.set_memory_lifetime("missing", short),
            Err(TenantError::NotFound(_))
        ));

        manager.delete_tenant("t1").unwrap();
        manager
            .create_tenant("t1".to_string(), "T1".to_string(), None)
            .unwrap();
        assert_eq!(manager.memory_lifetime("t1"), MemoryLifetime::default());
    }

    #[test]
    fn test_cannot_delete_default() {
        let manager = TenantManager::new();
        let err = manager
            .delete_tenant("default")
            .expect_err("the default tenant cannot be deleted");

        // `is_err()` alone would pass if the call failed because the tenant did
        // not exist, which is the opposite of what this guards (#1311).
        // The wrong reason is available and plausible: `delete_tenant` returns
        // `NotFound` for a tenant that is absent, and `is_err()` could not tell
        // "you may not delete this" from "there was nothing to delete".
        assert!(
            matches!(err, TenantError::PermissionDenied(_)),
            "refused for the wrong reason: {err:?}"
        );
        assert!(
            err.to_string().to_lowercase().contains("default"),
            "the refusal must name what it protected: {err}"
        );
        assert!(
            manager.get_tenant("default").is_ok(),
            "the default tenant must still be there after a refused delete"
        );
    }

    #[test]
    fn test_quota_enforcement() {
        let manager = TenantManager::new();

        let mut quotas = ResourceQuotas::default();
        quotas.max_nodes = Some(10);

        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), Some(quotas)).unwrap();

        // Should succeed for first 10 nodes
        for _ in 0..10 {
            manager.check_quota("tenant1", "nodes").unwrap();
            manager.increment_usage("tenant1", "nodes", 1).unwrap();
        }

        // 11th should fail
        let result = manager.check_quota("tenant1", "nodes");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::QuotaExceeded { .. }));
    }

    #[test]
    fn test_usage_tracking() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), None).unwrap();

        manager.increment_usage("tenant1", "nodes", 5).unwrap();
        manager.increment_usage("tenant1", "edges", 10).unwrap();

        let usage = manager.get_usage("tenant1").unwrap();
        assert_eq!(usage.node_count, 5);
        assert_eq!(usage.edge_count, 10);

        manager.decrement_usage("tenant1", "nodes", 2).unwrap();
        let usage = manager.get_usage("tenant1").unwrap();
        assert_eq!(usage.node_count, 3);
    }

    #[test]
    fn test_list_tenants() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), None).unwrap();
        manager.create_tenant("tenant2".to_string(), "Tenant 2".to_string(), None).unwrap();

        let tenants = manager.list_tenants();
        assert_eq!(tenants.len(), 3); // default + 2 new
    }

    #[test]
    fn test_disable_tenant() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), None).unwrap();

        manager.set_enabled("tenant1", false).unwrap();
        assert!(!manager.is_tenant_enabled("tenant1"));

        let result = manager.check_quota("tenant1", "nodes");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::PermissionDenied(_)));
    }

    #[test]
    fn test_update_embed_config() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "Tenant 1".to_string(), None).unwrap();

        let embed_config = AutoEmbedConfig {
            provider: LLMProvider::OpenAI,
            embedding_model: "text-embedding-3-small".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: None,
            chunk_size: 512,
            chunk_overlap: 64,
            vector_dimension: 1536,
            embedding_policies: HashMap::from([("Document".to_string(), vec!["content".to_string()])]),
            embedding_property: "embedding".to_string(),
        };

        manager.update_embed_config("tenant1", Some(embed_config)).unwrap();

        let tenant = manager.get_tenant("tenant1").unwrap();
        assert!(tenant.embed_config.is_some());
        let config = tenant.embed_config.unwrap();
        assert_eq!(config.provider, LLMProvider::OpenAI);
        assert_eq!(config.embedding_model, "text-embedding-3-small");
    }

    // ========== Batch 7: Additional Tenant Tests ==========

    #[test]
    fn test_update_nlq_config() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "T1".to_string(), None).unwrap();

        let nlq_config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Ollama,
            model: "llama3".to_string(),
            api_key: None,
            api_base_url: Some("http://localhost:11434".to_string()),
            system_prompt: Some("You are a Cypher expert.".to_string()),
        };

        manager.update_nlq_config("tenant1", Some(nlq_config)).unwrap();

        let tenant = manager.get_tenant("tenant1").unwrap();
        assert!(tenant.nlq_config.is_some());
        let config = tenant.nlq_config.unwrap();
        assert_eq!(config.provider, LLMProvider::Ollama);
        assert_eq!(config.model, "llama3");
    }

    #[test]
    fn test_update_agent_config() {
        let manager = TenantManager::new();
        manager.create_tenant("tenant1".to_string(), "T1".to_string(), None).unwrap();

        let agent_config = AgentConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
            tools: vec![],
            policies: HashMap::new(),
        };

        manager.update_agent_config("tenant1", Some(agent_config)).unwrap();

        let tenant = manager.get_tenant("tenant1").unwrap();
        assert!(tenant.agent_config.is_some());
        assert_eq!(tenant.agent_config.unwrap().provider, LLMProvider::Mock);
    }

    #[test]
    fn test_update_config_nonexistent_tenant() {
        let manager = TenantManager::new();

        let nlq_config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        };

        let result = manager.update_nlq_config("nonexistent", Some(nlq_config));
        assert!(result.is_err());
    }

    // ========== Additional Tenant Coverage Tests ==========

    #[test]
    fn test_resource_quotas_default() {
        let q = ResourceQuotas::default();
        assert_eq!(q.max_nodes, Some(1_000_000));
        assert_eq!(q.max_edges, Some(10_000_000));
        assert_eq!(q.max_memory_bytes, Some(1_073_741_824));
        assert_eq!(q.max_storage_bytes, Some(10_737_418_240));
        assert_eq!(q.max_connections, Some(100));
        assert_eq!(q.max_query_time_ms, None, "the server's timeout governs by default (#2046)");
    }

    #[test]
    fn test_resource_quotas_unlimited() {
        let q = ResourceQuotas::unlimited();
        assert!(q.max_nodes.is_none());
        assert!(q.max_edges.is_none());
        assert!(q.max_memory_bytes.is_none());
        assert!(q.max_storage_bytes.is_none());
        assert!(q.max_connections.is_none());
        assert!(q.max_query_time_ms.is_none());
    }

    #[test]
    fn test_tenant_new() {
        let t = Tenant::new("test_id".to_string(), "Test Name".to_string());
        assert_eq!(t.id, "test_id");
        assert_eq!(t.name, "Test Name");
        assert!(t.enabled);
        assert!(t.embed_config.is_none());
        assert!(t.nlq_config.is_none());
        assert!(t.agent_config.is_none());
        assert!(t.created_at > 0);
    }

    #[test]
    fn test_tenant_with_quotas() {
        let quotas = ResourceQuotas::unlimited();
        let t = Tenant::with_quotas("custom".to_string(), "Custom".to_string(), quotas);
        assert_eq!(t.id, "custom");
        assert!(t.quotas.max_nodes.is_none());
        assert!(t.enabled);
    }

    #[test]
    fn test_tenant_manager_default() {
        let manager = TenantManager::default();
        assert!(manager.is_tenant_enabled("default"));
    }

    #[test]
    fn test_delete_nonexistent_tenant() {
        let manager = TenantManager::new();
        let result = manager.delete_tenant("ghost");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::NotFound(_)));
    }

    #[test]
    fn test_get_nonexistent_tenant() {
        let manager = TenantManager::new();
        let result = manager.get_tenant("ghost");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::NotFound(_)));
    }

    #[test]
    fn test_is_tenant_enabled_nonexistent() {
        let manager = TenantManager::new();
        assert!(!manager.is_tenant_enabled("ghost"));
    }

    #[test]
    fn test_cannot_disable_default_tenant() {
        let manager = TenantManager::new();
        let result = manager.set_enabled("default", false);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::PermissionDenied(_)));
    }

    #[test]
    fn test_set_enabled_nonexistent() {
        let manager = TenantManager::new();
        let result = manager.set_enabled("ghost", true);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::NotFound(_)));
    }

    #[test]
    fn test_set_enabled_reenable() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        manager.set_enabled("t1", false).unwrap();
        assert!(!manager.is_tenant_enabled("t1"));

        manager.set_enabled("t1", true).unwrap();
        assert!(manager.is_tenant_enabled("t1"));
    }

    #[test]
    fn test_update_quotas() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        let new_quotas = ResourceQuotas {
            max_nodes: Some(500),
            max_edges: Some(1000),
            max_memory_bytes: None,
            max_storage_bytes: None,
            max_connections: Some(10),
            max_query_time_ms: Some(5000),
        };

        manager.update_quotas("t1", new_quotas).unwrap();

        let tenant = manager.get_tenant("t1").unwrap();
        assert_eq!(tenant.quotas.max_nodes, Some(500));
        assert_eq!(tenant.quotas.max_edges, Some(1000));
        assert!(tenant.quotas.max_memory_bytes.is_none());
    }

    #[test]
    fn test_update_quotas_nonexistent() {
        let manager = TenantManager::new();
        let result = manager.update_quotas("ghost", ResourceQuotas::unlimited());
        assert!(result.is_err());
    }

    #[test]
    fn test_check_quota_disabled_tenant() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();
        manager.set_enabled("t1", false).unwrap();

        let result = manager.check_quota("t1", "nodes");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), TenantError::PermissionDenied(_)));
    }

    #[test]
    fn test_check_quota_nonexistent_tenant() {
        let manager = TenantManager::new();
        let result = manager.check_quota("ghost", "nodes");
        assert!(result.is_err());
    }

    #[test]
    fn test_quota_enforcement_edges() {
        let manager = TenantManager::new();
        let quotas = ResourceQuotas {
            max_nodes: None,
            max_edges: Some(5),
            max_memory_bytes: None,
            max_storage_bytes: None,
            max_connections: None,
            max_query_time_ms: None,
        };
        manager.create_tenant("t1".to_string(), "T1".to_string(), Some(quotas)).unwrap();

        for _ in 0..5 {
            manager.check_quota("t1", "edges").unwrap();
            manager.increment_usage("t1", "edges", 1).unwrap();
        }

        let err = manager
            .check_quota("t1", "edges")
            .expect_err("the sixth edge is over the quota of five");
        assert!(
            matches!(err, TenantError::QuotaExceeded { .. }),
            "refused for the wrong reason: {err:?}"
        );
        // The resource field is `edges (5/5)`: it names what ran out *and* how
        // much there was. Asserted on both, because the count is the half an
        // operator acts on and nothing else was checking it was there.
        assert!(
            matches!(&err, TenantError::QuotaExceeded { resource, .. }
                     if resource.starts_with("edges")),
            "the refusal must name the resource that ran out: {err:?}"
        );
        assert!(
            err.to_string().contains("5/5"),
            "and the limit they hit, not just that they hit one: {err}"
        );
    }

    #[test]
    fn test_quota_enforcement_memory() {
        let manager = TenantManager::new();
        let quotas = ResourceQuotas {
            max_nodes: None,
            max_edges: None,
            max_memory_bytes: Some(1024),
            max_storage_bytes: None,
            max_connections: None,
            max_query_time_ms: None,
        };
        manager.create_tenant("t1".to_string(), "T1".to_string(), Some(quotas)).unwrap();

        manager.increment_usage("t1", "memory", 1024).unwrap();
        let err = manager
            .check_quota("t1", "memory")
            .expect_err("the quota is exactly used up, so the next request is over");
        assert!(
            matches!(err, TenantError::QuotaExceeded { .. }),
            "refused for the wrong reason: {err:?}"
        );
    }

    #[test]
    fn test_quota_enforcement_connections() {
        let manager = TenantManager::new();
        let quotas = ResourceQuotas {
            max_nodes: None,
            max_edges: None,
            max_memory_bytes: None,
            max_storage_bytes: None,
            max_connections: Some(2),
            max_query_time_ms: None,
        };
        manager.create_tenant("t1".to_string(), "T1".to_string(), Some(quotas)).unwrap();

        manager.increment_usage("t1", "connections", 1).unwrap();
        manager
            .check_quota("t1", "connections")
            .expect("one of two connections in use is under the quota");

        manager.increment_usage("t1", "connections", 1).unwrap();
        // Was `assert!(result.is_err())` alone (#1311). The error names the
        // tenant, the resource and the count, and that is the whole of what a
        // caller of this API is told.
        let err = manager
            .check_quota("t1", "connections")
            .expect_err("the third connection is over the quota of two");
        match &err {
            TenantError::QuotaExceeded { tenant, resource } => {
                assert_eq!(tenant, "t1");
                assert_eq!(resource, "connections (2/2)");
            }
            other => panic!("refused for the wrong reason: {other:?}"),
        }
        assert_eq!(
            err.to_string(),
            "Quota exceeded for tenant t1: connections (2/2)"
        );

        // Closing one frees the slot again: the refusal is the count, not a
        // latch.
        manager.decrement_usage("t1", "connections", 1).unwrap();
        manager
            .check_quota("t1", "connections")
            .expect("back under the quota after a connection closes");
    }

    #[test]
    fn test_quota_unlimited_allows_everything() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), Some(ResourceQuotas::unlimited())).unwrap();

        manager.increment_usage("t1", "nodes", 999_999).unwrap();
        assert!(manager.check_quota("t1", "nodes").is_ok());

        manager.increment_usage("t1", "edges", 999_999).unwrap();
        assert!(manager.check_quota("t1", "edges").is_ok());
    }

    #[test]
    fn test_increment_usage_unknown_resource() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();
        // Unknown resource should not panic, just be a no-op
        manager.increment_usage("t1", "unknown_resource", 100).unwrap();
    }

    #[test]
    fn test_decrement_usage_unknown_resource() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();
        manager.decrement_usage("t1", "unknown_resource", 100).unwrap();
    }

    #[test]
    fn test_increment_usage_nonexistent_tenant() {
        let manager = TenantManager::new();
        let result = manager.increment_usage("ghost", "nodes", 1);
        assert!(result.is_err());
    }

    #[test]
    fn test_decrement_usage_nonexistent_tenant() {
        let manager = TenantManager::new();
        let result = manager.decrement_usage("ghost", "nodes", 1);
        assert!(result.is_err());
    }

    #[test]
    fn test_decrement_usage_saturating() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        manager.increment_usage("t1", "nodes", 3).unwrap();
        // Decrement more than the current count: should saturate to 0
        manager.decrement_usage("t1", "nodes", 100).unwrap();

        let usage = manager.get_usage("t1").unwrap();
        assert_eq!(usage.node_count, 0);
    }

    #[test]
    fn test_decrement_all_resource_types() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        manager.increment_usage("t1", "nodes", 10).unwrap();
        manager.increment_usage("t1", "edges", 20).unwrap();
        manager.increment_usage("t1", "memory", 1000).unwrap();
        manager.increment_usage("t1", "storage", 2000).unwrap();
        manager.increment_usage("t1", "connections", 5).unwrap();

        manager.decrement_usage("t1", "nodes", 3).unwrap();
        manager.decrement_usage("t1", "edges", 5).unwrap();
        manager.decrement_usage("t1", "memory", 200).unwrap();
        manager.decrement_usage("t1", "storage", 500).unwrap();
        manager.decrement_usage("t1", "connections", 2).unwrap();

        let usage = manager.get_usage("t1").unwrap();
        assert_eq!(usage.node_count, 7);
        assert_eq!(usage.edge_count, 15);
        assert_eq!(usage.memory_bytes, 800);
        assert_eq!(usage.storage_bytes, 1500);
        assert_eq!(usage.active_connections, 3);
    }

    #[test]
    fn test_get_usage_nonexistent_tenant() {
        let manager = TenantManager::new();
        let result = manager.get_usage("ghost");
        assert!(result.is_err());
    }

    #[test]
    fn test_get_usage_default_tenant() {
        let manager = TenantManager::new();
        let usage = manager.get_usage("default").unwrap();
        assert_eq!(usage.node_count, 0);
        assert_eq!(usage.edge_count, 0);
        assert_eq!(usage.memory_bytes, 0);
        assert_eq!(usage.storage_bytes, 0);
        assert_eq!(usage.active_connections, 0);
    }

    #[test]
    fn test_update_embed_config_nonexistent() {
        let manager = TenantManager::new();
        let config = AutoEmbedConfig {
            provider: LLMProvider::OpenAI,
            embedding_model: "text-embedding-3-small".to_string(),
            api_key: None,
            api_base_url: None,
            chunk_size: 256,
            chunk_overlap: 32,
            vector_dimension: 1536,
            embedding_policies: HashMap::new(),
            embedding_property: "embedding".to_string(),
        };
        let result = manager.update_embed_config("ghost", Some(config));
        assert!(result.is_err());
    }

    #[test]
    fn test_update_agent_config_nonexistent() {
        let manager = TenantManager::new();
        let result = manager.update_agent_config("ghost", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_clear_embed_config() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        let config = AutoEmbedConfig {
            provider: LLMProvider::OpenAI,
            embedding_model: "test".to_string(),
            api_key: None,
            api_base_url: None,
            chunk_size: 256,
            chunk_overlap: 32,
            vector_dimension: 768,
            embedding_policies: HashMap::new(),
            embedding_property: "embedding".to_string(),
        };
        manager.update_embed_config("t1", Some(config)).unwrap();
        assert!(manager.get_tenant("t1").unwrap().embed_config.is_some());

        // Clear it
        manager.update_embed_config("t1", None).unwrap();
        assert!(manager.get_tenant("t1").unwrap().embed_config.is_none());
    }

    #[test]
    fn test_clear_nlq_config() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        };
        manager.update_nlq_config("t1", Some(config)).unwrap();
        assert!(manager.get_tenant("t1").unwrap().nlq_config.is_some());

        manager.update_nlq_config("t1", None).unwrap();
        assert!(manager.get_tenant("t1").unwrap().nlq_config.is_none());
    }

    #[test]
    fn test_clear_agent_config() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        let config = AgentConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
            tools: vec![],
            policies: HashMap::new(),
        };
        manager.update_agent_config("t1", Some(config)).unwrap();
        assert!(manager.get_tenant("t1").unwrap().agent_config.is_some());

        manager.update_agent_config("t1", None).unwrap();
        assert!(manager.get_tenant("t1").unwrap().agent_config.is_none());
    }

    #[test]
    fn test_llm_provider_variants() {
        // Ensure all LLMProvider variants are distinct
        let providers = vec![
            LLMProvider::OpenAI,
            LLMProvider::Ollama,
            LLMProvider::Gemini,
            LLMProvider::AzureOpenAI,
            LLMProvider::Anthropic,
            LLMProvider::ClaudeCode,
            LLMProvider::Mock,
        ];
        for (i, p1) in providers.iter().enumerate() {
            for (j, p2) in providers.iter().enumerate() {
                if i == j {
                    assert_eq!(p1, p2);
                } else {
                    assert_ne!(p1, p2);
                }
            }
        }
    }

    #[test]
    fn test_resource_quotas_serialization() {
        let quotas = ResourceQuotas {
            max_nodes: Some(500),
            max_edges: Some(1000),
            max_memory_bytes: None,
            max_storage_bytes: None,
            max_connections: Some(10),
            max_query_time_ms: Some(30_000),
        };
        let json = serde_json::to_string(&quotas).unwrap();
        let deserialized: ResourceQuotas = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.max_nodes, Some(500));
        assert_eq!(deserialized.max_edges, Some(1000));
        assert!(deserialized.max_memory_bytes.is_none());
        assert_eq!(deserialized.max_connections, Some(10));
    }

    #[test]
    fn test_nlq_config_serialization() {
        let config = NLQConfig {
            enabled: true,
            provider: LLMProvider::Gemini,
            model: "gemini-pro".to_string(),
            api_key: Some("key123".to_string()),
            api_base_url: None,
            system_prompt: Some("You are a graph expert.".to_string()),
        };
        let json = serde_json::to_string(&config).unwrap();
        let deserialized: NLQConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.provider, LLMProvider::Gemini);
        assert_eq!(deserialized.model, "gemini-pro");
        assert_eq!(deserialized.api_key, Some("key123".to_string()));
    }

    #[test]
    fn test_auto_embed_config_serialization() {
        let config = AutoEmbedConfig {
            provider: LLMProvider::OpenAI,
            embedding_model: "text-embedding-3-small".to_string(),
            api_key: Some("sk-test".to_string()),
            api_base_url: None,
            chunk_size: 512,
            chunk_overlap: 64,
            vector_dimension: 1536,
            embedding_policies: HashMap::from([
                ("Document".to_string(), vec!["content".to_string(), "title".to_string()]),
            ]),
            embedding_property: "embedding".to_string(),
        };
        let json = serde_json::to_string(&config).unwrap();
        let deserialized: AutoEmbedConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.chunk_size, 512);
        assert_eq!(deserialized.vector_dimension, 1536);
        assert_eq!(deserialized.embedding_policies.len(), 1);
    }

    #[test]
    fn test_agent_config_serialization() {
        let config = AgentConfig {
            enabled: true,
            provider: LLMProvider::Anthropic,
            model: "claude-3-opus".to_string(),
            api_key: Some("sk-ant-test".to_string()),
            api_base_url: None,
            system_prompt: Some("You are an agent.".to_string()),
            tools: vec![
                ToolConfig {
                    name: "search".to_string(),
                    description: "Search the graph".to_string(),
                    parameters: serde_json::json!({"query": "string"}),
                    enabled: true,
                },
            ],
            policies: HashMap::from([
                ("Person".to_string(), "Enrich person data".to_string()),
            ]),
        };
        let json = serde_json::to_string(&config).unwrap();
        let deserialized: AgentConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.provider, LLMProvider::Anthropic);
        assert_eq!(deserialized.tools.len(), 1);
        assert_eq!(deserialized.tools[0].name, "search");
        assert!(deserialized.tools[0].enabled);
        assert_eq!(deserialized.policies.len(), 1);
    }

    #[test]
    fn test_tool_config_serialization() {
        let tool = ToolConfig {
            name: "query".to_string(),
            description: "Execute a Cypher query".to_string(),
            parameters: serde_json::json!({"cypher": "string", "readonly": "boolean"}),
            enabled: false,
        };
        let json = serde_json::to_string(&tool).unwrap();
        let deserialized: ToolConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.name, "query");
        assert!(!deserialized.enabled);
    }

    #[test]
    fn test_tenant_serialization() {
        let tenant = Tenant::new("t1".to_string(), "Tenant 1".to_string());
        let json = serde_json::to_string(&tenant).unwrap();
        let deserialized: Tenant = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.id, "t1");
        assert_eq!(deserialized.name, "Tenant 1");
        assert!(deserialized.enabled);
    }

    #[test]
    fn test_check_quota_unknown_resource_passes() {
        let manager = TenantManager::new();
        // Unknown resource type should pass quota check (no limits defined)
        let result = manager.check_quota("default", "something_random");
        assert!(result.is_ok());
    }

    #[test]
    fn test_increment_storage_usage() {
        let manager = TenantManager::new();
        manager.create_tenant("t1".to_string(), "T1".to_string(), None).unwrap();

        manager.increment_usage("t1", "storage", 5000).unwrap();
        let usage = manager.get_usage("t1").unwrap();
        assert_eq!(usage.storage_bytes, 5000);
    }

    #[test]
    fn test_resource_usage_default() {
        let usage = ResourceUsage::default();
        assert_eq!(usage.node_count, 0);
        assert_eq!(usage.edge_count, 0);
        assert_eq!(usage.memory_bytes, 0);
        assert_eq!(usage.storage_bytes, 0);
        assert_eq!(usage.active_connections, 0);
    }

    #[test]
    fn test_llm_provider_serialization_roundtrip() {
        let providers = vec![
            LLMProvider::OpenAI,
            LLMProvider::Ollama,
            LLMProvider::Gemini,
            LLMProvider::AzureOpenAI,
            LLMProvider::Anthropic,
            LLMProvider::ClaudeCode,
            LLMProvider::Mock,
        ];
        for provider in providers {
            let json = serde_json::to_string(&provider).unwrap();
            let deserialized: LLMProvider = serde_json::from_str(&json).unwrap();
            assert_eq!(provider, deserialized);
        }
    }

    // ========== Additional Tenant Coverage Tests ==========

    #[test]
    fn test_tenant_error_display_messages() {
        let e1 = TenantError::AlreadyExists("t1".to_string());
        assert!(format!("{}", e1).contains("already exists"));
        assert!(format!("{}", e1).contains("t1"));

        let e2 = TenantError::NotFound("t2".to_string());
        assert!(format!("{}", e2).contains("not found"));
        assert!(format!("{}", e2).contains("t2"));

        let e3 = TenantError::QuotaExceeded {
            tenant: "t3".to_string(),
            resource: "nodes (100/100)".to_string(),
        };
        assert!(format!("{}", e3).contains("Quota exceeded"));
        assert!(format!("{}", e3).contains("t3"));

        let e4 = TenantError::PermissionDenied("t4".to_string());
        assert!(format!("{}", e4).contains("Permission denied"));
    }

    #[test]
    fn test_auto_embed_config_construction() {
        let mut policies = HashMap::new();
        policies.insert("Article".to_string(), vec!["title".to_string(), "body".to_string()]);
        policies.insert("Comment".to_string(), vec!["text".to_string()]);

        let config = AutoEmbedConfig {
            provider: LLMProvider::Ollama,
            embedding_model: "nomic-embed-text".to_string(),
            api_key: None,
            api_base_url: Some("http://localhost:11434".to_string()),
            chunk_size: 1024,
            chunk_overlap: 128,
            vector_dimension: 768,
            embedding_policies: policies,
            embedding_property: "embedding".to_string(),
        };

        assert_eq!(config.provider, LLMProvider::Ollama);
        assert_eq!(config.chunk_size, 1024);
        assert_eq!(config.chunk_overlap, 128);
        assert_eq!(config.vector_dimension, 768);
        assert_eq!(config.embedding_policies.len(), 2);
        assert!(config.api_key.is_none());
        assert!(config.api_base_url.is_some());
    }

    #[test]
    fn test_nlq_config_construction() {
        let config = NLQConfig {
            enabled: false,
            provider: LLMProvider::AzureOpenAI,
            model: "gpt-4".to_string(),
            api_key: Some("azure-key".to_string()),
            api_base_url: Some("https://my-endpoint.openai.azure.com".to_string()),
            system_prompt: None,
        };

        assert!(!config.enabled);
        assert_eq!(config.provider, LLMProvider::AzureOpenAI);
        assert!(config.api_key.is_some());
        assert!(config.api_base_url.is_some());
        assert!(config.system_prompt.is_none());
    }

    #[test]
    fn test_agent_config_with_tools_and_policies() {
        let tool1 = ToolConfig {
            name: "cypher_query".to_string(),
            description: "Execute a Cypher query on the graph".to_string(),
            parameters: serde_json::json!({"query": {"type": "string"}, "readonly": {"type": "boolean"}}),
            enabled: true,
        };
        let tool2 = ToolConfig {
            name: "vector_search".to_string(),
            description: "Search vectors".to_string(),
            parameters: serde_json::json!({"query": {"type": "string"}, "k": {"type": "integer"}}),
            enabled: false,
        };

        let mut policies = HashMap::new();
        policies.insert("Person".to_string(), "Enrich person with external data".to_string());
        policies.insert("Company".to_string(), "Validate company info".to_string());

        let config = AgentConfig {
            enabled: true,
            provider: LLMProvider::ClaudeCode,
            model: "claude-3-opus".to_string(),
            api_key: Some("sk-ant-key".to_string()),
            api_base_url: None,
            system_prompt: Some("You are a graph enrichment agent.".to_string()),
            tools: vec![tool1, tool2],
            policies,
        };

        assert!(config.enabled);
        assert_eq!(config.tools.len(), 2);
        assert!(config.tools[0].enabled);
        assert!(!config.tools[1].enabled);
        assert_eq!(config.policies.len(), 2);
    }

    #[test]
    fn test_create_tenant_with_custom_quotas() {
        let manager = TenantManager::new();
        let quotas = ResourceQuotas {
            max_nodes: Some(100),
            max_edges: Some(200),
            max_memory_bytes: Some(1024 * 1024),
            max_storage_bytes: None,
            max_connections: Some(5),
            max_query_time_ms: Some(10_000),
        };

        manager.create_tenant("custom_t".to_string(), "Custom".to_string(), Some(quotas)).unwrap();

        let tenant = manager.get_tenant("custom_t").unwrap();
        assert_eq!(tenant.quotas.max_nodes, Some(100));
        assert_eq!(tenant.quotas.max_edges, Some(200));
        assert!(tenant.quotas.max_storage_bytes.is_none());
    }

    #[test]
    fn test_increment_decrement_all_resources() {
        let manager = TenantManager::new();

        // Increment all resource types
        manager.increment_usage("default", "nodes", 10).unwrap();
        manager.increment_usage("default", "edges", 20).unwrap();
        manager.increment_usage("default", "memory", 1000).unwrap();
        manager.increment_usage("default", "storage", 2000).unwrap();
        manager.increment_usage("default", "connections", 5).unwrap();

        let usage = manager.get_usage("default").unwrap();
        assert_eq!(usage.node_count, 10);
        assert_eq!(usage.edge_count, 20);
        assert_eq!(usage.memory_bytes, 1000);
        assert_eq!(usage.storage_bytes, 2000);
        assert_eq!(usage.active_connections, 5);

        // Decrement all
        manager.decrement_usage("default", "nodes", 3).unwrap();
        manager.decrement_usage("default", "edges", 5).unwrap();
        manager.decrement_usage("default", "memory", 200).unwrap();
        manager.decrement_usage("default", "storage", 500).unwrap();
        manager.decrement_usage("default", "connections", 2).unwrap();

        let usage = manager.get_usage("default").unwrap();
        assert_eq!(usage.node_count, 7);
        assert_eq!(usage.edge_count, 15);
        assert_eq!(usage.memory_bytes, 800);
        assert_eq!(usage.storage_bytes, 1500);
        assert_eq!(usage.active_connections, 3);
    }

    #[test]
    fn test_tenant_serialization_with_configs() {
        let mut tenant = Tenant::new("full".to_string(), "Full Tenant".to_string());
        tenant.embed_config = Some(AutoEmbedConfig {
            provider: LLMProvider::OpenAI,
            embedding_model: "text-embedding-3-small".to_string(),
            api_key: None,
            api_base_url: None,
            chunk_size: 256,
            chunk_overlap: 32,
            vector_dimension: 1536,
            embedding_policies: HashMap::new(),
            embedding_property: "embedding".to_string(),
        });
        tenant.nlq_config = Some(NLQConfig {
            enabled: true,
            provider: LLMProvider::Mock,
            model: "mock".to_string(),
            api_key: None,
            api_base_url: None,
            system_prompt: None,
        });

        let json = serde_json::to_string(&tenant).unwrap();
        let deserialized: Tenant = serde_json::from_str(&json).unwrap();
        assert!(deserialized.embed_config.is_some());
        assert!(deserialized.nlq_config.is_some());
        assert_eq!(deserialized.id, "full");
    }

    #[test]
    fn test_resource_quotas_clone() {
        let quotas = ResourceQuotas {
            max_nodes: Some(42),
            max_edges: Some(84),
            max_memory_bytes: None,
            max_storage_bytes: None,
            max_connections: Some(10),
            max_query_time_ms: Some(5000),
        };

        let cloned = quotas.clone();
        assert_eq!(cloned.max_nodes, Some(42));
        assert_eq!(cloned.max_edges, Some(84));
        assert_eq!(cloned.max_connections, Some(10));
    }

    #[test]
    fn test_check_quota_storage_type_passes() {
        // Storage quota type is not explicitly enforced in check_quota match arms
        let manager = TenantManager::new();
        let result = manager.check_quota("default", "storage");
        assert!(result.is_ok());
    }

    #[test]
    fn memory_and_connection_quotas_are_enforced() {
        let manager = TenantManager::new();
        let quotas = ResourceQuotas {
            max_memory_bytes: Some(100),
            max_connections: Some(2),
            ..ResourceQuotas::unlimited()
        };
        manager.update_quotas("default", quotas).unwrap();
        assert!(manager.check_quota("default", "memory").is_ok());
        assert!(manager.check_quota("default", "connections").is_ok());
        manager.set_usage("default", "memory", 100).unwrap();
        manager.set_usage("default", "connections", 2).unwrap();
        match manager.check_quota("default", "memory") {
            Err(TenantError::QuotaExceeded { tenant, resource }) => {
                assert_eq!(tenant, "default");
                assert_eq!(resource, "memory (100/100)");
            }
            other => panic!("expected a memory quota error, got {other:?}"),
        }
        let err = manager.check_quota("default", "connections").unwrap_err();
        assert!(err.to_string().contains("connections (2/2)"), "{err}");
        // An unknown resource has no quota.
        assert!(manager.check_quota("default", "bandwidth").is_ok());
    }

    #[test]
    fn set_usage_covers_every_resource_and_ignores_unknown_ones() {
        let manager = TenantManager::new();
        manager.set_usage("default", "storage", 7).unwrap();
        manager.set_usage("default", "memory", 8).unwrap();
        manager.set_usage("default", "connections", 9).unwrap();
        manager.set_usage("default", "bogus", 10).unwrap();
        let usage = manager.get_usage("default").unwrap();
        assert_eq!(usage.storage_bytes, 7);
        assert_eq!(usage.memory_bytes, 8);
        assert_eq!(usage.active_connections, 9);
        assert!(matches!(
            manager.set_usage("nobody", "nodes", 1),
            Err(TenantError::NotFound(_))
        ));
    }

    #[test]
    fn provider_names_parse_and_unknown_or_empty_ones_are_refused() {
        for (name, want) in [
            ("openai", LLMProvider::OpenAI),
            ("Ollama", LLMProvider::Ollama),
            ("gemini", LLMProvider::Gemini),
            ("azure", LLMProvider::AzureOpenAI),
            ("AzureOpenAI", LLMProvider::AzureOpenAI),
            ("anthropic", LLMProvider::Anthropic),
            (" claudecode ", LLMProvider::ClaudeCode),
            ("mock", LLMProvider::Mock),
        ] {
            assert_eq!(LLMProvider::parse(name), Ok(want), "{name}");
        }
        let empty = LLMProvider::parse_named("EMBED_PROVIDER", "  ").unwrap_err();
        assert!(empty.starts_with("EMBED_PROVIDER is not set"), "{empty}");
        let typo = LLMProvider::parse("OpenAi-typo").unwrap_err();
        assert!(
            typo.contains("unknown NLQ_PROVIDER \"OpenAi-typo\""),
            "{typo}"
        );
    }

    #[test]
    fn embed_config_defaults_its_target_property_and_validates_dimensions() {
        let cfg: AutoEmbedConfig = serde_json::from_value(serde_json::json!({
            "provider": "Mock",
            "embedding_model": "custom-model",
            "api_key": null,
            "api_base_url": null,
            "chunk_size": 10,
            "chunk_overlap": 0,
            "vector_dimension": 0,
            "embedding_policies": {}
        }))
        .unwrap();
        assert_eq!(cfg.embedding_property, "embedding");
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("greater than zero"), "{err}");

        let mismatch = AutoEmbedConfig {
            embedding_model: "text-embedding-3-small".into(),
            vector_dimension: 64,
            ..cfg.clone()
        };
        let err = mismatch.validate().unwrap_err();
        assert!(
            err.to_string()
                .contains("produces 1536-dimensional vectors"),
            "{err}"
        );
        let manager = TenantManager::new();
        assert!(matches!(
            manager.update_embed_config("default", Some(mismatch)),
            Err(TenantError::InvalidEmbedConfig(_))
        ));
        let unknown_model = AutoEmbedConfig {
            vector_dimension: 5,
            ..cfg
        };
        assert!(
            unknown_model.validate().is_ok(),
            "an unrecognised model is not rejected"
        );
    }
}
