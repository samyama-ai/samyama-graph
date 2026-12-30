//! `SamyamaEnv`: a deterministic, verifiably scored environment over a pinned
//! `.sgsnap`, for agent evaluation and reinforcement learning with verifiable
//! rewards (#2095; AI-18, EVAL-05).
//!
//! An episode is: `reset` hands the agent a task and a fresh copy of the graph,
//! `step` runs one action (a Cypher statement, or the final answer), and the
//! answer is scored by `verify` with an exact reward in `[0, 1]`.
//!
//! ```no_run
//! use samyama_sdk::env::{Action, SamyamaEnv};
//!
//! let mut env = SamyamaEnv::open("cricket.sgsnap", "tasks.jsonl", 42).unwrap();
//! let first = env.reset(None).unwrap();
//! println!("{}", first.prompt);
//! let out = env.step(Action::Query("MATCH (p:Player) RETURN p.name LIMIT 3".into())).unwrap();
//! let done = env.step(Action::Answer(vec!["V Kohli".into()])).unwrap();
//! println!("reward {}", done.reward);
//! ```
//!
//! # What makes the reward trustworthy
//!
//! - **The answer key never reaches the agent's graph.** A read task's gold
//!   answer comes from an oracle query run once, at construction, against a
//!   separate copy of the snapshot the agent never touches. Writing to its own
//!   graph cannot change what it is scored against (KG-15).
//! - **Episodes do not leak into each other.** `reset` puts the graph back
//!   whenever the previous episode changed it, so a write in one episode is
//!   gone in the next. See "How reset undoes an episode" below.
//! - **Same seed, same run.** Which task `reset(None)` picks is drawn from the
//!   seed, the engine's answers do not depend on hash order (#1509), and the
//!   reward is computed from values alone. Timings are reported in `info` and
//!   never feed the reward.
//!
//! # Tasks file
//!
//! One JSON object per line. A task has an `answer`, `postconditions`, or both:
//!
//! ```text
//! {"id": "q1", "prompt": "Who does Alice know?",
//!  "answer": {"oracle": "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name"}}
//! {"id": "q2", "prompt": "Name two founders.", "answer": {"values": ["Ada", "Alan"]}}
//! {"id": "w1", "prompt": "Mark Bob inactive.",
//!  "postconditions": [{"query": "MATCH (p:Person {name: 'Bob'}) RETURN p.active",
//!                      "expect": [[false]]}]}
//! ```
//!
//! - `answer.oracle` is a query whose **first column** is the answer set; an
//!   `answer.values` list states it directly. The prediction is scored by F1
//!   against that set: partial credit, and a wrong extra value costs as much
//!   as a missing one.
//! - `postconditions` are checked against the agent's graph when the episode
//!   ends; each one's rows must equal `expect`, in any order. The reward is the
//!   fraction that hold.
//! - `"cite": true` asks the agent to say which node each value came from
//!   (AI-08). The oracle's **second column** is then that node's id
//!   (`RETURN p.name, id(p)`). The agent answers with `cited_answer`, a list of
//!   `{"value": …, "node": id}`, and a citation holds when the oracle found
//!   that value on that node. Citation precision (the fraction that hold, 0
//!   for an answer that cites nothing) becomes part of the reward. Citations
//!   are checked against the pristine copy, like the answer.
//! - The reward is the mean of what the task asks for: answer F1, citation
//!   precision, the fraction of postconditions that hold.
//! - `max_steps` (optional) overrides the environment's limit for that task.
//!
//! # What the agent sees
//!
//! - **At `reset`:** the task's prompt and the schema as
//!   `CALL db.schema.forLLM` describes it (AI-05): labels largest first, with
//!   counts, property types, null fractions and sample values, cut to a token
//!   budget (default 2000, [`SamyamaEnv::with_schema_budget`]).
//!   `schema_complete` is false when the budget cut it.
//! - **After a statement:** its rows, or the engine's error (AI-06). The
//!   error starts with a stable code, which `code` carries separately, points
//!   a caret at the place in the statement, and suggests the name the agent
//!   probably meant (`Did you mean `tolower()`?`).
//! - **In `info` (AI-15):** each step's latency, and the tokens it added to
//!   the agent's context, estimated at four bytes a token as the engine
//!   estimates the schema, with the episode's running total from the schema
//!   on. Nothing in `info` feeds the reward.
//!
//! # Recording and replaying
//!
//! [`SamyamaEnv::record`] gives the current episode as a [`TraceEpisode`]: its
//! task, its actions, its reward once it has ended, and the SHA-256 of the
//! snapshot file. Written one per line, those make a trace file, and
//! `samyama-cli eval-replay` (or [`SamyamaEnv::replay`]) runs each episode again
//! and checks that it earns the same reward. A trace names its tasks, so a
//! replay does not depend on the seed. It does depend on the snapshot **file**:
//! two exports of the same graph are not byte-identical, so replay against the
//! file the episodes ran on.
//!
//! # How reset undoes an episode
//!
//! The environment pins an MVCC checkpoint (#2093) on the freshly imported
//! snapshot. After an episode that wrote, `reset` calls `rollback_to` on it,
//! which visits only what the episode touched: O(mutations), not O(graph).
//! It then checks the store's catalog against the snapshot's, which costs
//! O(labels + relationship types + indexes + constraints), and hands out the
//! schema text computed once at construction.
//!
//! A rollback undoes data: nodes, relationships, labels and properties. It
//! does not undo everything, so `reset` re-imports the snapshot instead, as it
//! did before rollback existed, when:
//!
//! - a statement in the episode changed the schema (an index, a constraint, a
//!   graph projection) or called a procedure that writes;
//! - the rollback was refused or reported a failure;
//! - the catalog differs afterwards. A label or relationship type the episode
//!   **introduced** is left in the catalog with nothing in it, where
//!   `CALL db.labels()` would show it to the next episode.
//!
//! [`SamyamaEnv::rollbacks`] and [`SamyamaEnv::restores`] count the two.
//! Episodes that only read do neither.
//!
//! One thing a rollback does not rewind: node and relationship ids are never
//! reused, so a node an episode creates gets a higher id after earlier
//! episodes have created and rolled back theirs. The graph each episode starts
//! from is the snapshot's, ids included; only the ids of what the episode
//! creates depend on the episodes before it. A reward does not, unless a task
//! scores `id()` of a node the agent created.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::time::{Duration, Instant};

use samyama::graph::GraphStore;
use samyama::query::QueryEngine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::embedded::record_batch_to_query_result;

/// The default per-turn time budget for one statement (PERF-19).
pub const DEFAULT_TURN_TIMEOUT: Duration = Duration::from_millis(500);
/// The default number of actions an episode may take before it is truncated.
pub const DEFAULT_MAX_STEPS: usize = 20;
/// The default token budget for the schema `reset` hands out (AI-05): the
/// engine's own default for `db.schema.forLLM`.
pub const DEFAULT_SCHEMA_BUDGET: usize = 2000;
/// Below this the engine refuses to describe a schema at all.
pub const MIN_SCHEMA_BUDGET: usize = 50;

/// One task, as written in the tasks file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Task {
    pub id: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<AnswerKey>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub postconditions: Vec<Postcondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_steps: Option<usize>,
    /// The answer must cite, for each value, the node it came from (AI-08).
    /// The oracle's second column is then that node's id, and citation
    /// precision is part of the reward.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cite: bool,
}

/// Where a read task's correct answer comes from.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum AnswerKey {
    /// A query run against the pristine snapshot; its first column is the answer.
    Oracle(String),
    /// The answer, stated directly.
    Values(Vec<Value>),
}

/// A check on the agent's graph at the end of a write task.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Postcondition {
    pub query: String,
    pub expect: Vec<Vec<Value>>,
}

/// What the agent does in one step.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Run one Cypher statement against the agent's graph.
    Query(String),
    /// End the episode with this answer; it is scored at once.
    Answer(Vec<Value>),
    /// End the episode with an answer that names, for each value, the node it
    /// came from (AI-08). Scored like `Answer` on the values, and on a task
    /// with `cite` also on whether each citation holds.
    CitedAnswer(Vec<Citation>),
}

/// One answer value and the node the agent says it came from.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Citation {
    pub value: Value,
    /// The node's id, as `id(n)` returns it.
    pub node: u64,
}

/// What `reset` hands the agent.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct TaskObservation {
    pub task_id: String,
    pub prompt: String,
    /// The graph's schema as `CALL db.schema.forLLM(budget)` gives it (AI-05):
    /// largest labels first, with counts, property distributions and sample
    /// values, cut to the token budget.
    pub schema: String,
    /// The schema's size, estimated at four bytes a token as the engine does.
    pub schema_tokens: usize,
    /// False when the budget cut the schema short; the text then says what
    /// was left out.
    pub schema_complete: bool,
}

/// What one step shows the agent.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Observation {
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
    },
    /// The statement failed, or ran out of its time budget. The graph is as it
    /// was before the statement: writes are applied atomically or not at all.
    ///
    /// `message` is the engine's own, which is written to be repaired from
    /// (AI-06): it names what is wrong, points a caret at the place in the
    /// statement when it can, and suggests the label, property or function
    /// the agent probably meant. `code` is the stable error code it starts
    /// with (`Samyama.ClientError.Statement.SyntaxError`, …), for an agent or
    /// a harness to branch on.
    Error {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        code: Option<String>,
    },
    /// The episode has ended.
    Done,
}

/// What `step` returns, in the shape RL rollout workers expect
/// (`obs, reward, terminated, truncated, info`).
#[derive(Debug, Clone, Serialize)]
pub struct StepResult {
    pub observation: Observation,
    /// Zero until the episode ends; then the episode's score.
    pub reward: f64,
    /// The agent answered.
    pub terminated: bool,
    /// The step limit was reached without an answer.
    pub truncated: bool,
    pub info: StepInfo,
}

/// Telemetry for one step (AI-15). Never part of the reward.
#[derive(Debug, Clone, Serialize)]
pub struct StepInfo {
    /// 1 for the first action of an episode.
    pub step: usize,
    pub latency_ms: f64,
    pub rows: usize,
    /// The statement changed the graph.
    pub wrote: bool,
    /// The observation's size, estimated at four bytes a token (AI-15): what
    /// this step would add to an agent's context.
    pub observation_tokens: usize,
    /// The same, summed over the episode so far, the schema included.
    pub episode_tokens: usize,
    /// The full score, on the step that ends the episode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<Score>,
}

/// How an answer's citations held (AI-08).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct CitationScore {
    /// Valid citations over citations given; 0 when none were given.
    pub precision: f64,
    pub given: usize,
    pub valid: usize,
    /// The citations that do not hold: the node is not where the oracle
    /// found that value.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub invalid: Vec<Citation>,
}

/// A scored answer.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Score {
    /// In `[0, 1]`.
    pub reward: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer: Option<AnswerScore>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub postconditions: Vec<PostconditionResult>,
    /// How the answer's citations held, on a task with `cite`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub citations: Option<CitationScore>,
}

impl Score {
    /// This score as the outcome of one agent run, for the teleprompter
    /// (#2131): the run's telemetry, found by `question_id` and `trace_id`
    /// (`PlanExecutor::execute_traced`), gets this reward on the calls the
    /// answer used. Write it with `PlanExecutor::record_outcome` or
    /// `CALL agent.optimizer.record_outcome`.
    pub fn outcome(
        &self,
        question_id: impl Into<String>,
        trace_id: impl Into<String>,
        used_slots: Option<Vec<usize>>,
    ) -> samyama::agent::optimizer::Outcome {
        samyama::agent::optimizer::Outcome::verified(question_id, trace_id, self.reward, used_slots)
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct AnswerScore {
    pub precision: f64,
    pub recall: f64,
    pub f1: f64,
    pub expected: usize,
    pub predicted: usize,
    pub correct: usize,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct PostconditionResult {
    pub query: String,
    pub held: bool,
    /// Why it did not hold, when it did not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// One recorded episode: a line of a trace file (`SamyamaEnv::record`,
/// `samyama-cli eval-replay`).
///
/// ```text
/// {"task_id": "q1", "actions": [{"query": "MATCH (p:Person) RETURN p.name"},
///                               {"answer": ["Alice"]}],
///  "reward": 1.0, "snapshot_sha256": "9f2c…"}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TraceEpisode {
    pub task_id: String,
    pub actions: Vec<Action>,
    /// The reward the episode earned when it was recorded; absent for one
    /// that had not ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reward: Option<f64>,
    /// The snapshot it ran on. A replay against another snapshot is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_sha256: Option<String>,
}

/// What replaying a [`TraceEpisode`] gave.
#[derive(Debug, Clone, Serialize)]
pub struct Replayed {
    pub task_id: String,
    pub steps: usize,
    /// The actions ended the episode, by an answer or by its step limit.
    pub finished: bool,
    /// The episode's reward; `None` when the actions did not end it.
    pub reward: Option<f64>,
    /// The full score, when the episode ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<Score>,
}

/// Parse a trace file: one [`TraceEpisode`] per line; blank lines and lines
/// starting with `#` are skipped. Returns each episode with its line number,
/// or the first line that is not one, as `trace line N: ...`.
pub fn parse_trace(text: &str) -> Result<Vec<(usize, TraceEpisode)>, String> {
    text.lines()
        .enumerate()
        .filter(|(_, l)| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
        .map(|(i, l)| {
            serde_json::from_str(l)
                .map(|e| (i + 1, e))
                .map_err(|e| format!("trace line {}: {e}", i + 1))
        })
        .collect()
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

/// Everything that can go wrong outside an episode's own actions. An action
/// that fails is an [`Observation::Error`], not one of these.
#[derive(Debug, thiserror::Error)]
pub enum EnvError {
    #[error("could not read {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
    #[error("the snapshot does not import: {0}")]
    Snapshot(String),
    #[error("tasks file line {line}: {message}")]
    TaskLine { line: usize, message: String },
    #[error("task `{task}`: {message}")]
    Task { task: String, message: String },
    #[error("no task `{0}`")]
    UnknownTask(String),
    #[error("{0}")]
    State(&'static str),
}

/// The environment. See the module documentation.
pub struct SamyamaEnv {
    snapshot: Vec<u8>,
    snapshot_sha256: String,
    tasks: Vec<Task>,
    index: HashMap<String, usize>,
    /// Each task's gold answer set, keyed for comparison, from the pristine copy.
    gold: HashMap<String, BTreeSet<String>>,
    /// For a task with `cite`: each gold value with the node the oracle found
    /// it on, from the pristine copy. A citation holds when it is one of these.
    support: HashMap<String, BTreeSet<(String, u64)>>,
    store: GraphStore,
    engine: QueryEngine,
    /// The checkpoint pinned on the freshly imported snapshot; `reset` rolls
    /// back to it.
    baseline: u64,
    /// The snapshot's catalog (`catalog`), to check a rollback against.
    catalog: String,
    /// The snapshot's schema as `reset` hands it out, computed once.
    schema: Schema,
    schema_budget: usize,
    seed: u64,
    rng: u64,
    turn_timeout: Duration,
    max_steps: usize,
    /// The epoch the store had when it was last restored; a different one
    /// means the episode changed the graph and the next reset must restore it.
    clean_epoch: u64,
    /// Whether a statement since the last reset wrote something a rollback
    /// does not undo (`QueryEngine::statement_writes_beyond_data`).
    needs_restore: bool,
    restores: u64,
    rollbacks: u64,
    episode: Option<Episode>,
}

/// `db.schema.forLLM` output: text, estimated tokens, complete.
#[derive(Debug, Clone, PartialEq)]
struct Schema {
    text: String,
    tokens: usize,
    complete: bool,
}

struct Episode {
    task: usize,
    steps: usize,
    /// Tokens handed to the agent so far: the schema, then each observation.
    tokens: usize,
    over: bool,
    actions: Vec<Action>,
    /// The episode's reward, once it is over.
    reward: Option<f64>,
}

impl SamyamaEnv {
    /// Open a snapshot file and a tasks file (JSON lines).
    pub fn open(
        snapshot_path: impl AsRef<Path>,
        tasks_path: impl AsRef<Path>,
        seed: u64,
    ) -> Result<Self, EnvError> {
        let read = |p: &Path| {
            std::fs::read(p).map_err(|source| EnvError::Io {
                path: p.display().to_string(),
                source,
            })
        };
        let snapshot = read(snapshot_path.as_ref())?;
        let text =
            String::from_utf8(read(tasks_path.as_ref())?).map_err(|e| EnvError::TaskLine {
                line: 0,
                message: format!("not UTF-8: {e}"),
            })?;
        Self::new(snapshot, parse_tasks(&text)?, seed)
    }

    /// Build from a snapshot's bytes and a list of tasks.
    ///
    /// Every task is checked here, and every oracle run, so a broken task fails
    /// before any episode starts rather than in the middle of a run.
    pub fn new(snapshot: Vec<u8>, tasks: Vec<Task>, seed: u64) -> Result<Self, EnvError> {
        let snapshot_sha256 = format!("{:x}", Sha256::digest(&snapshot));
        let engine = QueryEngine::new();
        let baseline = restore(&snapshot)?;

        let mut index = HashMap::new();
        let mut gold = HashMap::new();
        let mut support = HashMap::new();
        for (i, t) in tasks.iter().enumerate() {
            let fail = |message: String| EnvError::Task {
                task: t.id.clone(),
                message,
            };
            if index.insert(t.id.clone(), i).is_some() {
                return Err(fail("the id is used twice".into()));
            }
            if t.answer.is_none() && t.postconditions.is_empty() {
                return Err(fail(
                    "has neither an answer nor postconditions, so nothing can score it".into(),
                ));
            }
            if t.max_steps == Some(0) {
                return Err(fail("max_steps is 0".into()));
            }
            if t.cite && !matches!(t.answer, Some(AnswerKey::Oracle(_))) {
                return Err(fail(
                    "has `cite` but no oracle: a citation is checked against the node the \
                     oracle's second column names"
                        .into(),
                ));
            }
            match &t.answer {
                Some(AnswerKey::Values(vs)) => {
                    let keys = vs.iter().map(key).collect::<Result<_, _>>().map_err(fail)?;
                    gold.insert(t.id.clone(), keys);
                }
                Some(AnswerKey::Oracle(q)) => {
                    let batch = engine
                        .execute(q, &baseline)
                        .map_err(|e| fail(format!("the oracle does not run: {e}")))?;
                    let result = record_batch_to_query_result(&batch, &baseline);
                    let keys = result
                        .records
                        .iter()
                        .map(|row| key(row.first().unwrap_or(&Value::Null)))
                        .collect::<Result<_, _>>()
                        .map_err(|e| fail(format!("the oracle's first column: {e}")))?;
                    gold.insert(t.id.clone(), keys);
                    if t.cite {
                        let pairs = result
                            .records
                            .iter()
                            .map(|row| {
                                let value = key(row.first().unwrap_or(&Value::Null))?;
                                let node = row.get(1).and_then(Value::as_u64).ok_or_else(|| {
                                    "has `cite`, so the oracle's second column must be the \
                                     id of the node each value came from (`RETURN p.name, id(p)`)"
                                        .to_string()
                                })?;
                                Ok((value, node))
                            })
                            .collect::<Result<BTreeSet<_>, String>>()
                            .map_err(fail)?;
                        support.insert(t.id.clone(), pairs);
                    }
                }
                None => {}
            }
            for p in &t.postconditions {
                samyama::query::parse_query(&p.query).map_err(|e| {
                    fail(format!("postcondition `{}` does not parse: {e}", p.query))
                })?;
            }
        }
        drop(baseline);

        let mut store = restore(&snapshot)?;
        let catalog = catalog(&store, &engine);
        let schema = describe(&store, &engine, DEFAULT_SCHEMA_BUDGET)?;
        let baseline = pin(&mut store)?;
        let clean_epoch = store.epoch();
        Ok(SamyamaEnv {
            snapshot,
            snapshot_sha256,
            tasks,
            index,
            gold,
            support,
            store,
            engine,
            baseline,
            catalog,
            schema,
            schema_budget: DEFAULT_SCHEMA_BUDGET,
            seed,
            rng: seed,
            turn_timeout: DEFAULT_TURN_TIMEOUT,
            max_steps: DEFAULT_MAX_STEPS,
            clean_epoch,
            needs_restore: false,
            restores: 0,
            rollbacks: 0,
            episode: None,
        })
    }

    /// The per-statement time budget (default 500 ms).
    pub fn with_turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout = timeout;
        self
    }

    /// The step limit for tasks that do not set their own (default 20).
    pub fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps.max(1);
        self
    }

    /// The token budget for the schema `reset` hands out (default 2000, at
    /// least 50). The schema is described again, from the snapshot.
    pub fn with_schema_budget(mut self, tokens: usize) -> Result<Self, EnvError> {
        let tokens = tokens.max(MIN_SCHEMA_BUDGET);
        let pristine = restore(&self.snapshot)?;
        self.schema = describe(&pristine, &self.engine, tokens)?;
        self.schema_budget = tokens;
        Ok(self)
    }

    /// The SHA-256 of the pinned snapshot, so a run can name what it ran on.
    pub fn snapshot_sha256(&self) -> &str {
        &self.snapshot_sha256
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub fn tasks(&self) -> &[Task] {
        &self.tasks
    }

    /// How many times `reset` has re-imported the snapshot: after an episode
    /// that wrote something a rollback does not undo (see the module
    /// documentation), never after one that only read.
    pub fn restores(&self) -> u64 {
        self.restores
    }

    /// How many times `reset` has undone an episode by rolling back to the
    /// snapshot's checkpoint, in time proportional to what the episode changed.
    pub fn rollbacks(&self) -> u64 {
        self.rollbacks
    }

    /// The actions taken so far in the current episode, in order: enough to
    /// replay it against the same snapshot and seed.
    pub fn trajectory(&self) -> &[Action] {
        self.episode.as_ref().map_or(&[], |e| &e.actions)
    }

    /// The current episode as one line of a trace file: its task, its actions,
    /// the snapshot it ran on, and its reward once it is over. `None` before
    /// the first `reset`.
    ///
    /// Written one per line, these are what `samyama-cli eval-replay` reads.
    pub fn record(&self) -> Option<TraceEpisode> {
        let ep = self.episode.as_ref()?;
        Some(TraceEpisode {
            task_id: self.tasks[ep.task].id.clone(),
            actions: ep.actions.clone(),
            reward: ep.reward,
            snapshot_sha256: Some(self.snapshot_sha256.clone()),
        })
    }

    /// Run a recorded episode again: `reset` on its task, then its actions in
    /// order.
    ///
    /// The trace names its task, so a replay does not depend on the seed that
    /// drew it. A trace that names the snapshot it ran on is refused against
    /// a different one, since its reward would then be a statement about
    /// another graph. An action recorded after the episode had already ended
    /// is refused too: the trace is not one this environment could have
    /// written.
    pub fn replay(&mut self, trace: &TraceEpisode) -> Result<Replayed, EnvError> {
        let fail = |message: String| EnvError::Task {
            task: trace.task_id.clone(),
            message,
        };
        if let Some(recorded) = &trace.snapshot_sha256 {
            if *recorded != self.snapshot_sha256 {
                return Err(fail(format!(
                    "recorded on snapshot {}, not this one ({})",
                    short(recorded),
                    short(&self.snapshot_sha256)
                )));
            }
        }
        self.reset(Some(&trace.task_id))?;
        let mut last = None;
        for (i, action) in trace.actions.iter().enumerate() {
            if self.episode.as_ref().is_some_and(|e| e.over) {
                return Err(fail(format!(
                    "action {} of {} comes after the episode ended",
                    i + 1,
                    trace.actions.len()
                )));
            }
            last = Some(self.step(action.clone())?);
        }
        let finished = last.as_ref().is_some_and(|r| r.terminated || r.truncated);
        Ok(Replayed {
            task_id: trace.task_id.clone(),
            steps: trace.actions.len(),
            finished,
            reward: if finished {
                last.as_ref().map(|r| r.reward)
            } else {
                None
            },
            score: last.and_then(|r| r.info.score),
        })
    }

    /// Start an episode: undo the last episode if it changed the graph, and
    /// hand out a task, the named one or the next one the seed draws.
    pub fn reset(&mut self, task_id: Option<&str>) -> Result<TaskObservation, EnvError> {
        let task = match task_id {
            Some(id) => *self
                .index
                .get(id)
                .ok_or_else(|| EnvError::UnknownTask(id.to_string()))?,
            None => {
                if self.tasks.is_empty() {
                    return Err(EnvError::State("there are no tasks"));
                }
                (splitmix64(&mut self.rng) % self.tasks.len() as u64) as usize
            }
        };
        if self.store.epoch() != self.clean_epoch {
            self.undo_episode()?;
        }
        debug_assert_eq!(
            describe(&self.store, &self.engine, self.schema_budget)
                .ok()
                .as_ref(),
            Some(&self.schema),
            "reset left a graph whose schema is not the snapshot's"
        );
        self.episode = Some(Episode {
            task,
            steps: 0,
            tokens: self.schema.tokens,
            over: false,
            actions: Vec::new(),
            reward: None,
        });
        let t = &self.tasks[task];
        Ok(TaskObservation {
            task_id: t.id.clone(),
            prompt: t.prompt.clone(),
            schema: self.schema.text.clone(),
            schema_tokens: self.schema.tokens,
            schema_complete: self.schema.complete,
        })
    }

    /// Put the graph back as the snapshot had it: roll back to the baseline
    /// checkpoint if that is enough, else re-import.
    fn undo_episode(&mut self) -> Result<(), EnvError> {
        let rolled_back = !self.needs_restore
            && self
                .store
                .rollback_to(self.baseline)
                .is_ok_and(|stats| stats.failures.is_empty())
            && catalog(&self.store, &self.engine) == self.catalog;
        if rolled_back {
            self.baseline = pin(&mut self.store)?;
            self.rollbacks += 1;
        } else {
            let mut store = restore(&self.snapshot)?;
            self.baseline = pin(&mut store)?;
            self.store = store;
            self.restores += 1;
        }
        self.needs_restore = false;
        self.clean_epoch = self.store.epoch();
        Ok(())
    }

    /// Take one action.
    pub fn step(&mut self, action: Action) -> Result<StepResult, EnvError> {
        let ep = self
            .episode
            .as_mut()
            .ok_or(EnvError::State("no episode has started; call reset first"))?;
        if ep.over {
            return Err(EnvError::State("the episode is over; call reset"));
        }
        ep.steps += 1;
        ep.actions.push(action.clone());
        let step = ep.steps;
        let task = ep.task;
        let limit = self.tasks[task].max_steps.unwrap_or(self.max_steps);

        let started = Instant::now();
        let (observation, rows, wrote, score) = match action {
            Action::Answer(prediction) => {
                let score = self.score(task, Some(&prediction), None);
                (Observation::Done, 0, false, Some(score))
            }
            Action::CitedAnswer(citations) => {
                let values: Vec<Value> = citations.iter().map(|c| c.value.clone()).collect();
                let score = self.score(task, Some(&values), Some(&citations));
                (Observation::Done, 0, false, Some(score))
            }
            Action::Query(cypher) => {
                let before = self.store.epoch();
                // Classified the way the server does it (`statement_is_write`),
                // and run on the matching path: a read sent down the write path
                // advances the store's epoch although nothing changed, which
                // would make every episode look dirty and every reset re-import.
                let outcome = match self.engine.statement_is_write(&cypher) {
                    Err(e) => Err(e),
                    Ok(true) => {
                        // Checked before it runs: a schema statement that fails
                        // part-way may still have changed something.
                        if self
                            .engine
                            .statement_writes_beyond_data(&cypher)
                            .unwrap_or(true)
                        {
                            self.needs_restore = true;
                        }
                        self.engine.execute_mut_with_params_within(
                            &cypher,
                            &mut self.store,
                            "default",
                            &Default::default(),
                            Some(self.turn_timeout),
                        )
                    }
                    Ok(false) => self.engine.execute_with_params_within(
                        &cypher,
                        &self.store,
                        &Default::default(),
                        Some(self.turn_timeout),
                    ),
                };
                // A failed write is rolled back, but the rollback advances the
                // epoch too, so only a statement that succeeded counts as having
                // written. The next reset still undoes it, which costs time but
                // never correctness.
                let wrote = outcome.is_ok() && self.store.epoch() != before;
                let obs = match outcome {
                    Ok(batch) => {
                        let r = record_batch_to_query_result(&batch, &self.store);
                        Observation::Rows {
                            columns: r.columns,
                            rows: r.records,
                        }
                    }
                    Err(e) => {
                        let message = e.to_string();
                        Observation::Error {
                            code: error_code(&message),
                            message,
                        }
                    }
                };
                let rows = match &obs {
                    Observation::Rows { rows, .. } => rows.len(),
                    _ => 0,
                };
                (obs, rows, wrote, None)
            }
        };
        let latency_ms = started.elapsed().as_secs_f64() * 1000.0;

        let (terminated, truncated, score) = match score {
            Some(s) => (true, false, Some(s)),
            // Out of steps without an answer: a read task scores 0, a write
            // task is still judged on the graph the agent left.
            None if step >= limit => (false, true, Some(self.score_unanswered(task))),
            None => (false, false, None),
        };
        let ep_over = terminated || truncated;
        let observation = if ep_over && !terminated {
            Observation::Done
        } else {
            observation
        };
        let observation_tokens = tokens(&observation);
        let ep = self.episode.as_mut().expect("checked above");
        ep.tokens += observation_tokens;
        let episode_tokens = ep.tokens;
        ep.over = ep_over;
        if ep_over {
            ep.reward = score.as_ref().map(|s| s.reward);
        }
        Ok(StepResult {
            observation,
            reward: score.as_ref().map_or(0.0, |s| s.reward),
            terminated,
            truncated,
            info: StepInfo {
                step,
                latency_ms,
                rows,
                wrote,
                observation_tokens,
                episode_tokens,
                score,
            },
        })
    }

    /// Score `prediction` for the current episode's task without ending it.
    pub fn verify(&self, prediction: &[Value]) -> Result<Score, EnvError> {
        let ep = self
            .episode
            .as_ref()
            .ok_or(EnvError::State("no episode has started; call reset first"))?;
        Ok(self.score(ep.task, Some(prediction), None))
    }

    /// Score a cited answer for the current episode's task without ending it.
    pub fn verify_cited(&self, citations: &[Citation]) -> Result<Score, EnvError> {
        let ep = self
            .episode
            .as_ref()
            .ok_or(EnvError::State("no episode has started; call reset first"))?;
        let values: Vec<Value> = citations.iter().map(|c| c.value.clone()).collect();
        Ok(self.score(ep.task, Some(&values), Some(citations)))
    }

    fn score_unanswered(&self, task: usize) -> Score {
        self.score(task, None, None)
    }

    fn score(
        &self,
        task: usize,
        prediction: Option<&[Value]>,
        cited: Option<&[Citation]>,
    ) -> Score {
        let t = &self.tasks[task];
        let mut parts = Vec::new();

        let answer = self.gold.get(&t.id).map(|gold| {
            let predicted: BTreeSet<String> = prediction
                .unwrap_or(&[])
                .iter()
                // A value that cannot be a key (a node, a map) matches nothing.
                .filter_map(|v| key(v).ok())
                .collect();
            let s = f1(gold, &predicted);
            parts.push(s.f1);
            s
        });

        // On a task with `cite`, an answer without citations cites nothing and
        // earns 0 for them; on one without, citations are not scored.
        let citations = self.support.get(&t.id).map(|support| {
            let given = cited.unwrap_or(&[]);
            let invalid: Vec<Citation> = given
                .iter()
                .filter(|c| key(&c.value).map_or(true, |k| !support.contains(&(k, c.node))))
                .cloned()
                .collect();
            let valid = given.len() - invalid.len();
            let precision = if given.is_empty() {
                0.0
            } else {
                valid as f64 / given.len() as f64
            };
            parts.push(precision);
            CitationScore {
                precision,
                given: given.len(),
                valid,
                invalid,
            }
        });

        let postconditions: Vec<PostconditionResult> =
            t.postconditions.iter().map(|p| self.check(p)).collect();
        if !postconditions.is_empty() {
            let held = postconditions.iter().filter(|p| p.held).count();
            parts.push(held as f64 / postconditions.len() as f64);
        }

        let reward = if parts.is_empty() {
            0.0
        } else {
            parts.iter().sum::<f64>() / parts.len() as f64
        };
        Score {
            reward,
            answer,
            postconditions,
            citations,
        }
    }

    fn check(&self, p: &Postcondition) -> PostconditionResult {
        let fail = |detail: String| PostconditionResult {
            query: p.query.clone(),
            held: false,
            detail: Some(detail),
        };
        let batch = match self.engine.execute(&p.query, &self.store) {
            Ok(b) => b,
            Err(e) => return fail(format!("did not run: {e}")),
        };
        let got = record_batch_to_query_result(&batch, &self.store).records;
        match (rows_key(&got), rows_key(&p.expect)) {
            (Ok(g), Ok(w)) if g == w => PostconditionResult {
                query: p.query.clone(),
                held: true,
                detail: None,
            },
            (Ok(_), Ok(_)) => fail(format!(
                "returned {}, expected {}",
                Value::from(got),
                Value::from(p.expect.clone())
            )),
            (Err(e), _) | (_, Err(e)) => fail(e),
        }
    }
}

/// Parse a tasks file: one JSON object per line; blank lines and lines
/// starting with `#` are skipped.
pub fn parse_tasks(text: &str) -> Result<Vec<Task>, EnvError> {
    text.lines()
        .enumerate()
        .filter(|(_, l)| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
        .map(|(i, l)| {
            serde_json::from_str(l).map_err(|e| EnvError::TaskLine {
                line: i + 1,
                message: e.to_string(),
            })
        })
        .collect()
}

/// The schema as `reset` hands it out: `CALL db.schema.forLLM(budget)`.
fn describe(store: &GraphStore, engine: &QueryEngine, budget: usize) -> Result<Schema, EnvError> {
    let failed = |m: String| EnvError::Snapshot(format!("cannot describe its schema: {m}"));
    let batch = engine
        .execute(
            &format!(
                "CALL db.schema.forLLM({budget}) YIELD schema, estimated_tokens, complete \
                 RETURN schema, estimated_tokens, complete"
            ),
            store,
        )
        .map_err(|e| failed(e.to_string()))?;
    let result = record_batch_to_query_result(&batch, store);
    let row = result
        .records
        .first()
        .ok_or_else(|| failed("no row".into()))?;
    let column = |name: &str| {
        result
            .columns
            .iter()
            .position(|c| c == name)
            .and_then(|i| row.get(i))
            .ok_or_else(|| failed(format!("no `{name}` column")))
    };
    Ok(Schema {
        text: column("schema")?.as_str().unwrap_or_default().to_string(),
        tokens: column("estimated_tokens")?.as_u64().unwrap_or(0) as usize,
        complete: column("complete")?.as_bool().unwrap_or(false),
    })
}

/// An observation's size in tokens, at four bytes a token: the estimate
/// `db.schema.forLLM` uses, so the two add up.
fn tokens(observation: &Observation) -> usize {
    serde_json::to_string(observation).map_or(0, |s| s.len().div_ceil(4))
}

/// The stable code an engine error message starts with, `[Samyama.…]`.
fn error_code(message: &str) -> Option<String> {
    let rest = message.trim_start().strip_prefix('[')?;
    let code = &rest[..rest.find(']')?];
    code.starts_with("Samyama.").then(|| code.to_string())
}

/// Pin a checkpoint on the store as it stands, for `reset` to roll back to.
fn pin(store: &mut GraphStore) -> Result<u64, EnvError> {
    store
        .checkpoint()
        .map_err(|e| EnvError::Snapshot(format!("cannot pin the snapshot: {e}")))
}

/// What a rollback can leave behind although the data is back: the labels
/// and relationship types the catalog knows, empty or not, and the indexes
/// and constraints. Sorted, so two stores holding the same compare equal.
/// Costs O(labels + relationship types + indexes + constraints).
fn catalog(store: &GraphStore, engine: &QueryEngine) -> String {
    let mut labels: Vec<&str> = store.all_labels().iter().map(|l| l.as_str()).collect();
    labels.sort_unstable();
    let mut types: Vec<&str> = store.all_edge_types().iter().map(|t| t.as_str()).collect();
    types.sort_unstable();
    let listing = |q: &str| -> Vec<String> {
        let mut rows: Vec<String> = match engine.execute(q, store) {
            Ok(batch) => batch.records.iter().map(|r| format!("{r:?}")).collect(),
            Err(e) => vec![format!("error: {e}")],
        };
        rows.sort_unstable();
        rows
    };
    format!(
        "labels {labels:?}\ntypes {types:?}\nindexes {:?}\nconstraints {:?}",
        listing("SHOW INDEXES"),
        listing("SHOW CONSTRAINTS")
    )
}

fn restore(snapshot: &[u8]) -> Result<GraphStore, EnvError> {
    let mut store = GraphStore::new();
    samyama::snapshot::import_tenant(&mut store, snapshot)
        .map_err(|e| EnvError::Snapshot(e.to_string()))?;
    Ok(store)
}

/// A comparable key for an answer value.
///
/// A number that is a whole number keys as an integer, so `1` and `1.0` are
/// the same answer, as Cypher compares them. Nodes, edges and maps are refused:
/// an answer set is a set of identifiers, and which properties of a node to
/// compare is a choice the task should make in its oracle (`RETURN n.id`).
fn key(v: &Value) -> Result<String, String> {
    match v {
        Value::Number(n) => match n.as_f64() {
            Some(f) if f.fract() == 0.0 && f.abs() < 9.0e15 => Ok(format!("n:{}", f as i64)),
            Some(f) => Ok(format!("n:{f}")),
            None => Ok(format!("n:{n}")),
        },
        Value::String(s) => Ok(format!("s:{s}")),
        Value::Bool(b) => Ok(format!("b:{b}")),
        Value::Null => Ok("null".into()),
        Value::Array(items) => {
            let inner = items.iter().map(key).collect::<Result<Vec<_>, _>>()?;
            Ok(format!("[{}]", inner.join(",")))
        }
        Value::Object(_) => Err(format!(
            "{v} is a node, edge or map, not a value; return a property (e.g. `n.id`)"
        )),
    }
}

/// Rows as a multiset of keys, so order does not matter but repeats do.
fn rows_key(rows: &[Vec<Value>]) -> Result<BTreeMap<String, usize>, String> {
    let mut out = BTreeMap::new();
    for row in rows {
        let k = key(&Value::Array(row.clone()))?;
        *out.entry(k).or_insert(0) += 1;
    }
    Ok(out)
}

fn f1(gold: &BTreeSet<String>, predicted: &BTreeSet<String>) -> AnswerScore {
    let correct = gold.intersection(predicted).count();
    let (precision, recall) = match (predicted.len(), gold.len()) {
        // Nothing to find and nothing claimed: exactly right.
        (0, 0) => (1.0, 1.0),
        (0, _) => (0.0, 0.0),
        (_, 0) => (0.0, 0.0),
        (p, g) => (correct as f64 / p as f64, correct as f64 / g as f64),
    };
    let f1 = if precision + recall == 0.0 {
        0.0
    } else {
        2.0 * precision * recall / (precision + recall)
    };
    AnswerScore {
        precision,
        recall,
        f1,
        expected: gold.len(),
        predicted: predicted.len(),
        correct,
    }
}

/// A fixed, written-down generator, so a seed means the same draws on every
/// platform and toolchain.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn set(xs: &[&str]) -> BTreeSet<String> {
        xs.iter().map(|x| key(&json!(x)).unwrap()).collect()
    }

    #[test]
    fn f1_gives_partial_credit_and_charges_for_wrong_extras() {
        let gold = set(&["a", "b"]);
        assert_eq!(f1(&gold, &set(&["a", "b"])).f1, 1.0);
        // One right, one missing, one wrong: precision 1/2, recall 1/2.
        let s = f1(&gold, &set(&["a", "c"]));
        assert_eq!((s.precision, s.recall, s.f1), (0.5, 0.5, 0.5));
        // Everything, plus as much noise: recall 1, precision 1/2.
        let s = f1(&gold, &set(&["a", "b", "c", "d"]));
        assert!((s.f1 - 2.0 / 3.0).abs() < 1e-12, "{}", s.f1);
        assert_eq!(f1(&gold, &set(&[])).f1, 0.0);
        // An empty answer is exactly right when there is nothing to find.
        assert_eq!(f1(&set(&[]), &set(&[])).f1, 1.0);
        assert_eq!(f1(&set(&[]), &set(&["a"])).f1, 0.0);
    }

    #[test]
    fn keys_treat_whole_floats_as_integers_and_refuse_nodes() {
        assert_eq!(key(&json!(1)).unwrap(), key(&json!(1.0)).unwrap());
        assert_ne!(key(&json!(1)).unwrap(), key(&json!("1")).unwrap());
        assert_ne!(key(&json!(1.5)).unwrap(), key(&json!(1)).unwrap());
        assert!(key(&json!({"id": "1", "labels": ["P"]})).is_err());
    }

    #[test]
    fn the_seeded_generator_is_fixed() {
        // Written down: a change to the generator changes every seeded run.
        let mut s = 42;
        let draws: Vec<u64> = (0..3).map(|_| splitmix64(&mut s)).collect();
        assert_eq!(
            draws,
            [
                0xbdd7_3226_2feb_6e95,
                0x28ef_e333_b266_f103,
                0x4752_6757_130f_9f52
            ]
        );
    }

    #[test]
    fn tasks_files_report_the_line_that_is_wrong() {
        let text =
            "# a comment\n\n{\"id\":\"a\",\"prompt\":\"p\",\"answer\":{\"values\":[1]}}\n{oops}\n";
        match parse_tasks(text) {
            Err(EnvError::TaskLine { line, .. }) => assert_eq!(line, 4),
            other => panic!("{other:?}"),
        }
    }
}
