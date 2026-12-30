//! `samyama.SamyamaEnv`: the Python face of `samyama_sdk::env::SamyamaEnv`
//! (#2095; AI-18, EVAL-05).
//!
//! The Rust core does the work: it restores the graph between episodes,
//! keeps the answer key out of the agent's graph, and scores the answer. This
//! file only translates, in the shapes a Gymnasium-style rollout worker
//! expects: `reset` returns `(observation, info)` and `step` returns
//! `(observation, reward, terminated, truncated, info)`.
//!
//! Values cross the boundary as JSON. An answer or a postcondition is compared
//! by value, so a Python `1` and a Rust `1` must mean the same thing, and JSON
//! is the form the tasks file is already written in.

use std::path::PathBuf;
use std::time::Duration;

use pyo3::exceptions::{
    PyFileNotFoundError, PyKeyError, PyOSError, PyRuntimeError, PyTypeError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString, PyTuple};
use pyo3::IntoPyObjectExt;
use samyama_sdk::env::{Action, Citation, EnvError, Observation, SamyamaEnv as Core};

use super::json_to_py;

/// The Python exception for an environment error.
///
/// A missing file raises `FileNotFoundError` and an unknown task id
/// `KeyError`, as a Python caller would expect from a lookup. A malformed
/// snapshot or tasks file is a `ValueError`, and calling `step` outside an
/// episode is a `RuntimeError`.
fn env_err(e: EnvError) -> PyErr {
    let message = e.to_string();
    match e {
        EnvError::Io { source, .. } if source.kind() == std::io::ErrorKind::NotFound => {
            PyFileNotFoundError::new_err(message)
        }
        EnvError::Io { .. } => PyOSError::new_err(message),
        EnvError::UnknownTask(_) => PyKeyError::new_err(message),
        EnvError::State(_) => PyRuntimeError::new_err(message),
        EnvError::Snapshot(_) | EnvError::TaskLine { .. } | EnvError::Task { .. } => {
            PyValueError::new_err(message)
        }
    }
}

/// A Rust value as a Python one, via its serde form.
macro_rules! to_py {
    ($py:expr, $value:expr) => {
        serde_json::to_value($value)
            .map_err(|e| PyRuntimeError::new_err(format!("could not convert: {e}")))
            .and_then(|json| json_to_py($py, &json))
    };
}

/// A Python value as JSON, through Python's own `json` module, so that what
/// it accepts is exactly what a tasks file could have said.
fn from_py(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<serde_json::Value> {
    let text: String = py
        .import("json")?
        .call_method1("dumps", (value,))
        .map_err(|e| {
            PyTypeError::new_err(format!(
                "must be JSON-serialisable (lists, dicts, str, int, float, bool, None): {e}"
            ))
        })?
        .extract()?;
    serde_json::from_str(&text).map_err(|e| PyValueError::new_err(e.to_string()))
}

/// What the agent sees after one step, as a flat dict with a `kind`.
fn observation(py: Python<'_>, obs: &Observation) -> PyResult<Py<PyAny>> {
    let d = PyDict::new(py);
    match obs {
        Observation::Rows { columns, rows } => {
            d.set_item("kind", "rows")?;
            d.set_item("columns", columns.clone())?;
            d.set_item("rows", to_py!(py, rows)?)?;
        }
        Observation::Error { message, code } => {
            d.set_item("kind", "error")?;
            d.set_item("message", message)?;
            d.set_item("code", code.clone())?;
        }
        Observation::Done => d.set_item("kind", "done")?,
    }
    d.into_py_any(py)
}

/// A scored environment over a pinned `.sgsnap`, for agent evaluation and
/// reinforcement learning with verifiable rewards.
///
/// ```python
/// env = samyama.SamyamaEnv("cricket.sgsnap", "tasks.jsonl", seed=42)
/// obs, info = env.reset()
/// obs, reward, terminated, truncated, info = env.step("MATCH (p:Player) RETURN p.name LIMIT 3")
/// obs, reward, terminated, truncated, info = env.step({"answer": ["V Kohli"]})
/// ```
///
/// An action is a Cypher string, `{"query": "..."}`, `{"answer": [...]}`, or
/// `{"cited_answer": [{"value": ..., "node": id}, ...]}`; the last two end
/// the episode and are scored at once. See
/// `crates/samyama-sdk/src/env.rs` for the tasks-file format and for what
/// makes the reward trustworthy.
#[pyclass(name = "SamyamaEnv", module = "samyama")]
pub struct PyEnv {
    inner: Core,
}

#[pymethods]
impl PyEnv {
    /// Open a snapshot and a tasks file (JSON lines). Every task is checked
    /// and every oracle run here, so a broken task fails before any episode.
    #[new]
    #[pyo3(signature = (snapshot_path, tasks_path, seed=0, turn_timeout_ms=None, max_steps=None, schema_budget=None))]
    fn new(
        py: Python<'_>,
        snapshot_path: PathBuf,
        tasks_path: PathBuf,
        seed: u64,
        turn_timeout_ms: Option<u64>,
        max_steps: Option<usize>,
        schema_budget: Option<usize>,
    ) -> PyResult<Self> {
        let mut inner = py
            .detach(|| Core::open(&snapshot_path, &tasks_path, seed))
            .map_err(env_err)?;
        if let Some(ms) = turn_timeout_ms {
            inner = inner.with_turn_timeout(Duration::from_millis(ms));
        }
        if let Some(n) = max_steps {
            if n == 0 {
                return Err(PyValueError::new_err("max_steps must be at least 1"));
            }
            inner = inner.with_max_steps(n);
        }
        if let Some(tokens) = schema_budget {
            inner = py
                .detach(|| inner.with_schema_budget(tokens))
                .map_err(env_err)?;
        }
        Ok(PyEnv { inner })
    }

    /// Start an episode on `task_id`, or on the next task the seed draws.
    ///
    /// Returns `(observation, info)`. The observation is a dict with
    /// `task_id`, `prompt` and `schema`; `info` has `snapshot_sha256`,
    /// `rollbacks`, the number of resets that undid an episode by rolling back
    /// to the snapshot's checkpoint, and `restores`, the number that had to
    /// re-import the graph.
    #[pyo3(signature = (task_id=None))]
    fn reset(&mut self, py: Python<'_>, task_id: Option<&str>) -> PyResult<Py<PyTuple>> {
        let inner = &mut self.inner;
        let obs = py.detach(|| inner.reset(task_id)).map_err(env_err)?;
        let info = PyDict::new(py);
        info.set_item("snapshot_sha256", self.inner.snapshot_sha256())?;
        info.set_item("rollbacks", self.inner.rollbacks())?;
        info.set_item("restores", self.inner.restores())?;
        PyTuple::new(py, [to_py!(py, &obs)?, info.into_py_any(py)?]).map(Bound::unbind)
    }

    /// Take one action. Returns `(observation, reward, terminated, truncated,
    /// info)`.
    ///
    /// The reward is 0.0 until the episode ends. A statement that fails comes
    /// back as an observation of kind `error` and leaves the graph unchanged;
    /// it is not an exception, because a failed query is something an agent
    /// does, not something the environment did wrong.
    fn step(&mut self, py: Python<'_>, action: &Bound<'_, PyAny>) -> PyResult<Py<PyTuple>> {
        let action: Action = if action.is_instance_of::<PyString>() {
            Action::Query(action.extract::<String>()?)
        } else {
            serde_json::from_value(from_py(py, action)?).map_err(|_| {
                PyValueError::new_err(
                    "an action is a Cypher string, {\"query\": \"...\"}, {\"answer\": [...]} \
                     or {\"cited_answer\": [{\"value\": ..., \"node\": id}]}",
                )
            })?
        };
        let inner = &mut self.inner;
        let r = py.detach(|| inner.step(action)).map_err(env_err)?;
        PyTuple::new(
            py,
            [
                observation(py, &r.observation)?,
                r.reward.into_py_any(py)?,
                r.terminated.into_py_any(py)?,
                r.truncated.into_py_any(py)?,
                to_py!(py, &r.info)?,
            ],
        )
        .map(Bound::unbind)
    }

    /// Score `prediction` against the current task without ending the
    /// episode. Returns the score as a dict: `reward`, and `answer`
    /// (precision, recall, f1 and counts), `postconditions`, and `citations`
    /// when the prediction is a list of `{"value", "node"}` dicts on a task
    /// with `cite`.
    fn verify(&self, py: Python<'_>, prediction: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let values: Vec<serde_json::Value> = serde_json::from_value(from_py(py, prediction)?)
            .map_err(|_| PyTypeError::new_err("a prediction is a list of values"))?;
        // A list of {"value", "node"} dicts is a cited answer.
        let cited: Option<Vec<Citation>> = (!values.is_empty()
            && values.iter().all(|v| v.get("node").is_some()))
        .then(|| serde_json::from_value(serde_json::Value::Array(values.clone())))
        .transpose()
        .map_err(|_| PyTypeError::new_err("a citation is {\"value\": ..., \"node\": id}"))?;
        let score = match cited {
            Some(c) => self.inner.verify_cited(&c),
            None => self.inner.verify(&values),
        }
        .map_err(env_err)?;
        to_py!(py, &score)
    }

    /// Score `prediction` and write the reward onto an agent run's
    /// telemetry in `client`'s graph, as the teleprompter's outcome (#2131).
    ///
    /// `question_id` and `trace_id` name the run (`PlanExecutor`'s
    /// `question_id` and the trace id `execute_traced` returned);
    /// `used_slots` are the plan slots whose results the answer used, `None`
    /// for all. The environment scores on its own pinned snapshot; the
    /// outcome lands in `client`'s graph, where the run's telemetry is, via
    /// `CALL agent.optimizer.record_outcome(..., 'verifier')`.
    ///
    /// Returns a dict: `reward`, `score` (as `verify` returns it), and the
    /// procedure's `used`, `unused` and `attested`. A verifier never attests
    /// a run; only a person does (`source: 'human'`).
    #[pyo3(signature = (client, prediction, question_id, trace_id, used_slots=None, graph="default"))]
    #[allow(clippy::too_many_arguments)]
    fn record_outcome(
        &self,
        py: Python<'_>,
        client: &Bound<'_, PyAny>,
        prediction: &Bound<'_, PyAny>,
        question_id: &str,
        trace_id: &str,
        used_slots: Option<Vec<usize>>,
        graph: &str,
    ) -> PyResult<Py<PyAny>> {
        // The ids are built into the statement (the client binds no
        // parameters), so only the hex they always are is accepted.
        for (what, id) in [("question_id", question_id), ("trace_id", trace_id)] {
            if id.is_empty() || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(PyValueError::new_err(format!(
                    "{what} must be the hex id the executor gave, got {id:?}"
                )));
            }
        }
        let values: Vec<serde_json::Value> = serde_json::from_value(from_py(py, prediction)?)
            .map_err(|_| PyTypeError::new_err("a prediction is a list of values"))?;
        let score = self.inner.verify(&values).map_err(env_err)?;
        let outcome = score.outcome(question_id, trace_id, used_slots);
        let slots = match &outcome.used_slots {
            None => "null".to_string(),
            Some(s) => format!("[{}]", s.iter().map(|n| n.to_string()).collect::<Vec<_>>().join(", ")),
        };
        let cypher = format!(
            "CALL agent.optimizer.record_outcome('{}', '{}', {:?}, {slots}, '{}') \
             YIELD used, unused, attested RETURN used, unused, attested",
            outcome.question_id,
            outcome.trace_id,
            outcome.reward,
            outcome.source.name(),
        );
        let result = client.call_method1("query", (cypher, graph))?;
        let row = result.getattr("records")?.get_item(0)?;
        let out = PyDict::new(py);
        out.set_item("reward", outcome.reward)?;
        out.set_item("score", to_py!(py, &score)?)?;
        out.set_item("used", row.get_item(0)?)?;
        out.set_item("unused", row.get_item(1)?)?;
        out.set_item("attested", row.get_item(2)?)?;
        out.into_py_any(py)
    }

    /// The actions of the current episode, in the form `step` accepts, so
    /// feeding them back after `reset(task_id)` replays the episode.
    #[getter]
    fn trajectory(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_py!(py, &self.inner.trajectory())
    }

    /// The tasks, as written in the tasks file.
    #[getter]
    fn tasks(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_py!(py, &self.inner.tasks())
    }

    /// SHA-256 of the snapshot's bytes: which graph a result was measured on.
    #[getter]
    fn snapshot_sha256(&self) -> &str {
        self.inner.snapshot_sha256()
    }

    #[getter]
    fn seed(&self) -> u64 {
        self.inner.seed()
    }

    /// How many resets re-imported the graph: after an episode that wrote
    /// something a rollback does not undo, such as an index.
    #[getter]
    fn restores(&self) -> u64 {
        self.inner.restores()
    }

    /// How many resets undid an episode by rolling back to the snapshot's
    /// checkpoint, in time proportional to what the episode changed.
    #[getter]
    fn rollbacks(&self) -> u64 {
        self.inner.rollbacks()
    }

    fn __repr__(&self) -> String {
        format!(
            "SamyamaEnv(tasks={}, seed={}, snapshot_sha256='{}…')",
            self.inner.tasks().len(),
            self.inner.seed(),
            &self.inner.snapshot_sha256()[..12],
        )
    }
}
