//! `samyama-cli eval-replay`: run recorded agent episodes again and check that
//! each earns the reward it was recorded with (#2095; AI-18).
//!
//! An agent evaluation is only worth publishing if someone else can rerun it.
//! A trace file holds one episode per line (`SamyamaEnv::record`); this command
//! opens the same snapshot and tasks, replays every episode through the same
//! environment, and compares rewards. Nothing here talks to a server: the graph
//! is in this process, so the command runs in CI as it runs on a laptop.
//!
//! Exit status: 0 when every episode that recorded a reward earns it again, 1
//! when any differs, ran on another snapshot, or cannot be replayed. An episode
//! recorded without a reward (it had not ended) is replayed and reported, and
//! does not fail the run.

use std::path::Path;

use samyama_sdk::env::{parse_trace, SamyamaEnv};
use serde_json::json;

/// Rewards are compared to within this much. A replay computes the same
/// arithmetic on the same values, but the recorded reward has been through
/// decimal text, and a parse can land one unit in the last place away.
const TOLERANCE: f64 = 1e-9;

struct Row {
    line: usize,
    task: String,
    steps: usize,
    recorded: Option<f64>,
    replayed: Option<f64>,
    verdict: &'static str,
    detail: Option<String>,
}

/// Returns the process exit code.
pub fn run_eval_replay(snapshot: &Path, tasks: &Path, trace: &Path, json_out: bool) -> i32 {
    let fail = |message: String| {
        if json_out {
            eprintln!("{}", json!({ "error": message }));
        } else {
            eprintln!("Error: {message}");
        }
        1
    };
    let text = match std::fs::read_to_string(trace) {
        Ok(t) => t,
        Err(e) => return fail(format!("could not read {}: {e}", trace.display())),
    };
    let episodes = match parse_trace(&text) {
        Ok(e) => e,
        Err(e) => return fail(format!("{}: {e}", trace.display())),
    };
    // The seed decides only which task `reset()` draws; every traced episode
    // names its task, so the seed cannot change a replayed reward.
    let mut env = match SamyamaEnv::open(snapshot, tasks, 0) {
        Ok(env) => env,
        Err(e) => return fail(e.to_string()),
    };

    let rows: Vec<Row> = episodes
        .iter()
        .map(|(line, ep)| {
            let mut row = Row {
                line: *line,
                task: ep.task_id.clone(),
                steps: ep.actions.len(),
                recorded: ep.reward,
                replayed: None,
                verdict: "error",
                detail: None,
            };
            match env.replay(ep) {
                Err(e) => row.detail = Some(e.to_string()),
                Ok(r) => {
                    row.replayed = r.reward;
                    row.verdict = match (ep.reward, r.reward) {
                        (Some(a), Some(b)) if (a - b).abs() <= TOLERANCE => "same",
                        (Some(_), _) => "different",
                        (None, _) => "unrecorded",
                    };
                    if !r.finished {
                        row.detail = Some("the actions did not end the episode".into());
                    }
                }
            }
            row
        })
        .collect();

    let failed = rows
        .iter()
        .filter(|r| matches!(r.verdict, "different" | "error"))
        .count();
    let same = rows.iter().filter(|r| r.verdict == "same").count();

    if json_out {
        for r in &rows {
            println!(
                "{}",
                json!({
                    "line": r.line, "task_id": r.task, "steps": r.steps,
                    "recorded_reward": r.recorded, "replayed_reward": r.replayed,
                    "verdict": r.verdict, "detail": r.detail,
                })
            );
        }
        println!(
            "{}",
            json!({
                "done": true, "episodes": rows.len(), "same": same, "failed": failed,
                "snapshot_sha256": env.snapshot_sha256(),
            })
        );
    } else {
        let fmt = |x: Option<f64>| x.map_or("-".to_string(), |v| format!("{v:.4}"));
        println!(
            "{:>5}  {:<24} {:>5}  {:>8}  {:>8}  verdict",
            "line", "task", "steps", "recorded", "replayed"
        );
        for r in &rows {
            println!(
                "{:>5}  {:<24} {:>5}  {:>8}  {:>8}  {}{}",
                r.line,
                r.task,
                r.steps,
                fmt(r.recorded),
                fmt(r.replayed),
                r.verdict,
                r.detail
                    .as_deref()
                    .map_or(String::new(), |d| format!(" ({d})"))
            );
        }
        println!(
            "\n{} episode(s): {same} same, {failed} failed, {} unrecorded. Snapshot {}.",
            rows.len(),
            rows.len() - same - failed,
            env.snapshot_sha256()
        );
    }
    i32::from(failed > 0)
}
