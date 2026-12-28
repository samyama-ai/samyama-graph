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
//!
//! # A pinned snapshot plus a seed (AI-18)
//!
//! Every traced episode names its task, so the rewards do not depend on the
//! seed. What the seed decides is *which* tasks a run drew, and in what order.
//! With `--seed N`, the command draws the task for each episode the way
//! `reset(None)` would under that seed and checks that the trace ran that task:
//! a trace that skipped, reordered or cherry-picked episodes is then reported
//! as `off-seed` and fails the run. Without `--seed` the order is not checked,
//! which is what a hand-picked trace needs.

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
pub fn run_eval_replay(
    snapshot: &Path,
    tasks: &Path,
    trace: &Path,
    seed: Option<u64>,
    json_out: bool,
) -> i32 {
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
    // The seed decides only which task `reset(None)` draws; every traced
    // episode names its task, so the seed cannot change a replayed reward. It
    // is used, when given, to check that the trace ran the tasks it drew.
    let mut env = match SamyamaEnv::open(snapshot, tasks, seed.unwrap_or(0)) {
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
            // Draw before replaying: `replay` resets on the named task, which
            // does not advance the seed's generator, so the draws stay in step.
            if seed.is_some() {
                match env.reset(None) {
                    Err(e) => {
                        row.detail = Some(e.to_string());
                        return row;
                    }
                    Ok(drawn) if drawn.task_id != ep.task_id => {
                        row.verdict = "off-seed";
                        row.detail = Some(format!(
                            "the seed draws `{}` for this episode, the trace ran `{}`",
                            drawn.task_id, ep.task_id
                        ));
                        return row;
                    }
                    Ok(_) => {}
                }
            }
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
        .filter(|r| matches!(r.verdict, "different" | "error" | "off-seed"))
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
                "snapshot_sha256": env.snapshot_sha256(), "seed": seed,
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
        let off_seed = rows.iter().filter(|r| r.verdict == "off-seed").count();
        match seed {
            Some(s) if off_seed == 0 => {
                println!("Seed {s}: every episode ran the task the seed draws.")
            }
            Some(s) => {
                println!("Seed {s}: {off_seed} episode(s) ran a task the seed does not draw there.")
            }
            None => println!("No --seed: the order of the episodes was not checked."),
        }
    }
    i32::from(failed > 0)
}
