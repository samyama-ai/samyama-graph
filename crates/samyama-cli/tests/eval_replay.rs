//! `samyama-cli eval-replay` (#2095): recorded agent episodes, replayed by the
//! binary, earn the rewards they were recorded with; anything else exits 1.

use std::path::{Path, PathBuf};
use std::process::Output;

use samyama_sdk::env::{Action, SamyamaEnv, TraceEpisode};
use samyama_sdk::{GraphStore, QueryEngine};
use serde_json::{json, Value};

const TASKS: &str = r#"{"id": "knows", "prompt": "Who does Alice know?", "answer": {"oracle": "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name"}}
{"id": "retire", "prompt": "Delete Dan.", "postconditions": [{"query": "MATCH (p:Person {name: 'Dan'}) RETURN count(p)", "expect": [[0]]}]}
"#;

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("samyama_eval_replay_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn write_snapshot(path: &Path, people: &str) {
    let mut g = GraphStore::new();
    QueryEngine::new()
        .execute_mut(people, &mut g, "default")
        .unwrap();
    let mut out = Vec::new();
    samyama::snapshot::export_tenant(&g, &mut out).unwrap();
    std::fs::write(path, out).unwrap();
}

const PEOPLE: &str = "CREATE (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}), \
                      (c:Person {name: 'Carol'}), (d:Person {name: 'Dan'}), \
                      (a)-[:KNOWS]->(b), (a)-[:KNOWS]->(c)";

/// A snapshot, a tasks file, and a trace of three episodes recorded on them:
/// a full answer, a partial one, and a write.
fn fixture(tag: &str) -> PathBuf {
    let d = dir(tag);
    write_snapshot(&d.join("g.sgsnap"), PEOPLE);
    std::fs::write(d.join("tasks.jsonl"), TASKS).unwrap();
    let mut env = SamyamaEnv::open(d.join("g.sgsnap"), d.join("tasks.jsonl"), 7).unwrap();
    let mut lines = vec!["# recorded by the test".to_string()];
    let episodes: [(&str, Vec<Action>); 3] = [
        (
            "knows",
            vec![Action::Answer(vec![json!("Bob"), json!("Carol")])],
        ),
        (
            "knows",
            vec![
                Action::Query("MATCH (p:Person) RETURN p.name".into()),
                Action::Answer(vec![json!("Bob")]),
            ],
        ),
        (
            "retire",
            vec![
                Action::Query("MATCH (p:Person {name: 'Dan'}) DELETE p".into()),
                Action::Answer(vec![]),
            ],
        ),
    ];
    for (task, actions) in episodes {
        env.reset(Some(task)).unwrap();
        for a in actions {
            env.step(a).unwrap();
        }
        lines.push(serde_json::to_string(&env.record().unwrap()).unwrap());
    }
    std::fs::write(d.join("trace.jsonl"), lines.join("\n") + "\n").unwrap();
    d
}

fn replay(d: &Path, trace: &str, json: bool) -> Output {
    let mut c = std::process::Command::new(env!("CARGO_BIN_EXE_samyama-cli"));
    if json {
        c.args(["--format", "json"]);
    }
    c.args(["eval-replay", "--snapshot"])
        .arg(d.join("g.sgsnap"))
        .arg("--tasks")
        .arg(d.join("tasks.jsonl"))
        .arg("--trace")
        .arg(d.join(trace));
    c.env_remove("SAMYAMA_URL");
    c.output().expect("run samyama-cli")
}

fn out(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn rewrite(d: &Path, name: &str, f: impl Fn(&mut TraceEpisode, usize)) {
    let text = std::fs::read_to_string(d.join("trace.jsonl")).unwrap();
    let mut i = 0;
    let lines: Vec<String> = text
        .lines()
        .map(|l| {
            if l.starts_with('#') {
                return l.to_string();
            }
            let mut ep: TraceEpisode = serde_json::from_str(l).unwrap();
            f(&mut ep, i);
            i += 1;
            serde_json::to_string(&ep).unwrap()
        })
        .collect();
    std::fs::write(d.join(name), lines.join("\n")).unwrap();
}

#[test]
fn a_faithful_trace_replays_to_the_same_rewards_and_exits_zero() {
    let d = fixture("same");
    let o = replay(&d, "trace.jsonl", false);
    let text = out(&o);
    assert_eq!(o.status.code(), Some(0), "{text}");
    assert_eq!(
        text.lines().filter(|l| l.ends_with("  same")).count(),
        3,
        "{text}"
    );
    assert!(
        text.contains("0.6667"),
        "the partial answer's F1 is shown: {text}"
    );
    assert!(text.contains("3 episode(s): 3 same, 0 failed"), "{text}");
}

#[test]
fn json_output_is_one_object_per_episode_and_a_trailer() {
    let d = fixture("json");
    let o = replay(&d, "trace.jsonl", true);
    assert_eq!(o.status.code(), Some(0));
    let rows: Vec<Value> = out(&o)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["line"], 2, "line numbers count the comment");
    assert_eq!(rows[2]["task_id"], "retire");
    assert!(rows[..3].iter().all(|r| r["verdict"] == "same"));
    assert_eq!(rows[3]["done"], true);
    assert_eq!(rows[3]["failed"], 0);
    assert_eq!(rows[3]["snapshot_sha256"].as_str().unwrap().len(), 64);
}

#[test]
fn a_reward_that_does_not_replay_fails_the_run() {
    let d = fixture("different");
    rewrite(&d, "tampered.jsonl", |ep, i| {
        if i == 1 {
            ep.reward = Some(1.0); // the partial answer claims full marks
        }
    });
    let o = replay(&d, "tampered.jsonl", false);
    let text = out(&o);
    assert_eq!(o.status.code(), Some(1), "{text}");
    assert!(text.contains("different"), "{text}");
    assert!(text.contains("2 same, 1 failed"), "{text}");
}

#[test]
fn a_trace_from_another_snapshot_is_refused() {
    let d = fixture("other");
    // Same tasks, a graph where Alice knows only Bob.
    write_snapshot(
        &d.join("g.sgsnap"),
        "CREATE (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}), \
         (:Person {name: 'Dan'}), (a)-[:KNOWS]->(b)",
    );
    let o = replay(&d, "trace.jsonl", false);
    let text = out(&o);
    assert_eq!(o.status.code(), Some(1), "{text}");
    assert_eq!(text.matches("not this one").count(), 3, "{text}");
}

#[test]
fn an_unfinished_episode_is_reported_and_does_not_fail_the_run() {
    let d = fixture("unfinished");
    rewrite(&d, "unfinished.jsonl", |ep, i| {
        if i == 2 {
            ep.actions.truncate(1);
            ep.reward = None;
        }
    });
    let o = replay(&d, "unfinished.jsonl", false);
    let text = out(&o);
    assert_eq!(o.status.code(), Some(0), "{text}");
    assert!(
        text.contains("unrecorded (the actions did not end the episode)"),
        "{text}"
    );
    assert!(text.contains("2 same, 0 failed, 1 unrecorded"), "{text}");
}

#[test]
fn a_malformed_trace_names_its_line() {
    let d = fixture("bad");
    std::fs::write(d.join("bad.jsonl"), "\n{\"task_id\": \"knows\"}\n").unwrap();
    let o = replay(&d, "bad.jsonl", false);
    assert_eq!(o.status.code(), Some(1));
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("trace line 2:"), "{err}");
}

// --- A pinned snapshot plus a seed (AI-18, #1621) ---

/// The actions that answer each task correctly.
fn solve(task: &str) -> Vec<Action> {
    match task {
        "knows" => vec![Action::Answer(vec![json!("Bob"), json!("Carol")])],
        "retire" => vec![
            Action::Query("MATCH (p:Person {name: 'Dan'}) DELETE p".into()),
            Action::Answer(vec![]),
        ],
        other => panic!("no solution for {other}"),
    }
}

/// The tasks `reset(None)` draws, in order, for `n` episodes under `seed`.
fn draws(d: &Path, seed: u64, n: usize) -> Vec<String> {
    let mut env = SamyamaEnv::open(d.join("g.sgsnap"), d.join("tasks.jsonl"), seed).unwrap();
    (0..n).map(|_| env.reset(None).unwrap().task_id).collect()
}

/// A run of six episodes, each on the task the seed drew, written as
/// `seeded.jsonl` beside the usual fixture.
fn seeded_run(tag: &str, seed: u64) -> PathBuf {
    let d = fixture(tag);
    let mut env = SamyamaEnv::open(d.join("g.sgsnap"), d.join("tasks.jsonl"), seed).unwrap();
    let mut lines = Vec::new();
    for _ in 0..6 {
        let task = env.reset(None).unwrap().task_id;
        for a in solve(&task) {
            env.step(a).unwrap();
        }
        lines.push(serde_json::to_string(&env.record().unwrap()).unwrap());
    }
    std::fs::write(d.join("seeded.jsonl"), lines.join("\n") + "\n").unwrap();
    d
}

fn replay_seeded(d: &Path, trace: &str, seed: u64, json: bool) -> Output {
    let mut c = std::process::Command::new(env!("CARGO_BIN_EXE_samyama-cli"));
    if json {
        c.args(["--format", "json"]);
    }
    c.args(["eval-replay", "--snapshot"])
        .arg(d.join("g.sgsnap"))
        .arg("--tasks")
        .arg(d.join("tasks.jsonl"))
        .arg("--trace")
        .arg(d.join(trace))
        .args(["--seed", &seed.to_string()]);
    c.env_remove("SAMYAMA_URL");
    c.output().expect("run samyama-cli")
}

#[test]
fn a_seeded_run_replays_from_the_snapshot_and_the_seed() {
    let d = seeded_run("seeded", 7);
    let o = replay_seeded(&d, "seeded.jsonl", 7, false);
    let text = out(&o);
    assert_eq!(o.status.code(), Some(0), "{text}");
    assert!(text.contains("6 episode(s): 6 same, 0 failed"), "{text}");
    assert!(
        text.contains("Seed 7: every episode ran the task the seed draws."),
        "{text}"
    );

    let o = replay_seeded(&d, "seeded.jsonl", 7, true);
    let last: Value = serde_json::from_str(out(&o).lines().last().unwrap()).unwrap();
    assert_eq!(last["seed"], 7);
    assert_eq!(last["failed"], 0);
}

#[test]
fn a_trace_that_did_not_run_what_the_seed_draws_fails() {
    let d = seeded_run("offseed", 7);
    let ran = draws(&d, 7, 6);
    // Another seed whose draws differ from the run's somewhere. Found rather
    // than assumed, so the test does not depend on what one seed happens to draw.
    let other = (0..1000)
        .find(|s| *s != 7 && draws(&d, *s, 6) != ran)
        .expect("some seed draws a different order");
    let o = replay_seeded(&d, "seeded.jsonl", other, false);
    let text = out(&o);
    assert_eq!(o.status.code(), Some(1), "{text}");
    assert!(text.contains("off-seed"), "{text}");
    assert!(text.contains("the seed draws `"), "{text}");
}

#[test]
fn a_hand_picked_trace_passes_without_a_seed_and_fails_with_one_it_does_not_follow() {
    // The three-episode fixture picks its tasks: knows, knows, retire.
    let d = fixture("picked");
    let picked = ["knows", "knows", "retire"];
    let o = replay(&d, "trace.jsonl", false);
    assert_eq!(o.status.code(), Some(0), "{}", out(&o));
    assert!(out(&o).contains("the order of the episodes was not checked"));

    let other = (0..1000)
        .find(|s| draws(&d, *s, 3) != picked)
        .expect("some seed draws a different order");
    let o = replay_seeded(&d, "trace.jsonl", other, false);
    assert_eq!(o.status.code(), Some(1), "{}", out(&o));
}
