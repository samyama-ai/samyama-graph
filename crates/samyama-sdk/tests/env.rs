//! `SamyamaEnv` (#2095): episodes over a pinned snapshot, scored exactly, with
//! nothing carried from one episode to the next.

use std::time::Duration;

use samyama_sdk::env::{
    parse_tasks, parse_trace, Action, AnswerKey, Citation, EnvError, Observation, Postcondition,
    SamyamaEnv, Task, TraceEpisode,
};
use samyama_sdk::{GraphStore, QueryEngine};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Four people; Alice knows Bob and Carol, Bob knows Dan. Everyone is active.
fn snapshot() -> Vec<u8> {
    let mut g = GraphStore::new();
    QueryEngine::new()
        .execute_mut(
            "CREATE (a:Person {name: 'Alice', active: true}), \
                    (b:Person {name: 'Bob', active: true}), \
                    (c:Person {name: 'Carol', active: true}), \
                    (d:Person {name: 'Dan', active: true}), \
                    (a)-[:KNOWS]->(b), (a)-[:KNOWS]->(c), (b)-[:KNOWS]->(d)",
            &mut g,
            "default",
        )
        .unwrap();
    let mut out = Vec::new();
    samyama::snapshot::export_tenant(&g, &mut out).unwrap();
    out
}

fn read_task(id: &str, oracle: &str) -> Task {
    Task {
        id: id.into(),
        prompt: format!("prompt for {id}"),
        answer: Some(AnswerKey::Oracle(oracle.into())),
        postconditions: vec![],
        max_steps: None,
        cite: false,
    }
}

fn knows() -> Task {
    read_task(
        "knows",
        "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name",
    )
}

fn deactivate() -> Task {
    Task {
        id: "deactivate".into(),
        prompt: "Mark Bob inactive.".into(),
        answer: None,
        postconditions: vec![Postcondition {
            query: "MATCH (p:Person {name: 'Bob'}) RETURN p.active".into(),
            expect: vec![vec![json!(false)]],
        }],
        max_steps: None,
        cite: false,
    }
}

fn env(tasks: Vec<Task>, seed: u64) -> SamyamaEnv {
    SamyamaEnv::new(snapshot(), tasks, seed).unwrap()
}

fn q(s: &str) -> Action {
    Action::Query(s.into())
}

fn answer(xs: &[&str]) -> Action {
    Action::Answer(xs.iter().map(|x| json!(x)).collect())
}

fn rows(o: &Observation) -> Vec<Vec<Value>> {
    match o {
        Observation::Rows { rows, .. } => rows.clone(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn count_nodes(e: &mut SamyamaEnv) -> Value {
    rows(&e.step(q("MATCH (n) RETURN count(n)")).unwrap().observation)[0][0].clone()
}

#[test]
fn a_right_answer_scores_one_and_a_partial_one_scores_its_f1() {
    let mut e = env(vec![knows()], 1);
    let obs = e.reset(Some("knows")).unwrap();
    assert_eq!(obs.task_id, "knows");
    assert!(obs.schema.contains("Person"), "{}", obs.schema);

    let r = e
        .step(q(
            "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name",
        ))
        .unwrap();
    assert_eq!((r.reward, r.terminated, r.truncated), (0.0, false, false));
    assert_eq!(r.info.rows, 2);

    // Scoring without ending the episode.
    let partial = e.verify(&[json!("Bob"), json!("Dan")]).unwrap();
    let a = partial.answer.unwrap();
    assert_eq!((a.precision, a.recall, a.f1), (0.5, 0.5, 0.5));

    let done = e.step(answer(&["Carol", "Bob"])).unwrap();
    assert!(done.terminated && !done.truncated);
    assert_eq!(done.reward, 1.0);
    assert_eq!(done.observation, Observation::Done);
    assert!(matches!(e.step(q("RETURN 1")), Err(EnvError::State(_))));
}

#[test]
fn the_answer_key_comes_from_the_pristine_graph_not_the_agents() {
    // The agent deletes Carol and then answers what its own graph says. The
    // gold answer was taken from the snapshot before the episode, so changing
    // the graph cannot change what it is scored against.
    let mut e = env(vec![knows()], 1);
    e.reset(Some("knows")).unwrap();
    let w = e
        .step(q("MATCH (p:Person {name: 'Carol'}) DETACH DELETE p"))
        .unwrap();
    assert!(w.info.wrote);
    let seen = rows(
        &e.step(q(
            "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name",
        ))
        .unwrap()
        .observation,
    );
    assert_eq!(seen, vec![vec![json!("Bob")]]);

    let done = e.step(answer(&["Bob"])).unwrap();
    let a = done.info.score.unwrap().answer.unwrap();
    assert_eq!((a.precision, a.recall, a.expected), (1.0, 0.5, 2));
    assert!((done.reward - 2.0 / 3.0).abs() < 1e-12, "{}", done.reward);
}

#[test]
fn a_write_task_is_judged_on_the_graph_the_agent_left() {
    let mut e = env(vec![deactivate()], 1);

    e.reset(Some("deactivate")).unwrap();
    e.step(q("MATCH (p:Person {name: 'Bob'}) SET p.active = false"))
        .unwrap();
    let done = e.step(Action::Answer(vec![])).unwrap();
    assert_eq!(done.reward, 1.0);
    assert!(done.info.score.unwrap().postconditions[0].held);

    // The next episode starts from the snapshot, where Bob is active again.
    e.reset(Some("deactivate")).unwrap();
    let done = e.step(Action::Answer(vec![])).unwrap();
    assert_eq!(done.reward, 0.0);
    let pc = &done.info.score.unwrap().postconditions[0];
    assert!(!pc.held);
    assert!(pc.detail.as_deref().unwrap().contains("[[true]]"), "{pc:?}");
}

#[test]
fn a_task_with_both_scores_the_mean_of_the_two() {
    let mut both = deactivate();
    both.id = "both".into();
    both.answer = Some(AnswerKey::Values(vec![json!("Bob")]));
    let mut e = env(vec![both], 1);
    e.reset(None).unwrap();
    // Right answer, change not made.
    let done = e.step(answer(&["Bob"])).unwrap();
    assert_eq!(done.reward, 0.5);
}

#[test]
fn a_failed_statement_is_an_observation_and_changes_nothing() {
    let mut e = env(vec![knows()], 1);
    e.reset(None).unwrap();
    let bad = e.step(q("MATCH (n RETURN n")).unwrap();
    assert!(
        matches!(bad.observation, Observation::Error { .. }),
        "{:?}",
        bad.observation
    );
    assert!(!bad.info.wrote);
    // A statement that fails part-way (division by zero after its writes)
    // leaves the graph as it was: writes are applied atomically or not at all.
    let half = e
        .step(q(
            "MATCH (p:Person) SET p.active = false WITH p RETURN 1 / 0",
        ))
        .unwrap();
    match &half.observation {
        Observation::Error { message, .. } => {
            assert!(message.contains("Division by zero"), "{message}")
        }
        other => panic!("{other:?}"),
    }
    assert!(!half.info.wrote, "a rolled-back statement reported a write");
    let active = rows(
        &e.step(q("MATCH (p:Person) WHERE p.active = true RETURN count(p)"))
            .unwrap()
            .observation,
    );
    assert_eq!(active, vec![vec![json!(4)]]);
    assert!(!e.step(answer(&["Bob", "Carol"])).unwrap().truncated);
}

#[test]
fn an_episode_that_reaches_its_step_limit_is_truncated() {
    let mut t = knows();
    t.max_steps = Some(2);
    let mut e = env(vec![t, deactivate()], 1).with_max_steps(5);

    e.reset(Some("knows")).unwrap();
    assert!(!e.step(q("RETURN 1")).unwrap().truncated);
    let last = e.step(q("RETURN 2")).unwrap();
    assert!(last.truncated && !last.terminated);
    assert_eq!(last.reward, 0.0, "no answer was given");
    assert_eq!(last.observation, Observation::Done);
    assert!(matches!(e.step(q("RETURN 3")), Err(EnvError::State(_))));

    // A write task that runs out of steps is still judged on what it did.
    e.reset(Some("deactivate")).unwrap();
    e.step(q("MATCH (p:Person {name: 'Bob'}) SET p.active = false"))
        .unwrap();
    for _ in 0..3 {
        e.step(q("RETURN 0")).unwrap();
    }
    let last = e.step(q("RETURN 0")).unwrap();
    assert!(last.truncated);
    assert_eq!(last.reward, 1.0);
}

#[test]
fn a_hundred_mutating_episodes_leave_nothing_behind_and_repeat_exactly() {
    fn run(seed: u64) -> Vec<(String, f64)> {
        let mut e = env(vec![knows(), deactivate()], seed);
        let mut out = Vec::new();
        for i in 0..100 {
            let task = e.reset(None).unwrap().task_id;
            // Whatever the last episode did, this one starts from the snapshot.
            assert_eq!(
                count_nodes(&mut e),
                json!(4),
                "episode {i} began with leftovers"
            );
            e.step(q(&format!("CREATE (:Junk {{n: {i}}})"))).unwrap();
            e.step(q("MATCH (p:Person {name: 'Carol'}) DETACH DELETE p"))
                .unwrap();
            if i % 3 == 0 {
                e.step(q("MATCH (p:Person {name: 'Bob'}) SET p.active = false"))
                    .unwrap();
            }
            let r = e.step(answer(&["Bob", "Carol"])).unwrap();
            out.push((task, r.reward));
        }
        out
    }

    let a = run(7);
    assert_eq!(a, run(7), "the same seed gave a different run");
    assert_ne!(
        a.iter().map(|x| &x.0).collect::<Vec<_>>(),
        run(8).iter().map(|x| &x.0).collect::<Vec<_>>(),
        "a different seed drew the same 100 tasks"
    );
    // Both tasks were drawn, and each scored what its actions earned.
    for (task, reward) in &a {
        match task.as_str() {
            "knows" => assert_eq!(*reward, 1.0),
            "deactivate" => assert!(*reward == 0.0 || *reward == 1.0),
            other => panic!("{other}"),
        }
    }
    assert!(a.iter().any(|x| x.0 == "knows") && a.iter().any(|x| x.0 == "deactivate"));
}

#[test]
fn only_an_episode_that_wrote_makes_the_next_reset_reimport() {
    let mut e = env(vec![knows(), deactivate()], 1);
    for _ in 0..5 {
        e.reset(Some("knows")).unwrap();
        let r = e.step(q("MATCH (p:Person) RETURN p.name")).unwrap();
        assert!(!r.info.wrote, "a read reported a write");
        e.step(answer(&["Bob", "Carol"])).unwrap();
    }
    e.reset(Some("knows")).unwrap();
    assert_eq!(
        e.restores(),
        0,
        "read-only episodes re-imported the snapshot"
    );

    e.step(q("CREATE (:Junk)")).unwrap();
    e.reset(Some("knows")).unwrap();
    assert_eq!(e.restores(), 1);
    assert_eq!(count_nodes(&mut e), json!(4));
    e.reset(Some("knows")).unwrap();
    assert_eq!(e.restores(), 1, "the count query was a read");
}

#[test]
fn the_trajectory_is_the_actions_in_order() {
    let mut e = env(vec![knows()], 1);
    e.reset(None).unwrap();
    e.step(q("RETURN 1")).unwrap();
    e.step(answer(&["Bob"])).unwrap();
    assert_eq!(e.trajectory(), &[q("RETURN 1"), answer(&["Bob"])]);
    // Serializable, so a run can be written out and replayed.
    let line = serde_json::to_string(e.trajectory()).unwrap();
    assert_eq!(line, r#"[{"query":"RETURN 1"},{"answer":["Bob"]}]"#);
    e.reset(None).unwrap();
    assert!(e.trajectory().is_empty());
}

#[test]
fn a_statement_over_its_time_budget_is_stopped() {
    let mut e = env(vec![knows()], 1).with_turn_timeout(Duration::from_millis(1));
    e.reset(None).unwrap();
    let r = e
        .step(q(
            "UNWIND range(1, 2000) AS a UNWIND range(1, 2000) AS b RETURN count(*)",
        ))
        .unwrap();
    match r.observation {
        Observation::Error { message, .. } => {
            assert!(message.to_lowercase().contains("time"), "{message}")
        }
        other => panic!("a 4M-row statement finished inside 1 ms: {other:?}"),
    }
}

#[test]
fn misuse_and_broken_tasks_are_reported_before_any_episode() {
    let mut e = env(vec![knows()], 1);
    assert!(matches!(e.step(q("RETURN 1")), Err(EnvError::State(_))));
    assert!(matches!(e.verify(&[]), Err(EnvError::State(_))));
    assert!(matches!(
        e.reset(Some("nope")),
        Err(EnvError::UnknownTask(_))
    ));

    let fails = |tasks: Vec<Task>| match SamyamaEnv::new(snapshot(), tasks, 1) {
        Err(EnvError::Task { message, .. }) => message,
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("accepted"),
    };
    assert!(fails(vec![knows(), knows()]).contains("twice"));
    assert!(fails(vec![read_task("x", "MATCH (n RETURN n")]).contains("oracle does not run"));
    assert!(fails(vec![read_task("x", "MATCH (n:Person) RETURN n")]).contains("not a value"));
    let mut nothing = knows();
    nothing.answer = None;
    assert!(fails(vec![nothing]).contains("nothing can score it"));
    let mut bad_check = deactivate();
    bad_check.postconditions[0].query = "MATCH (".into();
    assert!(fails(vec![bad_check]).contains("does not parse"));

    assert!(matches!(
        SamyamaEnv::new(b"not a snapshot".to_vec(), vec![knows()], 1),
        Err(EnvError::Snapshot(_))
    ));
}

#[test]
fn open_reads_both_files_and_names_the_snapshot_it_ran_on() {
    let dir = std::env::temp_dir().join(format!("samyama-env-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let snap = snapshot();
    std::fs::write(dir.join("g.sgsnap"), &snap).unwrap();
    let tasks = [knows(), deactivate()]
        .iter()
        .map(|t| serde_json::to_string(t).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(dir.join("tasks.jsonl"), &tasks).unwrap();

    let e = SamyamaEnv::open(dir.join("g.sgsnap"), dir.join("tasks.jsonl"), 3).unwrap();
    assert_eq!(e.snapshot_sha256(), format!("{:x}", Sha256::digest(&snap)));
    assert_eq!(e.tasks(), parse_tasks(&tasks).unwrap().as_slice());
    assert_eq!(e.seed(), 3);
    let _ = std::fs::remove_dir_all(&dir);

    assert!(matches!(
        SamyamaEnv::open(dir.join("missing.sgsnap"), dir.join("tasks.jsonl"), 3),
        Err(EnvError::Io { .. })
    ));
}

#[test]
fn the_documented_tasks_file_format_parses() {
    let text = r#"
{"id": "q1", "prompt": "Who does Alice know?", "answer": {"oracle": "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name"}}
{"id": "q2", "prompt": "Name two.", "answer": {"values": ["Ada", "Alan"]}}
{"id": "w1", "prompt": "Mark Bob inactive.", "postconditions": [{"query": "MATCH (p:Person {name: 'Bob'}) RETURN p.active", "expect": [[false]]}], "max_steps": 5}
"#;
    let tasks = parse_tasks(text).unwrap();
    assert_eq!(tasks.len(), 3);
    assert_eq!(tasks[2].max_steps, Some(5));
    SamyamaEnv::new(snapshot(), tasks, 1).unwrap();
}

#[test]
fn a_recorded_episode_replays_to_the_reward_it_earned() {
    // One snapshot file for both runs: exporting the same graph twice does
    // not give the same bytes, and a trace is pinned to the file it ran on.
    let snap = snapshot();
    let mut e = SamyamaEnv::new(snap.clone(), vec![knows(), deactivate()], 5).unwrap();

    // A read task with partial credit, and a write task, recorded as they end.
    e.reset(Some("knows")).unwrap();
    e.step(q("MATCH (p:Person) RETURN p.name")).unwrap();
    let partial = e.step(answer(&["Bob"])).unwrap().reward;
    let read = e.record().unwrap();
    assert_eq!(read.task_id, "knows");
    assert_eq!(read.reward, Some(partial));
    assert!((partial - 2.0 / 3.0).abs() < 1e-12);
    assert_eq!(read.snapshot_sha256.as_deref(), Some(e.snapshot_sha256()));

    e.reset(Some("deactivate")).unwrap();
    e.step(q("MATCH (p:Person {name: 'Bob'}) SET p.active = false"))
        .unwrap();
    e.step(answer(&[])).unwrap();
    let write = e.record().unwrap();
    assert_eq!(write.reward, Some(1.0));

    // Through text, the way a trace file carries them.
    let text = [&read, &write]
        .iter()
        .map(|t| serde_json::to_string(t).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    let parsed = parse_trace(&format!("# a comment\n\n{text}\n")).unwrap();
    assert_eq!(
        parsed.iter().map(|(line, _)| *line).collect::<Vec<_>>(),
        [3, 4]
    );

    // A fresh environment, with a different seed, earns the same rewards.
    let mut again = SamyamaEnv::new(snap, vec![knows(), deactivate()], 99).unwrap();
    for ((_, ep), want) in parsed.iter().zip([partial, 1.0]) {
        let r = again.replay(ep).unwrap();
        assert!(r.finished);
        assert_eq!(r.steps, ep.actions.len());
        assert!((r.reward.unwrap() - want).abs() < 1e-12);
    }
    // The write was undone before the next replay, so replaying it twice works.
    assert_eq!(again.replay(&parsed[1].1).unwrap().reward, Some(1.0));
    assert_eq!((again.rollbacks(), again.restores()), (1, 0));
}

#[test]
fn an_episode_still_running_records_no_reward_and_replays_unfinished() {
    let snap = snapshot();
    let mut e = SamyamaEnv::new(snap.clone(), vec![knows()], 1).unwrap();
    assert!(e.record().is_none());
    e.reset(None).unwrap();
    e.step(q("RETURN 1")).unwrap();
    let ep = e.record().unwrap();
    assert_eq!(ep.reward, None);
    let line = serde_json::to_string(&ep).unwrap();
    assert!(!line.contains("reward"), "{line}");

    let r = SamyamaEnv::new(snap, vec![knows()], 1)
        .unwrap()
        .replay(&ep)
        .unwrap();
    assert!(!r.finished);
    assert_eq!(r.reward, None);
}

#[test]
fn a_replay_refuses_another_snapshot_an_unknown_task_and_actions_after_the_end() {
    let mut e = env(vec![knows()], 1);
    let good = TraceEpisode {
        task_id: "knows".into(),
        actions: vec![answer(&["Bob", "Carol"])],
        reward: Some(1.0),
        snapshot_sha256: Some(e.snapshot_sha256().to_string()),
    };
    assert_eq!(e.replay(&good).unwrap().reward, Some(1.0));

    let other = TraceEpisode {
        snapshot_sha256: Some("0".repeat(64)),
        ..good.clone()
    };
    let err = e.replay(&other).unwrap_err().to_string();
    assert!(err.contains("not this one"), "{err}");

    let unknown = TraceEpisode {
        task_id: "nope".into(),
        ..good.clone()
    };
    assert!(matches!(e.replay(&unknown), Err(EnvError::UnknownTask(_))));

    let extra = TraceEpisode {
        actions: vec![answer(&["Bob"]), q("RETURN 1")],
        ..good.clone()
    };
    let err = e.replay(&extra).unwrap_err().to_string();
    assert!(
        err.contains("action 2 of 2 comes after the episode ended"),
        "{err}"
    );

    // No digest recorded: replayed on trust, as an older trace would be.
    let unpinned = TraceEpisode {
        snapshot_sha256: None,
        ..good
    };
    assert_eq!(e.replay(&unpinned).unwrap().reward, Some(1.0));

    let err = parse_trace("{\"task_id\": \"x\"}\n").unwrap_err();
    assert!(err.starts_with("trace line 1:"), "{err}");
}

// -- reset by rollback (#2095, `rollback_to` from #2093) ---------------------

/// Everything a query can see of the graph's data, in a fixed order.
fn dump(e: &mut SamyamaEnv) -> (Value, Value) {
    let nodes = e
        .step(q(
            "MATCH (n) RETURN id(n), labels(n), properties(n) ORDER BY id(n)",
        ))
        .unwrap();
    let edges = e
        .step(q(
            "MATCH (a)-[r]->(b) RETURN id(r), id(a), type(r), id(b), properties(r) ORDER BY id(r)",
        ))
        .unwrap();
    (
        json!(rows(&nodes.observation)),
        json!(rows(&edges.observation)),
    )
}

/// What a query can see of the catalog.
fn catalog_seen(e: &mut SamyamaEnv) -> Value {
    json!([
        "CALL db.labels()",
        "CALL db.relationshipTypes()",
        "SHOW INDEXES",
        "SHOW CONSTRAINTS"
    ]
    .iter()
    .map(|c| rows(&e.step(q(c)).unwrap().observation))
    .collect::<Vec<_>>())
}

fn probe_env() -> SamyamaEnv {
    env(vec![knows(), deactivate()], 3).with_max_steps(1000)
}

#[test]
fn a_hundred_data_only_episodes_are_each_undone_by_rollback_without_a_reimport() {
    let mut e = probe_env();
    e.reset(Some("knows")).unwrap();
    let pristine = (dump(&mut e), catalog_seen(&mut e));
    let schema = e.reset(Some("knows")).unwrap().schema;
    for i in 0..100 {
        let obs = e.reset(None).unwrap();
        assert_eq!(obs.schema, schema, "episode {i}");
        assert_eq!(
            (dump(&mut e), catalog_seen(&mut e)),
            pristine,
            "episode {i} began with leftovers"
        );
        // Every kind of data write, on labels and types the snapshot has.
        for w in [
            "MATCH (p:Person {name: 'Bob'}) SET p.active = false, p.note = 'x'",
            "MATCH (p:Person {name: 'Carol'}) DETACH DELETE p",
            "MATCH (p:Person {name: 'Alice'}) REMOVE p.active",
            "MATCH (a:Person {name: 'Dan'}), (b:Person {name: 'Alice'}) CREATE (a)-[:KNOWS {since: 1}]->(b)",
            "CREATE (:Person {name: 'Eve'})",
            "MATCH (p:Person {name: 'Dan'}) SET p:Person",
        ] {
            let r = e.step(q(&format!("{w} // {i}"))).unwrap();
            assert!(
                matches!(r.observation, Observation::Rows { .. }),
                "{w}: {:?}",
                r.observation
            );
        }
        e.step(answer(&["Bob", "Carol"])).unwrap();
    }
    e.reset(None).unwrap();
    assert_eq!((dump(&mut e), catalog_seen(&mut e)), pristine);
    assert_eq!(
        e.restores(),
        0,
        "a data-only episode re-imported the snapshot"
    );
    assert_eq!(e.rollbacks(), 100, "one per writing episode");
}

#[test]
fn what_a_rollback_cannot_undo_is_undone_by_a_reimport() {
    for (what, statement) in [
        ("a new label", "CREATE (:Junk {n: 1})"),
        (
            "a new relationship type",
            "MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Dan'}) CREATE (a)-[:HATES]->(b)",
        ),
        ("an index", "CREATE INDEX ON :Person(name)"),
        (
            "a constraint",
            "CREATE CONSTRAINT ON (p:Person) ASSERT p.name IS UNIQUE",
        ),
        // Not in `SHOW INDEXES`: only the statement check sees it.
        (
            "a full-text index",
            "CREATE FULLTEXT INDEX people FOR (p:Person) ON (p.name)",
        ),
    ] {
        let mut e = probe_env();
        e.reset(Some("knows")).unwrap();
        let pristine = (dump(&mut e), catalog_seen(&mut e));
        e.reset(Some("knows")).unwrap();
        let r = e.step(q(statement)).unwrap();
        assert!(
            !matches!(r.observation, Observation::Error { .. }),
            "{what}: {:?}",
            r.observation
        );
        e.reset(Some("knows")).unwrap();
        assert_eq!((e.rollbacks(), e.restores()), (0, 1), "{what}");
        assert_eq!(
            (dump(&mut e), catalog_seen(&mut e)),
            pristine,
            "{what} leaked into the next episode"
        );
        // The re-imported store has a checkpoint of its own: the next data
        // write is undone by rollback again.
        e.step(q("MATCH (p:Person {name: 'Bob'}) SET p.active = false"))
            .unwrap();
        e.reset(Some("knows")).unwrap();
        assert_eq!((e.rollbacks(), e.restores()), (1, 1), "{what}");
        assert_eq!((dump(&mut e), catalog_seen(&mut e)), pristine, "{what}");
    }
}

#[test]
fn a_constraint_from_one_episode_cannot_refuse_the_next_ones_write() {
    let mut e = probe_env();
    e.reset(Some("knows")).unwrap();
    e.step(q("CREATE CONSTRAINT ON (p:Person) ASSERT p.name IS UNIQUE"))
        .unwrap();
    e.reset(Some("knows")).unwrap();
    let r = e.step(q("CREATE (:Person {name: 'Alice'})")).unwrap();
    assert!(
        matches!(r.observation, Observation::Rows { .. }),
        "{:?}",
        r.observation
    );
}

#[test]
fn a_failed_write_is_still_undone_by_the_next_reset() {
    let mut e = probe_env();
    e.reset(Some("knows")).unwrap();
    let pristine = dump(&mut e);
    e.reset(Some("knows")).unwrap();
    // Fails part-way: the CREATE runs, then the division fails.
    let r = e
        .step(q(
            "CREATE (:Person {name: 'Zed'}) WITH 1 AS one RETURN 1 / 0",
        ))
        .unwrap();
    assert!(!r.info.wrote);
    e.reset(Some("knows")).unwrap();
    assert_eq!(dump(&mut e), pristine);
    assert_eq!(e.restores(), 0);
}

// -- AI-05 schema, AI-06 errors, AI-15 tokens, AI-08 citations (#2095) -------

#[test]
fn reset_hands_out_the_token_budgeted_schema_and_says_whether_it_is_whole() {
    let mut e = env(vec![knows()], 1);
    let obs = e.reset(None).unwrap();
    assert!(
        obs.schema.starts_with("graph: 4 nodes, 3 edges"),
        "{}",
        obs.schema
    );
    assert!(
        obs.schema.contains("(:Person)-[:KNOWS]->(:Person) 3"),
        "{}",
        obs.schema
    );
    assert!(obs.schema_complete);
    assert_eq!(obs.schema_tokens, obs.schema.len().div_ceil(4));

    // The same graph is described the same way by another environment.
    let snap = snapshot();
    let a = SamyamaEnv::new(snap.clone(), vec![knows()], 1)
        .unwrap()
        .reset(None)
        .unwrap();
    let b = SamyamaEnv::new(snap, vec![knows()], 2)
        .unwrap()
        .reset(None)
        .unwrap();
    assert_eq!(a.schema, b.schema);

    // A small budget cuts it short and says so.
    let mut small = env(vec![knows()], 1).with_schema_budget(1).unwrap();
    let obs = small.reset(None).unwrap();
    assert!(!obs.schema_complete);
    assert!(
        obs.schema.contains("truncated to fit a 50-token budget"),
        "{}",
        obs.schema
    );
}

#[test]
fn a_failed_statement_carries_its_code_a_caret_and_a_suggestion() {
    let mut e = env(vec![knows()], 1);
    e.reset(None).unwrap();
    for (statement, want, hint) in [
        // A misspelt keyword, not an unclosed bracket: since #2626 an unclosed
        // bracket is refused before the grammar runs, with a line and column
        // but no caret diagram.
        (
            "MATCH (p:Person) RETRN p",
            "Samyama.ClientError.Statement.SyntaxError",
            "^",
        ),
        (
            "RETURN tolowr('A')",
            "Samyama.ClientError.Statement.UnknownFunction",
            "Did you mean `tolower()`?",
        ),
        (
            "MATCH (p:Person) RETURN q.name",
            "Samyama.ClientError.Statement.VariableNotBound",
            "Did you mean `p`?",
        ),
        (
            "CALL db.lables()",
            "Samyama.ClientError.Procedure.NotFound",
            "Did you mean `db.labels`?",
        ),
    ] {
        match e.step(q(statement)).unwrap().observation {
            Observation::Error { message, code } => {
                assert_eq!(code.as_deref(), Some(want), "{statement}");
                assert!(message.contains(hint), "{statement}: {message}");
                assert!(
                    message.contains(statement),
                    "{statement}: no caret line: {message}"
                );
            }
            other => panic!("{statement}: {other:?}"),
        }
    }
}

#[test]
fn every_step_reports_the_tokens_it_added_and_the_episode_total() {
    let mut e = env(vec![knows()], 1);
    let obs = e.reset(None).unwrap();
    let mut total = obs.schema_tokens;
    for action in [
        q("MATCH (p:Person) RETURN p.name ORDER BY p.name"),
        q("MATCH (p:Person RETURN p"),
        answer(&["Bob", "Carol"]),
    ] {
        let r = e.step(action).unwrap();
        let json = serde_json::to_string(&r.observation).unwrap();
        assert_eq!(r.info.observation_tokens, json.len().div_ceil(4), "{json}");
        total += r.info.observation_tokens;
        assert_eq!(r.info.episode_tokens, total);
    }
    // A new episode starts again from the schema.
    e.reset(None).unwrap();
    let r = e.step(q("RETURN 1")).unwrap();
    assert_eq!(
        r.info.episode_tokens,
        obs.schema_tokens + r.info.observation_tokens
    );
}

fn cited_knows() -> Task {
    Task {
        cite: true,
        ..read_task(
            "cited",
            "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name, id(p)",
        )
    }
}

fn id_of(e: &mut SamyamaEnv, name: &str) -> u64 {
    let r = e
        .step(q(&format!(
            "MATCH (p:Person {{name: '{name}'}}) RETURN id(p)"
        )))
        .unwrap();
    rows(&r.observation)[0][0].as_u64().unwrap()
}

fn cite(value: &str, node: u64) -> Citation {
    Citation {
        value: json!(value),
        node,
    }
}

#[test]
fn a_cited_answer_is_scored_on_its_values_and_on_whether_each_citation_holds() {
    let mut e = env(vec![cited_knows(), knows()], 1).with_max_steps(50);
    e.reset(Some("cited")).unwrap();
    let (bob, carol, dan) = (
        id_of(&mut e, "Bob"),
        id_of(&mut e, "Carol"),
        id_of(&mut e, "Dan"),
    );

    // Right values, right nodes.
    let s = e
        .verify_cited(&[cite("Bob", bob), cite("Carol", carol)])
        .unwrap();
    assert_eq!(s.reward, 1.0);
    let c = s.citations.unwrap();
    assert_eq!((c.given, c.valid, c.precision), (2, 2, 1.0));

    // Right values, one wrong node: the answer is right, half the citations hold.
    let s = e
        .verify_cited(&[cite("Bob", dan), cite("Carol", carol)])
        .unwrap();
    assert_eq!(s.answer.as_ref().unwrap().f1, 1.0);
    assert_eq!(s.citations.as_ref().unwrap().precision, 0.5);
    assert_eq!(
        s.citations.as_ref().unwrap().invalid,
        vec![cite("Bob", dan)]
    );
    assert_eq!(s.reward, 0.75);

    // A value cited to a node the oracle did not find it on does not hold,
    // even when the node is real and the value is right elsewhere.
    let s = e.verify_cited(&[cite("Bob", carol)]).unwrap();
    assert_eq!(s.citations.unwrap().valid, 0);

    // An answer that cites nothing earns nothing for citations.
    let s = e.verify(&[json!("Bob"), json!("Carol")]).unwrap();
    assert_eq!(s.citations.unwrap().given, 0);
    assert_eq!(s.reward, 0.5);

    // Ending the episode with a cited answer scores the same way.
    let r = e
        .step(Action::CitedAnswer(vec![
            cite("Bob", bob),
            cite("Carol", carol),
        ]))
        .unwrap();
    assert!(r.terminated);
    assert_eq!(r.reward, 1.0);

    // Citations are checked against the pristine copy, not the agent's graph.
    e.reset(Some("cited")).unwrap();
    e.step(q("MATCH (p:Person {name: 'Bob'}) DETACH DELETE p"))
        .unwrap();
    let s = e
        .verify_cited(&[cite("Bob", bob), cite("Carol", carol)])
        .unwrap();
    assert_eq!(s.reward, 1.0);

    // On a task without `cite`, citations are not scored.
    e.reset(Some("knows")).unwrap();
    let s = e
        .verify_cited(&[cite("Bob", dan), cite("Carol", carol)])
        .unwrap();
    assert!(s.citations.is_none());
    assert_eq!(s.reward, 1.0);
}

#[test]
fn a_task_that_asks_for_citations_needs_an_oracle_that_names_the_node() {
    let values = Task {
        cite: true,
        answer: Some(AnswerKey::Values(vec![json!("Bob")])),
        ..knows()
    };
    let no_id = Task {
        cite: true,
        ..read_task("c", "MATCH (p:Person) RETURN p.name")
    };
    for (task, needle) in [(values, "no oracle"), (no_id, "second column")] {
        match SamyamaEnv::new(snapshot(), vec![task], 1) {
            Err(EnvError::Task { message, .. }) => assert!(message.contains(needle), "{message}"),
            Err(other) => panic!("{other:?}"),
            Ok(_) => panic!("accepted a citing task it cannot check"),
        }
    }
    // The tasks file spells it `"cite": true`.
    let parsed = parse_tasks(
        r#"{"id": "c", "prompt": "p", "cite": true, "answer": {"oracle": "MATCH (p:Person) RETURN p.name, id(p)"}}"#,
    )
    .unwrap();
    assert!(parsed[0].cite);
}

#[test]
fn a_cited_answer_records_and_replays() {
    let snap = snapshot();
    let mut e = SamyamaEnv::new(snap.clone(), vec![cited_knows()], 1).unwrap();
    e.reset(None).unwrap();
    let bob = id_of(&mut e, "Bob");
    e.step(Action::CitedAnswer(vec![cite("Bob", bob)])).unwrap();
    let trace = e.record().unwrap();
    let line = serde_json::to_string(&trace).unwrap();
    assert!(
        line.contains(r#""cited_answer":[{"value":"Bob","node":"#),
        "{line}"
    );
    let parsed = parse_trace(&line).unwrap();
    let mut again = SamyamaEnv::new(snap, vec![cited_knows()], 9).unwrap();
    assert_eq!(again.replay(&parsed[0].1).unwrap().reward, trace.reward);
}

#[test]
fn a_graph_projection_is_seen_only_by_the_statement_check_and_still_undone() {
    // A projection is not a label, a type, an index or a constraint, so the
    // catalog comparison cannot see it; the statement is what marks the
    // episode for a re-import.
    let mut e = probe_env();
    e.reset(Some("knows")).unwrap();
    let none = rows(&e.step(q("SHOW GRAPH PROJECTIONS")).unwrap().observation);
    let r = e
        .step(q(
            "CREATE GRAPH PROJECTION social NODES :Person RELATIONSHIPS :KNOWS",
        ))
        .unwrap();
    assert!(
        matches!(r.observation, Observation::Rows { .. }),
        "{:?}",
        r.observation
    );
    assert_ne!(
        rows(&e.step(q("SHOW GRAPH PROJECTIONS")).unwrap().observation),
        none
    );
    e.reset(Some("knows")).unwrap();
    assert_eq!((e.rollbacks(), e.restores()), (0, 1));
    assert_eq!(
        rows(&e.step(q("SHOW GRAPH PROJECTIONS")).unwrap().observation),
        none
    );
}

/// #2131: a verified score becomes the teleprompter's outcome for an agent
/// run, and lands on that run's telemetry in the graph the run lives in.
#[test]
fn a_verified_score_is_written_onto_the_agent_runs_telemetry() {
    use samyama::agent::optimizer::{record_outcome_in, run_edges, question_node, RewardSource};
    use samyama::graph::PropertyValue;

    let mut e = env(vec![knows()], 0);
    e.reset(Some("knows")).unwrap();
    let half = e.verify(&[json!("Bob"), json!("Dan")]).unwrap();
    let outcome = half.outcome("q1", "t1", Some(vec![0]));
    assert_eq!((outcome.reward, outcome.source), (half.reward, RewardSource::Verifier));
    assert_eq!(outcome.used_slots, Some(vec![0]));

    // The agent's graph, with one run's telemetry as the executor writes it.
    let mut g = GraphStore::new();
    QueryEngine::new()
        .execute_mut(
            "CREATE (q:AgentQuestion {qid: 'q1', text: 'Who does Alice know?'}), \
                    (t:AgentTool {tid: 'graph_query'}), \
                    (q)-[:USED_TOOL {slot: 0, trace_id: 't1', hit_rate: 1.0}]->(t)",
            &mut g,
            "default",
        )
        .unwrap();
    let done = record_outcome_in(&mut g, &outcome, 1).unwrap();
    assert_eq!((done.used, done.attested), (1, false), "a verifier never attests");
    let q = question_node(&g, "q1").unwrap();
    let (_, edge) = run_edges(&g, q, "t1")[0];
    let reward = g.get_edge(edge).unwrap().properties.get("reward").cloned();
    assert_eq!(reward, Some(PropertyValue::Float(half.reward)));
}
