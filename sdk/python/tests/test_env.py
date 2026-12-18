"""`samyama.SamyamaEnv`: scored agent episodes over a pinned snapshot (#2095).

The Rust core is tested in `crates/samyama-sdk/tests/env.rs`. These tests are
about the Python surface: the Gymnasium-shaped tuples, the action forms, the
exceptions, and that values survive the trip through the binding, since a
reward is computed by comparing values.
"""

import json

import pytest

import samyama


@pytest.fixture
def snapshot(tmp_path):
    client = samyama.SamyamaClient.embedded()
    client.query(
        "CREATE (a:Person {name: 'Alice', age: 30}), (b:Person {name: 'Bob', age: 25}), "
        "(c:Person {name: 'Carol', age: 41}), (d:Person {name: 'Dan', age: 19}), "
        "(a)-[:KNOWS]->(b), (a)-[:KNOWS]->(c)"
    )
    path = tmp_path / "people.sgsnap"
    client.export_snapshot(str(path))
    return str(path)


TASKS = [
    {"id": "friends", "prompt": "Who does Alice know?",
     "answer": {"oracle": "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name"}},
    {"id": "ages", "prompt": "Which ages are over 28?", "answer": {"values": [30, 41]}},
    {"id": "retire", "prompt": "Delete Dan.",
     "postconditions": [{"query": "MATCH (p:Person {name: 'Dan'}) RETURN count(p)",
                         "expect": [[0]]}]},
    {"id": "count", "prompt": "How many people?", "answer": {"values": [4]}},
    {"id": "bob", "prompt": "How old is Bob?", "answer": {"values": [25]}},
]


@pytest.fixture
def tasks(tmp_path):
    path = tmp_path / "tasks.jsonl"
    path.write_text("\n".join(json.dumps(t) for t in TASKS) + "\n")
    return str(path)


@pytest.fixture
def env(snapshot, tasks):
    return samyama.SamyamaEnv(snapshot, tasks, seed=42)


def test_reset_returns_observation_and_info(env):
    obs, info = env.reset("friends")
    assert obs["task_id"] == "friends"
    assert obs["prompt"] == "Who does Alice know?"
    assert "Person" in obs["schema"]
    assert info["snapshot_sha256"] == env.snapshot_sha256
    assert len(env.snapshot_sha256) == 64
    assert info["restores"] == 0
    assert info["rollbacks"] == 0


def test_a_correct_answer_scores_one_and_ends_the_episode(env):
    env.reset("friends")
    obs, reward, terminated, truncated, info = env.step(
        "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) RETURN p.name ORDER BY p.name")
    assert obs == {"kind": "rows", "columns": ["p.name"], "rows": [["Bob"], ["Carol"]]}
    assert (reward, terminated, truncated) == (0.0, False, False)
    assert info["step"] == 1 and info["rows"] == 2 and info["wrote"] is False

    obs, reward, terminated, truncated, info = env.step({"answer": ["Carol", "Bob"]})
    assert obs == {"kind": "done"}
    assert (reward, terminated, truncated) == (1.0, True, False)
    assert info["score"]["answer"]["f1"] == 1.0

    with pytest.raises(RuntimeError, match="episode is over"):
        env.step("RETURN 1")


def test_a_partial_answer_gets_partial_credit(env):
    env.reset("friends")
    score = env.verify(["Bob", "Zed"])
    assert score["answer"]["precision"] == 0.5
    assert score["answer"]["recall"] == 0.5
    assert score["reward"] == 0.5
    # verify() does not end the episode.
    _, reward, terminated, _, _ = env.step({"answer": ["Bob"]})
    assert terminated and reward == pytest.approx(2 / 3)


def test_numbers_survive_the_binding(env):
    env.reset("ages")
    assert env.verify([30, 41])["reward"] == 1.0
    assert env.verify([30])["answer"]["correct"] == 1


def test_a_write_task_is_scored_on_the_graph_and_undone_by_the_next_reset(env):
    env.reset("retire")
    _, _, _, _, info = env.step({"query": "MATCH (p:Person {name: 'Dan'}) DELETE p"})
    assert info["wrote"] is True
    _, reward, terminated, _, info = env.step({"answer": []})
    assert terminated and reward == 1.0
    assert info["score"]["postconditions"][0]["held"] is True

    _, info = env.reset("count")
    # A data write is undone by rolling back, not by re-importing.
    assert (info["rollbacks"], info["restores"]) == (1, 0)
    obs, *_ = env.step("MATCH (p:Person) RETURN count(p)")
    assert obs["rows"] == [[4]]


def test_the_agent_cannot_change_its_answer_key(env):
    env.reset("friends")
    env.step("MATCH (p:Person) DETACH DELETE p")
    obs, *_ = env.step("MATCH (p:Person) RETURN count(p)")
    assert obs["rows"] == [[0]]
    _, reward, *_ = env.step({"answer": ["Bob", "Carol"]})
    assert reward == 1.0


def test_a_failed_statement_is_an_observation_not_an_exception(env):
    env.reset("count")
    obs, reward, terminated, truncated, _ = env.step("MATCH (p:Person RETURN p")
    assert obs["kind"] == "error" and obs["message"]
    assert (reward, terminated, truncated) == (0.0, False, False)


def test_the_step_limit_truncates(snapshot, tasks):
    env = samyama.SamyamaEnv(snapshot, tasks, seed=1, max_steps=2)
    env.reset("count")
    assert env.step("RETURN 1")[3] is False
    _, reward, terminated, truncated, info = env.step("RETURN 1")
    assert truncated and not terminated
    assert reward == 0.0 and info["score"]["reward"] == 0.0


def test_a_trajectory_replays_to_the_same_reward(snapshot, tasks, env):
    env.reset("retire")
    env.step("MATCH (p:Person {name: 'Dan'}) DELETE p")
    _, reward, *_ = env.step({"answer": []})
    trajectory = env.trajectory
    assert trajectory == [{"query": "MATCH (p:Person {name: 'Dan'}) DELETE p"},
                          {"answer": []}]

    again = samyama.SamyamaEnv(snapshot, tasks, seed=42)
    again.reset("retire")
    for action in trajectory:
        _, replayed, *_ = again.step(action)
    # The last step's reward is the episode's reward.
    assert replayed == reward == 1.0
    assert again.trajectory == trajectory


def test_the_same_seed_draws_the_same_tasks(snapshot, tasks):
    def draws(seed):
        env = samyama.SamyamaEnv(snapshot, tasks, seed=seed)
        return [env.reset()[0]["task_id"] for _ in range(12)]

    assert draws(7) == draws(7)
    assert draws(7) != draws(8)


def test_properties(env):
    assert env.seed == 42
    assert [t["id"] for t in env.tasks] == [t["id"] for t in TASKS]
    assert env.tasks[1]["answer"] == {"values": [30, 41]}
    assert env.restores == 0
    assert env.rollbacks == 0
    assert env.trajectory == []
    assert repr(env).startswith("SamyamaEnv(tasks=5, seed=42, snapshot_sha256='")


def test_errors(snapshot, tasks, tmp_path, env):
    with pytest.raises(FileNotFoundError):
        samyama.SamyamaEnv(str(tmp_path / "missing.sgsnap"), tasks)
    with pytest.raises(ValueError, match="max_steps"):
        samyama.SamyamaEnv(snapshot, tasks, max_steps=0)

    bad = tmp_path / "bad.jsonl"
    bad.write_text('{"id": "x", "prompt": "nothing to score it"}\n')
    with pytest.raises(ValueError, match="nothing can score it"):
        samyama.SamyamaEnv(snapshot, str(bad))

    not_a_snapshot = tmp_path / "junk.sgsnap"
    not_a_snapshot.write_bytes(b"not a snapshot")
    with pytest.raises(ValueError, match="snapshot"):
        samyama.SamyamaEnv(str(not_a_snapshot), tasks)

    with pytest.raises(RuntimeError, match="call reset first"):
        env.step("RETURN 1")
    with pytest.raises(KeyError):
        env.reset("no-such-task")

    env.reset("count")
    with pytest.raises(ValueError, match="an action is"):
        env.step({"run": "RETURN 1"})
    with pytest.raises(TypeError, match="JSON"):
        env.step({"answer": [object()]})
    with pytest.raises(TypeError, match="list of values"):
        env.verify("Bob")


def test_a_schema_change_is_undone_by_a_reimport(env):
    env.reset("count")
    env.step("CREATE INDEX ON :Person(name)")
    _, info = env.reset("count")
    assert (info["rollbacks"], info["restores"]) == (0, 1)
    obs, *_ = env.step("SHOW INDEXES")
    assert obs["rows"] == []


def test_reset_describes_the_schema_within_a_token_budget(env, snapshot, tasks):
    obs, _ = env.reset("friends")
    assert obs["schema"].startswith("graph: 4 nodes, 2 edges")
    assert obs["schema_complete"] is True
    assert obs["schema_tokens"] == -(-len(obs["schema"].encode()) // 4)
    small = samyama.SamyamaEnv(snapshot, tasks, seed=42, schema_budget=50)
    obs, _ = small.reset("friends")
    assert obs["schema_complete"] is False
    assert "truncated to fit a 50-token budget" in obs["schema"]


def test_an_error_observation_carries_the_code_and_the_repair_hint(env):
    env.reset("friends")
    obs, reward, terminated, _, info = env.step("RETURN tolowr('A')")
    assert obs["kind"] == "error" and not terminated and reward == 0.0
    assert obs["code"] == "Samyama.ClientError.Statement.UnknownFunction"
    assert "Did you mean `tolower()`?" in obs["message"]
    assert info["observation_tokens"] > 0


def test_info_counts_the_tokens_each_step_added(env):
    obs, _ = env.reset("friends")
    _, _, _, _, first = env.step("MATCH (p:Person) RETURN p.name")
    _, _, _, _, second = env.step({"answer": ["Bob", "Carol"]})
    assert first["episode_tokens"] == obs["schema_tokens"] + first["observation_tokens"]
    assert second["episode_tokens"] == first["episode_tokens"] + second["observation_tokens"]


def test_a_cited_answer_from_python(snapshot, tmp_path):
    path = tmp_path / "cite.jsonl"
    path.write_text(json.dumps(
        {"id": "cited", "prompt": "Who does Alice know, and where did you find them?",
         "cite": True,
         "answer": {"oracle": "MATCH (:Person {name: 'Alice'})-[:KNOWS]->(p) "
                              "RETURN p.name, id(p)"}}) + "\n")
    env = samyama.SamyamaEnv(snapshot, str(path), seed=1)
    env.reset()
    obs, *_ = env.step("MATCH (p:Person) WHERE p.name IN ['Bob', 'Carol'] "
                       "RETURN p.name, id(p) ORDER BY p.name")
    (bob, bob_id), (carol, carol_id) = obs["rows"]
    score = env.verify([{"value": "Bob", "node": bob_id}, {"value": "Carol", "node": bob_id}])
    assert score["citations"]["valid"] == 1
    assert score["reward"] == 0.75
    _, reward, terminated, _, info = env.step(
        {"cited_answer": [{"value": bob, "node": bob_id}, {"value": carol, "node": carol_id}]})
    assert terminated and reward == 1.0
    assert info["score"]["citations"] == {"precision": 1.0, "given": 2, "valid": 2}
    assert env.trajectory[-1] == {"cited_answer": [{"value": "Bob", "node": bob_id},
                                                   {"value": "Carol", "node": carol_id}]}
