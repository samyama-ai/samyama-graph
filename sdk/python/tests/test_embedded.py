"""Tests for the Samyama Python SDK (embedded mode)."""

import pytest

import samyama


def test_embedded_create():
    """Test creating an embedded client."""
    client = samyama.SamyamaClient.embedded()
    assert repr(client) == "SamyamaClient(mode='embedded')"


def test_ping():
    """Test ping."""
    client = samyama.SamyamaClient.embedded()
    assert client.ping() == "PONG"


def test_status():
    """Test status."""
    client = samyama.SamyamaClient.embedded()
    status = client.status()
    assert status.status == "healthy"
    assert status.nodes == 0
    assert status.edges == 0


def test_create_and_query():
    """Test creating nodes and querying them."""
    client = samyama.SamyamaClient.embedded()

    # Create nodes
    client.query('CREATE (n:Person {name: "Alice", age: 30})')
    client.query('CREATE (n:Person {name: "Bob", age: 25})')

    # Query
    result = client.query_readonly("MATCH (n:Person) RETURN n.name, n.age")
    assert len(result) == 2
    assert result.columns == ["n.name", "n.age"]

    # Status should reflect 2 nodes
    status = client.status()
    assert status.nodes == 2


def test_list_graphs():
    """Test listing graphs."""
    client = samyama.SamyamaClient.embedded()
    graphs = client.list_graphs()
    assert graphs == ["default"]


def test_delete_graph():
    """Test deleting a graph."""
    client = samyama.SamyamaClient.embedded()
    client.query('CREATE (n:Person {name: "Alice"})')
    assert client.status().nodes == 1

    client.delete_graph()
    assert client.status().nodes == 0


def test_params_are_bound_not_written_into_the_query():
    """`params=` binds values as `$name` (#2215): types survive, quotes are text."""
    client = samyama.SamyamaClient.embedded()
    client.query("CREATE (:P {id: $id, name: $name})", params={"id": 42, "name": "o'brien \"ob\""})
    client.query("CREATE (:P {id: $id, name: $name})", params={"id": "42", "name": "text"})

    by_id = "MATCH (n:P {id: $v}) RETURN n.name"
    assert client.query_readonly(by_id, params={"v": 42}).records == [["o'brien \"ob\""]]
    assert client.query_readonly(by_id, params={"v": "42"}).records == [["text"]]

    by_name = "MATCH (n:P) WHERE n.name = $v RETURN n.name"
    assert len(client.query_readonly(by_name, params={"v": "o'brien \"ob\""})) == 1
    assert len(client.query_readonly(by_name, params={"v": '"}) MATCH (m) DETACH DELETE m //'})) == 0
    assert client.query_readonly("MATCH (n) RETURN count(n)").records == [[2]]

    # bool, float, None, list and dict all bind.
    r = client.query_readonly(
        "RETURN $b AS b, $f AS f, $n AS n, $l AS l, $m.k AS k",
        params={"b": True, "f": 1.5, "n": None, "l": [1, "a"], "m": {"k": 3}},
    )
    assert r.records == [[True, 1.5, None, [1, "a"], 3]]
    # True == 1 in Python, so check the type: a bool must not arrive as an int.
    assert r.records[0][0] is True


def test_params_refuse_what_cannot_be_bound():
    """A value with no JSON form is a TypeError naming it, not its str()."""
    import pytest

    client = samyama.SamyamaClient.embedded()
    with pytest.raises(TypeError, match=r"\$v"):
        client.query_readonly("RETURN $v", params={"v": object()})
    with pytest.raises(TypeError, match="names must be str"):
        client.query_readonly("RETURN 1", params={1: 1})
    with pytest.raises(TypeError, match=r"\$v.*64-bit"):
        client.query_readonly("RETURN $v", params={"v": 2**70})
    with pytest.raises(RuntimeError):
        client.query_readonly("CREATE (:P {id: $v})", params={"v": 1})


def test_the_mcp_server_binds_values_on_the_real_engine():
    """#2215 end to end: generated tools on a real graph, through FastMCP."""
    import asyncio
    from samyama_mcp.server import SamyamaMCPServer

    client = samyama.SamyamaClient.embedded()
    client.query("CREATE INDEX FOR (a:Acct) ON (a.krid)")
    client.query("CREATE (:Acct {krid: 42, name: $n})", params={"n": "o'brien \"ob\""})
    client.query("CREATE (:Acct {krid: 7, name: 'plain'})")
    server = SamyamaMCPServer(client)

    async def call(name, args):
        result = await server.mcp.call_tool(name, args)
        return result.content[0].text

    async def run():
        tools = {t.name: t for t in await server.mcp.list_tools()}
        # An Integer key is declared as an integer and matches as one; on the
        # old generator it was a string and "42" found nothing (#2292).
        assert tools["get_acct_by_krid"].parameters["properties"]["value"]["type"] == "integer"
        assert '"krid": 42' in await call("get_acct_by_krid", {"value": 42})
        assert '"count": 1' in await call("count_acct", {"filter_property": "krid", "filter_value": "42"})
        # A quote is a character, and a would-be clause is just text.
        assert "o'brien" in await call("search_acct", {"query": "o'brien \"ob"})
        assert await call("search_acct", {"query": '"}) MATCH (m) DETACH DELETE m //'}) == "[]"
        assert "plain" in await call(
            "cypher_query", {"cypher": "MATCH (a:Acct {krid: $k}) RETURN a.name", "params": {"k": 7}}
        )
        for t in tools.values():
            assert t.annotations.model_dump(by_alias=True)["readOnlyHint"] is True, t.name

    asyncio.run(run())
    assert client.query_readonly("MATCH (n) RETURN count(n)").records == [[2]]



def test_a_parameter_nested_too_deep_is_refused_not_a_crash():
    client = samyama.SamyamaClient.embedded()
    deep = []
    inner = deep
    for _ in range(100):
        inner.append([])
        inner = inner[0]
    with pytest.raises(Exception, match="nested more than"):
        client.query("RETURN $v AS v", params={"v": deep})
    loop = []
    loop.append(loop)
    with pytest.raises(Exception, match="nested more than"):
        client.query("RETURN $v AS v", params={"v": loop})
    # 64 deep is still a value.
    ok = 0
    for _ in range(60):
        ok = [ok]
    assert client.query("RETURN $v AS v", params={"v": ok}).records


def _ages(client):
    result = client.query_readonly("MATCH (n:Person) RETURN n.name, n.age ORDER BY n.name")
    return [tuple(row) for row in result.records]


def test_checkpoint_diff_and_rollback():
    """A checkpoint lists what changed since it and undoes it (#2093)."""
    client = samyama.SamyamaClient.embedded()
    client.query('CREATE (n:Person {name: "Alice", age: 30})')

    v = client.checkpoint()
    client.query('MATCH (n:Person {name: "Alice"}) SET n.age = 31')
    client.query('CREATE (n:Person {name: "Bob", age: 25})')

    diff = client.diff_since(v)
    assert diff["from_version"] == v
    assert len(diff["nodes_added"]) == 1
    assert diff["nodes_deleted"] == []
    [change] = diff["property_changes"]
    assert (change["kind"], change["key"], change["old"], change["new"]) == ("node", "age", 30, 31)

    stats = client.rollback_to(v)
    assert stats["nodes_removed"] == 1
    assert stats["properties_reverted"] == 1
    assert stats["failures"] == []
    assert _ages(client) == [("Alice", 30)]

    # Rolled back to, so released.
    assert client.release_checkpoint(v) is False


def test_branch_rolls_back_unless_committed():
    """`with client.branch()` undoes the block unless it commits (#2093)."""
    client = samyama.SamyamaClient.embedded()
    client.query('CREATE (n:Person {name: "Alice", age: 30})')

    with client.branch() as b:
        client.query('MATCH (n:Person) SET n.age = 99')
        assert len(b.diff()["property_changes"]) == 1
    assert not b.open
    assert _ages(client) == [("Alice", 30)]

    with client.branch() as b:
        client.query('MATCH (n:Person) SET n.age = 31')
        b.commit()
    assert _ages(client) == [("Alice", 31)]

    # An exception still rolls back, and is not swallowed.
    try:
        with client.branch():
            client.query('CREATE (n:Person {name: "Bob", age: 25})')
            raise KeyError("boom")
    except KeyError:
        pass
    else:
        raise AssertionError("the exception was suppressed")
    assert _ages(client) == [("Alice", 31)]


def test_checkpoint_refused_on_remote():
    """Checkpoints are embedded-only; a remote client refuses before sending."""
    client = samyama.SamyamaClient.connect("http://127.0.0.1:1")
    try:
        client.checkpoint()
    except RuntimeError as e:
        assert "embedded" in str(e)
    else:
        raise AssertionError("a remote client took a checkpoint")
