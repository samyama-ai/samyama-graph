"""The literal and parameter helpers behind the LangChain and LlamaIndex
adapters (#1285). Pure Python: runs on every pull request.

These carry text from documents and model output into Cypher, so the cases
that matter are the hostile ones: a quote that would end a string, a backtick
that would end a name, a ``$`` that is not a parameter.
"""

import math

import pytest

from samyama_integrations._cypher import (
    identifier,
    inline_params,
    literal,
    rows,
    scalar_properties,
    type_name,
)


def test_scalars():
    assert literal(None) == "null"
    assert literal(True) == "true"
    assert literal(False) == "false"
    assert literal(0) == "0"
    assert literal(-12) == "-12"
    assert literal(1.5) == "1.5"
    assert literal("plain") == "'plain'"


def test_bool_is_not_written_as_an_integer():
    # bool subclasses int; written as 1 it would compare equal to 1 and
    # never to true.
    assert literal(True) != "1"


def test_string_escapes_cannot_end_the_literal():
    assert literal("it's") == "'it\\'s'"
    assert literal("a\\'b") == "'a\\\\\\'b'"
    assert literal("x' OR 1=1 //") == "'x\\' OR 1=1 //'"
    assert literal("line1\nline2\r\t") == "'line1\\nline2\\r\\t'"


def test_nested_lists_and_maps():
    assert literal([1, "a", None, [True]]) == "[1, 'a', null, [true]]"
    assert literal({"k": 1, "it's": "v"}) == "{`k`: 1, `it's`: 'v'}"
    assert literal(()) == "[]"
    assert literal({}) == "{}"


def test_values_without_a_literal_are_refused_not_stringified():
    with pytest.raises(TypeError):
        literal(object())
    with pytest.raises(TypeError):
        literal({1: "non-string key"})
    with pytest.raises(ValueError):
        literal(math.nan)
    with pytest.raises(ValueError):
        literal(math.inf)


def test_identifier_backticks_and_doubles_backticks():
    assert identifier("Person") == "`Person`"
    assert identifier("works at") == "`works at`"
    assert identifier("a`) DETACH DELETE (n") == "`a``) DETACH DELETE (n`"
    with pytest.raises(ValueError):
        identifier("")
    with pytest.raises(ValueError):
        identifier(None)  # type: ignore[arg-type]


def test_inline_params_replaces_parameters():
    q = inline_params("MATCH (n {name: $name, age: $age}) RETURN n", {"name": "O'Neil", "age": 3})
    assert q == "MATCH (n {name: 'O\\'Neil', age: 3}) RETURN n"


def test_inline_params_leaves_dollars_in_strings_names_and_comments():
    q = "RETURN '$x' AS a, \"$x\" AS b, n.`$x` AS c, $x AS d // $x\n/* $x */"
    out = inline_params(q, {"x": 1})
    assert out == "RETURN '$x' AS a, \"$x\" AS b, n.`$x` AS c, 1 AS d // $x\n/* $x */"


def test_inline_params_handles_escaped_quotes_and_doubled_backticks():
    q = "RETURN 'a\\'$x' AS s, n.`a``$x` AS t, $x AS u"
    assert inline_params(q, {"x": 2}) == "RETURN 'a\\'$x' AS s, n.`a``$x` AS t, 2 AS u"


def test_a_parameter_value_cannot_inject():
    q = inline_params("MATCH (n) WHERE n.name = $v RETURN n", {"v": "x' OR true RETURN n //"})
    assert q == "MATCH (n) WHERE n.name = 'x\\' OR true RETURN n //' RETURN n"


def test_missing_parameter_is_an_error_not_an_unbound_name():
    with pytest.raises(KeyError):
        inline_params("RETURN $missing", {"other": 1})


def test_no_params_returns_the_query_unchanged():
    assert inline_params("RETURN $x", None) == "RETURN $x"
    assert inline_params("RETURN $x", {}) == "RETURN $x"


def test_scalar_properties_drops_what_cannot_be_written():
    kept = scalar_properties({"a": 1, "b": object(), "c": math.nan, "": 1, "d": [1, 2]})
    assert kept == {"a": 1, "d": [1, 2]}


def test_type_names_match_neo4j_structured_schema():
    assert [type_name(v) for v in (True, 1, 1.0, "s", [1], {"a": 1})] == [
        "BOOLEAN", "INTEGER", "FLOAT", "STRING", "LIST", "MAP",
    ]


def test_rows_keys_records_by_column():
    class Result:
        columns = ["a", "b"]
        records = [[1, 2], [3, 4]]

    assert rows(Result()) == [{"a": 1, "b": 2}, {"a": 3, "b": 4}]
