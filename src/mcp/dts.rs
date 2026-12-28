//! `samyama://default/sdk/tools.d.ts` (#2220): the session's tools as
//! TypeScript declarations, for a client that has its model write code against
//! the tools (a Code Mode sandbox) rather than call them one at a time.
//! Generated from the definitions `tools/list` sends, so the two cannot differ.

use serde_json::Value as J;

/// What the tools that return rows return.
const ANSWER: &str = "\
/** Rows, cut to the server's row and byte limits. When cut, `resource_uri` pages through the rest. */
export interface Answer {
  columns: string[];
  rows: Record<string, unknown>[];
  /** Rows the answer had. */
  row_count: number;
  /** Rows in `rows`. */
  returned: number;
  truncated: boolean;
  truncated_by?: string;
  resource_uri?: string;
  /** Per column, over every row. */
  summary?: Record<string, unknown>;
}
";

/// The tools whose answer is not rows.
const OTHER_ANSWERS: &[&str] = &["graph_search_tools", super::LAZY_SEARCH, super::READ_RESOURCE];

fn ts_type(schema: &J, indent: usize) -> String {
    if let Some(values) = schema["enum"].as_array() {
        return values.iter().map(J::to_string).collect::<Vec<_>>().join(" | ");
    }
    match schema["type"].as_str() {
        Some("string") => "string".into(),
        Some("integer" | "number") => "number".into(),
        Some("boolean") => "boolean".into(),
        Some("array") => format!("Array<{}>", ts_type(&schema["items"], indent)),
        Some("object") if schema["properties"].is_object() => object(schema, indent),
        Some("object") => "Record<string, unknown>".into(),
        _ => "unknown".into(),
    }
}

fn comment(text: &str) -> String {
    format!("/** {} */", text.replace("*/", "* /"))
}

fn object(schema: &J, indent: usize) -> String {
    let pad = "  ".repeat(indent + 1);
    let required = |name: &str| schema["required"].as_array().is_some_and(|r| r.iter().any(|n| n == name));
    let mut out = String::from("{\n");
    for (name, property) in schema["properties"].as_object().into_iter().flatten() {
        if let Some(d) = property["description"].as_str() {
            out.push_str(&format!("{pad}{}\n", comment(d)));
        }
        let optional = if required(name) { "" } else { "?" };
        out.push_str(&format!("{pad}{name}{optional}: {};\n", ts_type(property, indent + 1)));
    }
    out.push_str(&"  ".repeat(indent));
    out.push('}');
    out
}

/// Declarations for `tools`, as `tools/list` gives them.
pub(super) fn declarations(tools: &[J]) -> String {
    let mut out = String::from(ANSWER);
    for t in tools {
        let name = t["name"].as_str().unwrap_or_default();
        let answer = if OTHER_ANSWERS.contains(&name) { "Record<string, unknown>" } else { "Answer" };
        out.push_str(&format!(
            "\n{}\nexport declare function {name}(args: {}): Promise<{answer}>;\n",
            comment(t["description"].as_str().unwrap_or_default()),
            ts_type(&t["inputSchema"], 0),
        ));
    }
    out
}
