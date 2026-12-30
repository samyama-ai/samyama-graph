//! How well the cost planner's first choice does on the three diagram
//! templates (#2807): run every candidate plan for real (`CYPHER planner=cost
//! plan=1..=K`) and compare the work of plan 1 with the cheapest.
//!
//! Uses only APIs that exist before #2807, so the same file measures a build
//! that ranks candidates by estimated output rows and one that ranks them by
//! estimated work:
//!
//!   cargo run --release --example cost_planner_ranking

use samyama::graph::{GraphStore, Label};
use samyama::query::executor::plan_stability::evaluate_oracle_regret_grid;

/// One graph with every label and relationship type the three templates use,
/// with a skewed `KNOWS` (a few hubs) so plan choice matters.
fn graph() -> GraphStore {
    let mut s = GraphStore::new();
    for (label, prop) in [("Person", "score"), ("Message", "length"), ("Tag", "rank")] {
        let _ = s.create_property_index(&Label::new(label), prop);
    }
    let node = |s: &mut GraphStore, label: &str, id: i64, prop: &str, v: i64| {
        let n = s.create_node(label);
        let _ = s.set_node_property("default", n, "id", id);
        let _ = s.set_node_property("default", n, prop, v);
        n
    };
    let persons: Vec<_> = (0..120)
        .map(|i| node(&mut s, "Person", i, "score", i * 10))
        .collect();
    let tags: Vec<_> = (0..40)
        .map(|i| node(&mut s, "Tag", i, "rank", i * 5))
        .collect();
    let messages: Vec<_> = (0..360)
        .map(|i| node(&mut s, "Message", i, "length", (i % 80) * 5))
        .collect();
    let companies: Vec<_> = (0..12)
        .map(|i| node(&mut s, "Company", i, "size", i))
        .collect();
    let cities: Vec<_> = (0..4).map(|i| node(&mut s, "City", i, "pop", i)).collect();

    for (i, &p) in persons.iter().enumerate() {
        let fanout = if i < 6 { 45 } else { 2 };
        for k in 1..=fanout {
            let q = persons[(i + k * 2) % persons.len()];
            if q != p {
                let _ = s.create_edge(p, q, "KNOWS");
            }
        }
        for k in 0..3 {
            let _ = s.create_edge(p, tags[(i * 7 + k * 11) % tags.len()], "HAS_INTEREST");
        }
        let _ = s.create_edge(p, companies[i % companies.len()], "WORKS_AT");
    }
    for (i, &m) in messages.iter().enumerate() {
        let _ = s.create_edge(m, persons[(i * 5) % persons.len()], "HAS_CREATOR");
        let _ = s.create_edge(m, tags[(i * 3) % tags.len()], "HAS_TAG");
    }
    for (i, &c) in companies.iter().enumerate() {
        let _ = s.create_edge(c, cities[i % cities.len()], "IS_LOCATED_IN");
    }
    s
}

fn grid(template: &str, xs: &[i64], ys: &[i64]) -> Vec<Vec<String>> {
    ys.iter()
        .map(|y| {
            xs.iter()
                .map(|x| {
                    template
                        .replace("{x}", &x.to_string())
                        .replace("{y}", &y.to_string())
                })
                .collect()
        })
        .collect()
}

fn main() {
    let store = graph();
    let templates = [
        (
            "IC-2 chain",
            "MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Message) \
             WHERE p.score <= {x} AND m.length <= {y} RETURN p.id, m.id",
            [10i64, 300, 1200],
            [10i64, 180, 400],
        ),
        (
            "cyclic triangle + tag",
            "MATCH (p:Person)-[:KNOWS]->(f:Person)-[:HAS_INTEREST]->(t:Tag), (p)-[:HAS_INTEREST]->(t) \
             WHERE p.score <= {x} AND t.rank <= {y} RETURN p.id, f.id, t.id",
            [10, 300, 1200],
            [5, 60, 200],
        ),
        (
            "BI-6 complex",
            "MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t:Tag), \
                   (p)-[:WORKS_AT]->(c:Company)-[:IS_LOCATED_IN]->(city:City), (f)-[:HAS_INTEREST]->(t) \
             WHERE p.score <= {x} AND t.rank <= {y} RETURN p.id, m.id, c.id",
            [10, 300, 1200],
            [5, 60, 200],
        ),
    ];
    println!("template                 cells  plans  plan-1-is-best  mean-regret  p95  max");
    for (name, q, xs, ys) in templates {
        let r = evaluate_oracle_regret_grid(&store, &grid(q, &xs, &ys)).expect(name);
        println!(
            "{name:<24} {:>5}  {:>5}  {:>13.0}%  {:>11.3}  {:.3}  {:.3}",
            r.total_cells,
            r.max_forceable_plans_seen,
            r.oracle_optimal_agreement_rate * 100.0,
            r.mean_work_regret,
            r.p95_work_regret,
            r.max_work_regret
        );
    }
}
