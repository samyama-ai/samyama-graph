//! The Micro-tier fixture: a 100,000-edge graph, written as a `.sgsnap`
//! (HW-04, #1679).
//!
//! ```text
//! cargo run --release --example micro_tier_snapshot -- --out micro-100k.sgsnap
//! ```
//!
//! Deterministic: the same arguments write the same graph, so a floor
//! measured on one machine can be re-measured on another against the same
//! data. The shape is a small social graph with places, the kind a kiosk or a
//! sensor-adjacent lookup serves:
//!
//! - `Person {id, name, age, score}` -- 20,000 nodes;
//! - `City {id, name}` -- 5,000 nodes;
//! - `KNOWS {since}` Person->Person 75,000, `LIVES_IN` Person->City 20,000
//!   (one each), `VISITED` Person->City 5,000 -- 100,000 edges.
//!
//! With property indexes on `:Person(id)` and `:City(id)`, carried in the
//! snapshot's index catalog, unless `--no-indexes`.
//!
//! `scripts/micro_tier_floor.py` serves it with `--serve-snapshot` in a
//! container held to 512 MB and one core, and reports the floor.

use samyama::graph::{GraphStore, NodeId, PropertyValue};

/// xorshift64*: enough to spread edges, and the same on every platform.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn arg(args: &[String], name: &str, default: &str) -> String {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
        .unwrap_or_else(|| default.to_string())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let out = arg(&args, "--out", "micro-100k.sgsnap");
    let people: usize = arg(&args, "--people", "20000").parse()?;
    let cities: usize = arg(&args, "--cities", "5000").parse()?;
    let knows: usize = arg(&args, "--knows", "75000").parse()?;
    let visited: usize = arg(&args, "--visited", "5000").parse()?;
    let mut rng = Rng(arg(&args, "--seed", "1679").parse::<u64>()?.max(1));

    let mut store = GraphStore::new();
    let t = "default";
    let mut person: Vec<NodeId> = Vec::with_capacity(people);
    for i in 0..people {
        let id = store.create_node("Person");
        store.set_node_property(t, id, "id", PropertyValue::Integer(i as i64))?;
        store.set_node_property(t, id, "name", PropertyValue::String(format!("person-{i}")))?;
        store.set_node_property(
            t,
            id,
            "age",
            PropertyValue::Integer(18 + rng.below(70) as i64),
        )?;
        store.set_node_property(
            t,
            id,
            "score",
            PropertyValue::Float(rng.below(10_000) as f64 / 100.0),
        )?;
        person.push(id);
    }
    let mut city: Vec<NodeId> = Vec::with_capacity(cities);
    for i in 0..cities {
        let id = store.create_node("City");
        store.set_node_property(t, id, "id", PropertyValue::Integer(i as i64))?;
        store.set_node_property(t, id, "name", PropertyValue::String(format!("city-{i}")))?;
        city.push(id);
    }
    for _ in 0..knows {
        let (a, b) = (rng.below(people), rng.below(people));
        let e = store.create_edge(person[a], person[b], "KNOWS")?;
        store.set_edge_property(
            e,
            "since",
            PropertyValue::Integer(1990 + rng.below(35) as i64),
        )?;
    }
    for &p in &person {
        store.create_edge(p, city[rng.below(cities)], "LIVES_IN")?;
    }
    for _ in 0..visited {
        store.create_edge(
            person[rng.below(people)],
            city[rng.below(cities)],
            "VISITED",
        )?;
    }

    // Property indexes on both ids, unless `--no-indexes`. A read-only server
    // cannot create an index -- that is a write -- so the ones it serves with
    // come inside the snapshot's index catalog (#1506). Without them every
    // `{id: $id}` lookup scans the label.
    let indexed = !args.iter().any(|a| a == "--no-indexes");
    if indexed {
        store.create_property_index(&"Person".into(), "id");
        store.create_property_index(&"City".into(), "id");
    }

    let stats = samyama::snapshot::export_tenant(&store, std::fs::File::create(&out)?)?;
    println!(
        "{out}: {} nodes, {} edges, {} bytes, {}",
        stats.node_count,
        stats.edge_count,
        std::fs::metadata(&out)?.len(),
        if indexed {
            "indexed on :Person(id) and :City(id)"
        } else {
            "no indexes"
        }
    );
    Ok(())
}
