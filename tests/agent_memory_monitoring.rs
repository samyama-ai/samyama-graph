//! Agent memory reported apart from domain data (#2243, Smriti spec §13
//! item 5): its bytes come from the same walk as the graph's, so they are a
//! part of it, and grow with what is remembered.

use samyama::agent::memory_labels::{
    agent_memory_use, alert_share_from, memory_node_ids, DEFAULT_ALERT_SHARE,
};
use samyama::agent::smriti::{remember_in, EntityInput, EpisodeInput, RelationInput, RememberInput};
use samyama::graph::{GraphStore, Label, PropertyMap, PropertyValue};

fn episode(i: usize) -> RememberInput {
    RememberInput {
        episode: EpisodeInput {
            session_id: format!("s{}", i % 5),
            content: format!("user{} asked about invoice {}", i % 7, i),
            observed_at: Some(1_700_000_000_000 + i as i64),
            ..EpisodeInput::default()
        },
        entities: vec![
            EntityInput { name: format!("user{}", i % 7), ..EntityInput::default() },
            EntityInput { name: format!("invoice{i}"), ..EntityInput::default() },
        ],
        relations: vec![RelationInput {
            subject: format!("user{}", i % 7),
            relation: "asked_about".into(),
            object: format!("invoice{i}"),
            ..RelationInput::default()
        }],
        embedding: None,
    }
}

/// `domain` people in a chain, then `memory` remembered episodes.
fn store(domain: usize, memory: usize) -> GraphStore {
    let mut s = GraphStore::new();
    let ids: Vec<_> = (0..domain)
        .map(|i| {
            let mut p = PropertyMap::new();
            p.insert("name".into(), PropertyValue::String(format!("person {i}")));
            s.create_node_with_properties("default", vec![Label::new("Person")], p)
        })
        .collect();
    for w in ids.windows(2) {
        s.create_edge(w[0], w[1], "KNOWS").unwrap();
    }
    for i in 0..memory {
        remember_in(&mut s, "default", &episode(i), 1_800_000_000_000).unwrap();
    }
    s
}

#[test]
fn per_node_bytes_sum_to_the_graph_walk() {
    let s = store(300, 40);
    let r = s.memory_report();
    // Every arena slot, live or not: the walk counts an empty slot's `Vec`
    // header too, and it belongs to no node.
    let last = s.all_nodes().iter().map(|n| n.id.as_u64()).max().unwrap();
    let all: usize = (0..=last).map(|i| s.node_memory_bytes(samyama::graph::NodeId::new(i))).sum();
    assert_eq!(all, r.node_versions + r.node_properties + r.node_labels);
}

#[test]
fn agent_memory_is_counted_apart_from_domain_data_and_is_a_part_of_the_graph() {
    let none = store(500, 0);
    assert_eq!(agent_memory_use(&none).nodes, 0);
    assert_eq!(agent_memory_use(&none).bytes, 0, "domain data is not agent memory");

    let s = store(500, 50);
    let used = agent_memory_use(&s);
    assert_eq!(used.nodes, memory_node_ids(&s).len());
    assert!(used.nodes >= 50 + 50, "each episode, its new entity and fact: {used:?}");
    assert!(used.edges > 0, "{used:?}");
    assert!(used.bytes > 0 && used.bytes < s.memory_report().attributed(), "{used:?}");
}

#[test]
fn agent_memory_grows_with_what_is_remembered() {
    let one = agent_memory_use(&store(100, 200)).bytes as f64;
    let two = agent_memory_use(&store(100, 400)).bytes as f64;
    let ratio = two / one;
    assert!((1.7..=2.3).contains(&ratio), "twice the episodes, {ratio:.2}x the bytes");
}

#[test]
fn a_relationship_between_two_memory_nodes_is_counted_once() {
    let mut s = GraphStore::new();
    remember_in(&mut s, "default", &episode(1), 1).unwrap();
    let used = agent_memory_use(&s);
    let distinct: std::collections::HashSet<_> = memory_node_ids(&s)
        .into_iter()
        .flat_map(|id| s.get_outgoing_edges(id).into_iter().chain(s.get_incoming_edges(id)))
        .map(|e| e.id)
        .collect();
    assert_eq!(used.edges, distinct.len());
}

#[test]
fn the_alert_share_is_a_fraction_or_the_default() {
    assert_eq!(alert_share_from(None), DEFAULT_ALERT_SHARE);
    assert_eq!(alert_share_from(Some("0.35")), 0.35);
    assert_eq!(alert_share_from(Some(" 1 ")), 1.0);
    for bad in ["0", "-0.1", "1.5", "lots", ""] {
        assert_eq!(alert_share_from(Some(bad)), DEFAULT_ALERT_SHARE, "{bad:?}");
    }
}
