//! End-to-end integration tests for Issue #2649 (`OPT-06` / `OPT-07` / `OPT-09` / `ALGO-14`):
//! - `CALL algo.tdAStar(source, target, depart_ms, config)` on metro timetable / short-turn
//!   transfer routing and periodic lock/tidal windows.
//! - `CALL algo.edgeDisjointPaths(source, target, k, config)` (Suurballe fault-isolated routes)
//!   and `RamalingamRepsSssp` localized dynamic highway wildfire-closure & relief-lane updates.
//! - `CALL opt.rerouteFlow(demands, disruptions, config)` on a Suez / Bab el-Mandeb maritime
//!   chokepoint closure (`wardrop_system_optimal` & `pareto_moo`, plus `mutate` & `write` modes),
//!   verifying `OPT-09` metadata and strictly positive `delay_saved_hrs` over naive herd-rerouting.

use std::collections::HashSet;

use samyama::graph::{GraphStore, Label, PropertyValue};
use samyama::query::executor::record::Value;
use samyama::query::QueryEngine;
use samyama_graph_algorithms::td_routing::RamalingamRepsSssp;

fn rec_i64(val: Option<&Value>) -> i64 {
    match val {
        Some(Value::Property(PropertyValue::Integer(i))) => *i,
        other => panic!("expected integer Value, got {other:?}"),
    }
}

fn rec_f64(val: Option<&Value>) -> f64 {
    match val {
        Some(Value::Property(PropertyValue::Float(f))) => *f,
        Some(Value::Property(PropertyValue::Integer(i))) => *i as f64,
        other => panic!("expected numeric Value, got {other:?}"),
    }
}

fn rec_bool(val: Option<&Value>) -> bool {
    match val {
        Some(Value::Property(PropertyValue::Boolean(b))) => *b,
        other => panic!("expected bool Value, got {other:?}"),
    }
}

fn rec_str(val: Option<&Value>) -> String {
    match val {
        Some(Value::Property(PropertyValue::String(s))) => s.clone(),
        other => panic!("expected string Value, got {other:?}"),
    }
}

fn rec_u64_vec(val: Option<&Value>) -> Vec<u64> {
    match val {
        Some(Value::Property(PropertyValue::Array(items))) => items
            .iter()
            .map(|pv| match pv {
                PropertyValue::Integer(i) => *i as u64,
                other => panic!("expected integer array item, got {other:?}"),
            })
            .collect(),
        other => panic!("expected array Value, got {other:?}"),
    }
}

#[test]
fn metro_timetable_short_turn_and_constraint_masked_td_astar() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // 4-station metro network:
    // Direct express A -> D departs only at t=1_800_000 (30 min) or non-electrified diesel spur.
    // Short-turn transfer A -> B -> C -> D has electrified trains departing t=60_000 -> 300_000,
    // 360_000 -> 600_000, 660_000 -> 900_000 (arrives at 15 min!).
    let a = store.create_node("Station");
    let b = store.create_node("Station");
    let c = store.create_node("Station");
    let d = store.create_node("Station");
    for (nid, lat, lon) in [
        (a, 12.9716, 77.5946),
        (b, 12.9750, 77.6050),
        (c, 12.9780, 77.6200),
        (d, 12.9850, 77.6400),
    ] {
        store
            .set_node_property("default", nid, "lat", PropertyValue::Float(lat))
            .unwrap();
        store
            .set_node_property("default", nid, "lon", PropertyValue::Float(lon))
            .unwrap();
    }

    // Diesel freight bypass A -> D (fast 400s, NOT electrified)
    let e_diesel = store.create_edge(a, d, "TRACK").unwrap();
    store
        .set_edge_property(e_diesel, "base_cost_sec", PropertyValue::Float(400.0))
        .unwrap();
    store
        .set_edge_property(e_diesel, "electrified", PropertyValue::Boolean(false))
        .unwrap();

    // Late electrified express A -> D (timetable trip at 30 min = 1_800_000 -> 2_400_000)
    let e_express = store.create_edge(a, d, "TRACK").unwrap();
    store
        .set_edge_property(e_express, "electrified", PropertyValue::Boolean(true))
        .unwrap();
    store
        .set_edge_property(
            e_express,
            "timetable",
            PropertyValue::Array(vec![PropertyValue::Array(vec![
                PropertyValue::Integer(1_800_000),
                PropertyValue::Integer(2_400_000),
            ])]),
        )
        .unwrap();

    // Short-turn transfer chain A -> B -> C -> D (all electrified)
    let mk_trip_edge =
        |s: &mut GraphStore, u, v, trips: &[(i64, i64)]| -> u64 {
            let eid = s.create_edge(u, v, "TRACK").unwrap();
            s.set_edge_property(eid, "electrified", PropertyValue::Boolean(true))
                .unwrap();
            let arr = trips
                .iter()
                .map(|&(dep, arr)| {
                    PropertyValue::Array(vec![
                        PropertyValue::Integer(dep),
                        PropertyValue::Integer(arr),
                    ])
                })
                .collect();
            s.set_edge_property(eid, "timetable", PropertyValue::Array(arr))
                .unwrap();
            eid.as_u64()
        };

    let e_ab = mk_trip_edge(&mut store, a, b, &[(60_000, 300_000), (660_000, 900_000)]);
    let e_bc = mk_trip_edge(&mut store, b, c, &[(360_000, 600_000), (960_000, 1_200_000)]);
    let _e_cd = mk_trip_edge(&mut store, c, d, &[(660_000, 900_000), (1_260_000, 1_500_000)]);

    // 1. With `electrified_only: true` departing at t=0, diesel bypass is pruned and
    //    short-turn transfer arrives at 900_000 ms (vs 2_400_000 ms on late express).
    let q1 = format!(
        "CALL algo.tdAStar({}, {}, 0, {{edgeType: 'TRACK', electrified_only: true}}) \
         YIELD path, arrive_ms, wait_sec",
        a.as_u64(),
        d.as_u64()
    );
    let r1 = engine.execute(&q1, &store).unwrap();
    assert_eq!(r1.records.len(), 1);
    assert_eq!(
        rec_u64_vec(r1.records[0].get("path")),
        vec![a.as_u64(), b.as_u64(), c.as_u64(), d.as_u64()]
    );
    assert_eq!(rec_i64(r1.records[0].get("arrive_ms")), 900_000);
    // Waits: 60s at A + 60s at B + 60s at C = 180s
    assert!((rec_f64(r1.records[0].get("wait_sec")) - 180.0).abs() < 1e-6);

    // 2. Dynamic `avoidEdges`: if segment B->C is disrupted, `algo.tdAStar` reroutes onto
    //    the electrified express arriving at 2_400_000 ms without mutating topology.
    let q2 = format!(
        "CALL algo.tdAStar({}, {}, 0, {{edgeType: 'TRACK', electrified_only: true, avoidEdges: [{}]}}) \
         YIELD path, arrive_ms",
        a.as_u64(),
        d.as_u64(),
        e_bc
    );
    let r2 = engine.execute(&q2, &store).unwrap();
    assert_eq!(r2.records.len(), 1);
    assert_eq!(
        rec_u64_vec(r2.records[0].get("path")),
        vec![a.as_u64(), d.as_u64()]
    );
    assert_eq!(rec_i64(r2.records[0].get("arrive_ms")), 2_400_000);
    let _ = e_ab;
}

#[test]
fn wildfire_highway_evacuation_suurballe_disjoint_and_ramalingam_reps_dynamic_sssp() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // Wildfire evacuation network (`wildfire-evac-kg` style):
    // Town T (src) -> Safe Shelter S (dst) across 3 independent valley corridors plus a
    // shared bridge trap (T -> X -> Y -> S and T -> W -> X -> Y -> Z -> S) to verify Suurballe's
    // residual negative-edge augmentation splits trap edges into truly edge-disjoint routes!
    let t = store.create_node("Junction");
    let x = store.create_node("Junction");
    let y = store.create_node("Junction");
    let w = store.create_node("Junction");
    let z = store.create_node("Junction");
    let r = store.create_node("Junction");
    let s = store.create_node("Shelter");

    let mut raw_edges = Vec::new();
    let mut add_hwy = |st: &mut GraphStore, u, v, sec: f64| -> u64 {
        let eid = st.create_edge(u, v, "HIGHWAY").unwrap();
        st.set_edge_property(eid, "base_cost_sec", PropertyValue::Float(sec))
            .unwrap();
        raw_edges.push((eid.as_u64(), u.as_u64(), v.as_u64(), sec));
        eid.as_u64()
    };

    // Suurballe trap topology + 3rd independent ridge route T -> R -> S:
    // Greedy shortest path is T -> X -> Y -> S (10 + 10 + 10 = 30), which blocks BOTH
    // T -> X -> Z -> S and T -> W -> Y -> S unless X -> Y is reversed by Suurballe!
    let e_tx = add_hwy(&mut store, t, x, 10.0);
    let e_xy = add_hwy(&mut store, x, y, 10.0);
    let _e_ys = add_hwy(&mut store, y, s, 10.0);
    let _e_tw = add_hwy(&mut store, t, w, 15.0);
    let _e_wy = add_hwy(&mut store, w, y, 15.0);
    let _e_xz = add_hwy(&mut store, x, z, 15.0);
    let _e_zs = add_hwy(&mut store, z, s, 15.0);
    let e_tr = add_hwy(&mut store, t, r, 40.0);
    let _e_rs = add_hwy(&mut store, r, s, 40.0);

    let q = format!(
        "CALL algo.edgeDisjointPaths({}, {}, 3, {{edgeType: 'HIGHWAY'}}) \
         YIELD rank, path, edge_ids, cost",
        t.as_u64(),
        s.as_u64()
    );
    let res = engine.execute(&q, &store).unwrap();
    // Must discover ALL 3 edge-disjoint evacuation corridors (greedy path-removal would only find 2!)
    assert_eq!(res.records.len(), 3);

    let mut seen_edges = HashSet::new();
    let mut total_cost = 0.0;
    for rec in &res.records {
        let p = rec_u64_vec(rec.get("path"));
        assert_eq!(p.first().copied(), Some(t.as_u64()));
        assert_eq!(p.last().copied(), Some(s.as_u64()));
        let eids = rec_u64_vec(rec.get("edge_ids"));
        for eid in eids {
            assert!(
                seen_edges.insert(eid),
                "Suurballe routes must share zero edges (duplicate edge {eid})"
            );
        }
        total_cost += rec_f64(rec.get("cost"));
    }
    // Optimal 3 disjoint routes: (T->X->Z->S = 40) + (T->W->Y->S = 40) + (T->R->S = 80) = 160
    assert!((total_cost - 160.0).abs() < 1e-6);

    // Verify Ramalingam-Reps incremental dynamic SSSP under fire closure (weight increase on T->X
    // and X->Y) and emergency contraflow relief lane opening (weight decrease on T->R):
    let mut rr = RamalingamRepsSssp::build(&raw_edges, t.as_u64());
    assert_eq!(rr.distance_to(s.as_u64()), Some(30.0));

    // Wildfire overtakes bridge X->Y (cost jumps 10 -> 5000) and T->X (10 -> 5000):
    rr.update_edge_weight(e_xy, 5_000.0);
    rr.update_edge_weight(e_tx, 5_000.0);
    // Shortest route shifts to T -> W -> Y -> S = 15 + 15 + 10 = 40.0
    assert_eq!(rr.distance_to(s.as_u64()), Some(40.0));

    // Emergency contraflow relief lane opens on ridge T->R (40 -> 5) and R->S stays 40 -> 45,
    // then contraflow speeds T->R to 5 and we add fast spur R->S via update:
    let touched = rr.update_edge_weight(e_tr, 5.0);
    assert!(touched >= 1);
    assert_eq!(rr.distance_to(r.as_u64()), Some(5.0));
}

#[test]
fn maritime_chokepoint_reroute_flow_wardrop_pareto_and_write_mode() {
    let mut store = GraphStore::new();
    let engine = QueryEngine::new();

    // Maritime corridor network (`maritime-ais-corridor-kg` Suez / Bab el-Mandeb closure):
    // Asia Hub (A) -> Europe Hub (E) with 3 shipping corridors:
    // 1. Suez Canal (A -> SUEZ -> E): fast, NOW CLOSED by disruption!
    // 2. Cape of Good Hope Tight Strait (A -> CAPE_NEAR -> E): moderate transit (36_000s),
    //    tight port/bunkering capacity (200 TEU/hr) — if ALL 500 TEU/hr herd onto it, BPR quartic
    //    queueing explodes `(500/200)^4 * 0.15`!
    // 3. Cape Deep-Ocean + Arctic/Rail Multimodal corridors:
    //    - Deep-Ocean Green Slow-Steam (A -> OCEAN -> E): capacity 600 TEU/hr, low emissions (4.0),
    //      slightly longer transit (42_000s), moderate cold-chain risk (0.04).
    //    - Cold-Chain Reefer Express Corridor (A -> REEFER -> E): capacity 400 TEU/hr,
    //      fast transit (38_000s), higher fuel/emissions (18.0), ultra-low cold-chain SLA risk (0.002).
    let asia = store.create_node("Port");
    let suez = store.create_node("Chokepoint");
    let cape_near = store.create_node("Waypoint");
    let ocean = store.create_node("Waypoint");
    let reefer = store.create_node("Waypoint");
    let europe = store.create_node("Port");

    let mk_lane = |st: &mut GraphStore,
                   u,
                   v,
                   cost_sec: f64,
                   cap: f64,
                   emissions: f64,
                   cc_risk: f64|
     -> u64 {
        let eid = st.create_edge(u, v, "SEA_LANE").unwrap();
        st.set_edge_property(eid, "base_cost_sec", PropertyValue::Float(cost_sec))
            .unwrap();
        st.set_edge_property(eid, "capacity", PropertyValue::Float(cap))
            .unwrap();
        st.set_edge_property(eid, "emissions", PropertyValue::Float(emissions))
            .unwrap();
        st.set_edge_property(eid, "cold_chain_risk", PropertyValue::Float(cc_risk))
            .unwrap();
        eid.as_u64()
    };

    let e_suez_1 = mk_lane(&mut store, asia, suez, 15_000.0, 800.0, 6.0, 0.005);
    let _e_suez_2 = mk_lane(&mut store, suez, europe, 15_000.0, 800.0, 6.0, 0.005);

    let _e_cape_1 = mk_lane(&mut store, asia, cape_near, 18_000.0, 200.0, 9.0, 0.02);
    let _e_cape_2 = mk_lane(&mut store, cape_near, europe, 18_000.0, 200.0, 9.0, 0.02);

    let _e_ocean_1 = mk_lane(&mut store, asia, ocean, 21_000.0, 600.0, 4.0, 0.04);
    let _e_ocean_2 = mk_lane(&mut store, ocean, europe, 21_000.0, 600.0, 4.0, 0.04);

    let _e_reef_1 = mk_lane(&mut store, asia, reefer, 19_000.0, 400.0, 18.0, 0.002);
    let _e_reef_2 = mk_lane(&mut store, reefer, europe, 19_000.0, 400.0, 18.0, 0.002);

    // 1. Wardrop System-Optimal multi-commodity traffic assignment (`OPT-07` + `OPT-09`):
    //    500 TEU/hr diverted off closed Suez (`e_suez_1`).
    //    Naive single-path herd rerouting dumps all 500 TEU/hr onto `CAPE_NEAR` (cap 200),
    //    causing severe secondary congestion; Frank-Wolfe splits flow across `CAPE_NEAR`,
    //    `REEFER`, and `OCEAN`!
    let q_wardrop = format!(
        "CALL opt.rerouteFlow(\
            [{{origin: {}, destination: {}, flow: 500.0, cold_chain_priority: 1.5}}], \
            [{{edge_id: {}, kind: 'closed'}}], \
            {{edgeType: 'SEA_LANE', objective: 'wardrop_system_optimal', candidatePathsK: 4}}\
         ) YIELD path, assigned_flow, share_pct, feasible, naive_herd_delay_hrs, rerouted_delay_hrs, delay_saved_hrs, total_time_ms",
        asia.as_u64(),
        europe.as_u64(),
        e_suez_1
    );
    let res_w = engine.execute(&q_wardrop, &store).unwrap();
    assert!(
        res_w.records.len() >= 2,
        "Frank-Wolfe must split 500 TEU/hr across >= 2 corridors to prevent secondary Cape bottleneck"
    );
    let total_assigned: f64 = res_w
        .records
        .iter()
        .map(|r| rec_f64(r.get("assigned_flow")))
        .sum();
    assert!((total_assigned - 500.0).abs() < 1e-3);
    assert!(rec_bool(res_w.records[0].get("feasible")));
    let naive_hrs = rec_f64(res_w.records[0].get("naive_herd_delay_hrs"));
    let rerouted_hrs = rec_f64(res_w.records[0].get("rerouted_delay_hrs"));
    let saved_hrs = rec_f64(res_w.records[0].get("delay_saved_hrs"));
    assert!(
        saved_hrs > 500.0 && rerouted_hrs < naive_hrs,
        "expected substantial delay saved over herd-rerouting: naive={naive_hrs}, rerouted={rerouted_hrs}, saved={saved_hrs}"
    );
    // Ensure closed Suez waypoint is absent from all assigned paths
    for r in &res_w.records {
        let p = rec_u64_vec(r.get("path"));
        assert!(!p.contains(&suez.as_u64()));
    }

    // 2. Multi-Objective Pareto (`pareto_moo` non-dominated sorting of a fixed set of splits) + `write` mode
    //    materializing `:REROUTE_CANDIDATE {flow, delta_eta_sec, pareto_profile}` relationships!
    let q_pareto_write = format!(
        "CALL opt.rerouteFlow(\
            [{{origin: {}, destination: {}, flow: 450.0, cold_chain_priority: 2.0}}], \
            [{{edge_id: {}, kind: 'closed'}}], \
            {{edgeType: 'SEA_LANE', objective: 'pareto_moo', mode: 'write', candidatePathsK: 4}}\
         ) YIELD pareto_profile, assigned_flow, delta_eta_sec",
        asia.as_u64(),
        europe.as_u64(),
        e_suez_1
    );
    // Read-only `execute` must reject `mode: 'write'`!
    assert!(engine.execute(&q_pareto_write, &store).is_err());

    let res_pw = engine
        .execute_mut(&q_pareto_write, &mut store, "default")
        .unwrap();
    assert!(!res_pw.records.is_empty());
    let profiles: Vec<String> = res_pw
        .records
        .iter()
        .map(|r| rec_str(r.get("pareto_profile")))
        .collect();
    assert!(
        profiles
            .iter()
            .any(|p| p == "knee" || p == "min_delay" || p == "min_emissions" || p == "min_sla_risk"),
        "unexpected Pareto profiles: {profiles:?}"
    );

    // Verify `:REROUTE_CANDIDATE` relationships were materialized in the graph store!
    let check_edges = engine
        .execute(
            "MATCH (a:Port)-[r:REROUTE_CANDIDATE]->(b:Port) RETURN r.flow AS flow, r.pareto_profile AS profile",
            &store,
        )
        .unwrap();
    assert_eq!(check_edges.records.len(), res_pw.records.len());
    let _ = Label::new("Port");
}

#[test]
fn td_astar_100k_edge_regional_network_latency() {
    use std::collections::HashMap;
    use std::time::Instant;
    use samyama_graph_algorithms::td_routing::{
        td_astar, EdgeTimeProfile, TdEdge, TdQueryConfig, TdRoutingGraph,
    };

    // 160 x 160 = 25,600 nodes, 4 directed grid neighbors/node = ~101,760 directed road edges
    let side = 160usize;
    let n_nodes = side * side;
    let node_ids: Vec<u64> = (0..n_nodes as u64).collect();
    let mut coords = HashMap::with_capacity(n_nodes);
    let mut edges = Vec::with_capacity(n_nodes * 4);
    let mut eid = 0u64;
    for r in 0..side {
        for c in 0..side {
            let u = (r * side + c) as u64;
            let lat = 12.80 + (r as f64) * 0.002;
            let lon = 77.40 + (c as f64) * 0.002;
            coords.insert(u, (lat, lon));
            for (dr, dc) in [(0isize, 1isize), (1, 0), (0, -1), (-1, 0)] {
                let nr = r as isize + dr;
                let nc = c as isize + dc;
                if nr >= 0 && nr < side as isize && nc >= 0 && nc < side as isize {
                    let v = (nr as usize * side + nc as usize) as u64;
                    let base_sec = 18.0 + ((u + v) % 7) as f64;
                    edges.push(TdEdge {
                        edge_id: eid,
                        source: u,
                        target: v,
                        profile: EdgeTimeProfile::ConstantSec(base_sec),
                        max_draft_m: None,
                        max_axle_load: Some(40.0),
                        electrified: true,
                        cold_chain_capable: true,
                    });
                    eid += 1;
                }
            }
        }
    }
    assert!(edges.len() >= 100_000, "expected >= 100k edges, got {}", edges.len());
    let g = TdRoutingGraph::from_edges(&node_ids, edges, coords);
    let cfg = TdQueryConfig::default();

    let mut samples_us = Vec::with_capacity(20);
    let mut most_expanded = 0usize;
    for q in 0..20usize {
        let src = (q * 161) as u64;
        let dst = (n_nodes - 1 - q * 159) as u64;
        let t0 = Instant::now();
        let route = td_astar(&g, src, dst, 0, &cfg).expect("grid route exists");
        samples_us.push(t0.elapsed().as_secs_f64() * 1e6);
        assert!(route.node_path.len() > 100);
        most_expanded = most_expanded.max(route.nodes_expanded);
    }
    samples_us.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let slowest_ms = samples_us[samples_us.len() - 1] / 1_000.0;
    let median_ms = samples_us[samples_us.len() / 2] / 1_000.0;
    eprintln!(
        "[#2649 100k-edge td_astar] edges={} median={:.3} ms slowest={:.3} ms most_expanded={}",
        eid, median_ms, slowest_ms, most_expanded
    );
    // The slowest query is held to the work it does, which is the same on every
    // machine. Its time is not: on a busy one a single query was measured at
    // 72 ms against 8 ms idle. The time budget is on the median.
    assert!(
        most_expanded <= n_nodes,
        "a query expanded {most_expanded} nodes of {n_nodes}: some more than once"
    );
    let limit_ms = if cfg!(debug_assertions) { 50.0 } else { 5.0 };
    assert!(
        median_ms < limit_ms,
        "100k-edge td_astar median={median_ms:.3} ms exceeded {limit_ms} ms budget"
    );
}
