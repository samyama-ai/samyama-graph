//! `headway_knockon` when several delays meet on one edge: from several
//! disruptions, by several ways, and at the end of a long chain (#2648).

use samyama_graph_algorithms::cascade::{
    simulate_cascade, CascadeConfig, CascadeDisruption, CascadeEdgeSpec, CascadeEntityKind,
    CascadeModel, CascadeNetwork, CascadePrediction, DisruptionKind,
};

/// `(id, from, to, travel seconds, buffer seconds)`.
type Track = (u64, u64, u64, f64, f64);
/// `(track id, delay, start seconds, duration seconds)`; a duration of 0 never ends.
type Late = (u64, f64, f64, f64);

fn run(tracks: &[Track], late: &[Late], horizons_sec: &[u64]) -> Vec<CascadePrediction> {
    let specs: Vec<_> = tracks
        .iter()
        .map(
            |&(edge_id, source_node_id, target_node_id, base_cost_sec, headway_buffer_sec)| {
                CascadeEdgeSpec {
                    edge_id,
                    source_node_id,
                    target_node_id,
                    base_cost_sec,
                    capacity_per_hr: 1800.0,
                    flow_per_hr: 900.0,
                    storage_limit: 1e9,
                    headway_buffer_sec,
                }
            },
        )
        .collect();
    let late: Vec<_> = late
        .iter()
        .map(|&(target_id, value, start, duration)| CascadeDisruption {
            target_id,
            target_kind: CascadeEntityKind::Edge,
            kind: DisruptionKind::AddedDelaySec,
            value,
            start_ms: (start * 1e3) as i64,
            duration_ms: (duration * 1e3) as i64,
        })
        .collect();
    let config = CascadeConfig {
        model: CascadeModel::HeadwayKnockon,
        horizons_sec: horizons_sec.to_vec(),
        ..Default::default()
    };
    simulate_cascade(&CascadeNetwork::from_edges(&[], &specs), &late, &config)
}

/// `(delay, onset, path)` of one track at one horizon.
fn at(out: &[CascadePrediction], horizon: u64, track: u64) -> Option<(f64, f64, Vec<u64>)> {
    out.iter()
        .find(|p| p.horizon_sec == horizon && p.entity_id == track)
        .map(|p| (p.predicted_delay_sec, p.onset_sec, p.causal_path.clone()))
}

fn line(tracks: u64) -> Vec<Track> {
    (1..=tracks).map(|i| (i, i, i + 1, 60.0, 0.0)).collect()
}

#[test]
fn a_larger_delay_on_its_way_does_not_hide_the_one_already_there() {
    let out = run(
        &line(6),
        &[(5, 100.0, 0.0, 0.0), (1, 1_800.0, 0.0, 0.0)],
        &[60, 3_600],
    );
    assert_eq!(at(&out, 60, 5), Some((100.0, 0.0, vec![5])));
    assert_eq!(at(&out, 60, 6), Some((100.0, 60.0, vec![5, 6])));
    assert_eq!(
        at(&out, 3_600, 6),
        Some((1_800.0, 300.0, vec![1, 2, 3, 4, 5, 6]))
    );
}

/// The short way to track 5 has a buffer of 590 seconds and the long way none.
#[test]
fn a_longer_way_with_smaller_buffers_raises_the_delay_when_it_arrives() {
    let tracks = [
        (1, 1, 2, 60.0, 0.0),
        (2, 2, 4, 60.0, 590.0),
        (3, 2, 3, 60.0, 0.0),
        (4, 3, 4, 60.0, 0.0),
        (5, 4, 5, 60.0, 0.0),
    ];
    let out = run(&tracks, &[(1, 600.0, 0.0, 0.0)], &[120, 180]);
    assert_eq!(at(&out, 120, 5), Some((10.0, 120.0, vec![1, 2, 5])));
    assert_eq!(at(&out, 180, 5), Some((600.0, 180.0, vec![1, 3, 4, 5])));
}

#[test]
fn a_long_path_keeps_the_disruption_and_loses_its_middle() {
    let out = run(&line(80), &[(1, 600.0, 0.0, 0.0)], &[7_200]);
    let path_of = |track| at(&out, 7_200, track).unwrap().2;
    assert_eq!(path_of(65), (1..=65).collect::<Vec<_>>(), "65 ids fit");
    let mut cut = vec![1];
    cut.extend(17..=80);
    assert_eq!(path_of(80), cut);
}

/// The other models share the path; here a queue backs up an 80-track line.
#[test]
fn a_long_path_of_a_backed_up_queue_starts_at_the_closed_station() {
    let specs: Vec<_> = (1..=80)
        .map(|i| CascadeEdgeSpec {
            edge_id: 1_000 + i,
            source_node_id: i,
            target_node_id: i + 1,
            base_cost_sec: 60.0,
            capacity_per_hr: 1800.0,
            flow_per_hr: 1700.0,
            storage_limit: 1.0,
            headway_buffer_sec: 0.0,
        })
        .collect();
    let closed = [CascadeDisruption {
        target_id: 81,
        target_kind: CascadeEntityKind::Node,
        kind: DisruptionKind::Closed,
        value: 0.0,
        start_ms: 0,
        duration_ms: 0,
    }];
    let config = CascadeConfig {
        model: CascadeModel::BprSpillback,
        horizons_sec: vec![36_000],
        ..Default::default()
    };
    let out = simulate_cascade(&CascadeNetwork::from_edges(&[], &specs), &closed, &config);
    let mut cut = vec![81];
    cut.extend((1_001..=1_064).rev());
    assert_eq!(at(&out, 36_000, 1_001).unwrap().2, cut);
    assert_eq!(at(&out, 36_000, 1_079).unwrap().2, [81, 1_080, 1_079]);
}

/// A small generator, so a failing case can be named by its seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
    fn pick(&mut self, from: &[f64]) -> f64 {
        from[self.below(from.len() as u64) as usize]
    }
}

/// One walk of a delay: `(arrival, delay, end, tracks)`.
type Walk = (f64, f64, f64, Vec<u64>);

/// Every walk of a delay from where it is until it is absorbed or `last` is passed.
fn walk_all(tracks: &[Track], here: Walk, last: f64, out: &mut Vec<Walk>) {
    let (arrival, delay, end, path) = here.clone();
    if arrival > last || delay <= 0.5 {
        return;
    }
    out.push(here);
    let on = tracks.iter().find(|t| Some(&t.0) == path.last()).unwrap();
    for next in tracks.iter().filter(|t| t.1 == on.2) {
        let left = delay - next.4;
        let mut longer = path.clone();
        longer.push(next.0);
        walk_all(
            tracks,
            (arrival + on.3, left, end + left, longer),
            last,
            out,
        );
    }
}

/// Tries every walk on small random networks with loops and parallel tracks.
///
/// Where no disruption ends, the answer is the largest delay of any walk that has
/// arrived. Where one does, a walk counts only if no earlier walk of the same
/// disruption brought at least as much, and what is left of each is compared.
#[test]
fn it_agrees_with_trying_every_walk() {
    let horizons = [100, 240, 420, 600];
    let mut compared = 0;
    for seed in 0..400 {
        let mut rng = Rng(seed);
        let nodes = 3 + rng.below(3);
        let tracks: Vec<Track> = (1..=nodes * 2)
            .map(|id| {
                let (from, to) = (rng.below(nodes), rng.below(nodes));
                (
                    id,
                    from,
                    to,
                    rng.pick(&[60.0, 90.0, 120.0]),
                    rng.pick(&[0.0, 15.0, 40.0, 130.0]),
                )
            })
            .collect();
        let ends = seed % 2 == 1;
        let late: Vec<Late> = (0..1 + rng.below(3))
            .map(|_| {
                (
                    1 + rng.below(nodes * 2),
                    rng.pick(&[70.0, 200.0, 450.0]),
                    rng.pick(&[0.0, 30.0, 150.0]),
                    if ends {
                        rng.pick(&[10.0, 60.0, 0.0])
                    } else {
                        0.0
                    },
                )
            })
            .collect();

        let mut walks: Vec<Vec<Walk>> = Vec::new();
        for &(track, delay, start, duration) in &late {
            let end = if duration > 0.0 {
                start + duration
            } else {
                f64::INFINITY
            };
            let mut found = Vec::new();
            walk_all(&tracks, (start, delay, end, vec![track]), 600.0, &mut found);
            walks.push(found);
        }
        let out = run(&tracks, &late, &horizons);
        for h in horizons {
            for &(track, ..) in &tracks {
                let mut candidates: Vec<(f64, f64, &Vec<u64>)> = Vec::new();
                for found in &walks {
                    let here: Vec<_> = found
                        .iter()
                        .filter(|w| w.0 <= h as f64 && w.3.last() == Some(&track))
                        .collect();
                    for w in &here {
                        let beaten = |o: &&Walk| {
                            o.0 <= w.0 && o.1 >= w.1 && (o.0 < w.0 || o.1 > w.1 || o.2 > w.2)
                        };
                        if ends && here.iter().any(|o| beaten(o)) {
                            continue;
                        }
                        let over = (h as f64 - w.2).max(0.0);
                        candidates.push(((w.1 - over / 6.0).max(0.0), w.0, &w.3));
                    }
                }
                let most = candidates.iter().map(|c| c.0).fold(0.0, f64::max);
                let got = at(&out, h, track);
                if most <= 0.5 {
                    assert_eq!(got, None, "seed {seed}, track {track}, {h} s");
                    continue;
                }
                let (delay, onset, path) =
                    got.unwrap_or_else(|| panic!("seed {seed}: track {track} missing at {h} s"));
                assert!(
                    (delay - most).abs() < 1e-6,
                    "seed {seed}, track {track}, {h} s: {delay}, not {most}"
                );
                let best = candidates.iter().filter(|c| (c.0 - most).abs() < 1e-6);
                let first = best.clone().map(|c| c.1).fold(f64::INFINITY, f64::min);
                assert_eq!(onset, first, "seed {seed}, track {track}, {h} s");
                assert!(
                    best.clone().any(|c| c.1 == onset && *c.2 == path),
                    "seed {seed}, track {track}, {h} s: no such walk as {path:?}"
                );
                compared += 1;
            }
        }
    }
    assert!(compared > 2_000, "only {compared} delays compared");
}
