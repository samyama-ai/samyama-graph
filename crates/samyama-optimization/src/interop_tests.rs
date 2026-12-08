//! OPT-14 (#1379): MPS/LP export, solution import and verification.
//!
//! The export tests do not read the files back with this crate's own code,
//! which would only prove the writer and a reader agree with each other. They
//! hand each file to **HiGHS's** MPS and LP readers -- the ones Gurobi- and
//! CPLEX-format files are routinely fed to -- solve it there, and require the
//! optimum of the solve on the model itself.

use crate::interop::*;
use crate::linear::{
    solve, ConstraintOp, LinearConstraint, LinearModel, LinearProgramSpec, LinearStatus, Sense,
    SolveOptions, Variable,
};
use std::ffi::{c_void, CStr, CString};
use std::io::Write;

const INF: f64 = f64::INFINITY;

fn var(name: &str, lower: f64, upper: f64, integer: bool) -> Variable {
    Variable {
        name: name.to_string(),
        lower,
        upper,
        integer,
    }
}

fn con(name: Option<&str>, terms: &[(usize, f64)], op: ConstraintOp, rhs: f64) -> LinearConstraint {
    LinearConstraint {
        name: name.map(str::to_string),
        terms: terms.to_vec(),
        op,
        rhs,
    }
}

fn spec(json: &str) -> LinearModel {
    let s: LinearProgramSpec = serde_json::from_str(json).unwrap();
    s.to_model().unwrap().0
}

/// Models that between them reach every branch of both writers.
fn models() -> Vec<(&'static str, LinearModel)> {
    use ConstraintOp::*;
    vec![
        (
            "max LP",
            spec(
                r#"{"sense":"max","objective":{"x":3,"y":2},
                "constraints":[{"terms":{"x":1,"y":1},"op":"<=","rhs":4},
                               {"terms":{"x":1,"y":3},"op":"<=","rhs":6}],
                "bounds":{"y":[0,3]}}"#,
            ),
        ),
        (
            "knapsack MILP",
            spec(
                r#"{"sense":"max","objective":{"a":10,"b":13,"c":7,"d":8},
                "constraints":[{"name":"weight","terms":{"a":5,"b":7,"c":4,"d":3},"op":"<=","rhs":14}],
                "bounds":{"a":[0,1],"b":[0,1],"c":[0,1],"d":[0,1]},
                "integer":["a","b","c","d"]}"#,
            ),
        ),
        (
            "every bound shape, min",
            LinearModel {
                sense: Sense::Min,
                variables: vec![
                    var("free", -INF, INF, false),  // keyword name, free
                    var("neg", -INF, 5.0, false),   // MI + UP
                    var("fixed", 2.5, 2.5, false),  // FX
                    var("lo", -3.0, INF, false),    // LO only
                    var("box", -1.0, 4.0, true),    // LO + UP, integer
                    var("unb_int", 0.0, INF, true), // integer, PL
                    var("plain", 0.0, INF, false),  // default bound
                ],
                objective: vec![1.0, -1.0, 2.0, 1.0, -0.5, 1.25, 0.0],
                constraints: vec![
                    con(Some("c1"), &[(0, 1.0), (1, 1.0)], Ge, -10.0),
                    con(Some("c1"), &[(0, 1.0), (3, -1.0)], Le, 7.0), // duplicate name
                    con(None, &[(4, 1.0), (5, 2.0), (6, -1.0)], Eq, 3.0),
                    con(Some("empty"), &[], Le, 0.0), // no terms
                    con(Some("tiny"), &[(0, 1e-7), (1, 1.0)], Le, 1e12),
                ],
            },
        ),
        (
            "names the formats cannot carry",
            LinearModel {
                sense: Sense::Max,
                variables: vec![
                    var("Person 12", 0.0, 10.0, false),
                    var("x-1", 0.0, 10.0, true),
                    var("e1", 0.0, 3.0, false),
                    var("end", 0.0, 2.0, false),
                    var("_v0", 0.0, 1.0, false), // a safe name that a renamed one would take
                    var("9lives", 0.0, 1.0, false),
                    var("ünïcode", 0.0, 1.0, false),
                ],
                objective: vec![1.0, 2.0, 1.0, 1.0, 1.0, 1.0, 1.0],
                constraints: vec![
                    con(
                        Some("cap total"),
                        &[(0, 1.0), (1, 1.0), (2, 1.0), (3, 1.0)],
                        Le,
                        12.5,
                    ),
                    con(Some("obj"), &[(4, 1.0), (5, 1.0), (6, 1.0)], Le, 2.0),
                ],
            },
        ),
        (
            "infeasible",
            spec(
                r#"{"objective":{"x":1},
                "constraints":[{"terms":{"x":1},"op":">=","rhs":5},
                               {"terms":{"x":1},"op":"<=","rhs":3}]}"#,
            ),
        ),
        (
            "many terms on one row",
            LinearModel {
                sense: Sense::Min,
                variables: (0..40)
                    .map(|i| var(&format!("x{i}"), 0.0, 1.0, i % 3 == 0))
                    .collect(),
                objective: (0..40).map(|i| ((i % 7) as f64) - 3.0).collect(),
                constraints: vec![
                    con(
                        Some("sum"),
                        &(0..40)
                            .map(|i| (i, 1.0 + i as f64 / 10.0))
                            .collect::<Vec<_>>(),
                        Ge,
                        9.0,
                    ),
                    con(Some("pair"), &[(1, 1.0), (2, 1.0)], Le, 1.0),
                ],
            },
        ),
    ]
}

/// What HiGHS makes of a file: status, objective, and each column by name.
struct HighsRead {
    status: LinearStatus,
    objective: f64,
    values: Vec<(String, f64)>,
}

/// Have HiGHS read `text` as a `.mps` or `.lp` file and solve it.
fn highs_read(text: &str, ext: &str) -> HighsRead {
    use highs_sys::*;
    let mut file = tempfile::Builder::new().suffix(ext).tempfile().unwrap();
    file.write_all(text.as_bytes()).unwrap();
    file.flush().unwrap();
    let path = CString::new(file.path().to_str().unwrap()).unwrap();
    unsafe {
        let h: *mut c_void = Highs_create();
        Highs_setBoolOptionValue(h, c"output_flag".as_ptr(), 0);
        let read = Highs_readModel(h, path.as_ptr());
        assert_eq!(
            read, kHighsStatusOk,
            "HiGHS refused the {ext} file:\n{text}"
        );
        Highs_run(h);
        let status = match Highs_getModelStatus(h) {
            s if s == kHighsModelStatusOptimal => LinearStatus::Optimal,
            s if s == kHighsModelStatusInfeasible => LinearStatus::Infeasible,
            other => panic!("unexpected HiGHS model status {other} for\n{text}"),
        };
        let n = Highs_getNumCol(h) as usize;
        let mut cols = vec![0.0; n];
        let mut dummy_c = vec![0.0; n];
        let m = Highs_getNumRow(h) as usize;
        let (mut rows, mut dummy_r) = (vec![0.0; m], vec![0.0; m]);
        Highs_getSolution(
            h,
            cols.as_mut_ptr(),
            dummy_c.as_mut_ptr(),
            rows.as_mut_ptr(),
            dummy_r.as_mut_ptr(),
        );
        let mut values = Vec::new();
        for (i, &v) in cols.iter().enumerate() {
            let mut buf = vec![0 as std::os::raw::c_char; 1024];
            Highs_getColName(h, i as HighsInt, buf.as_mut_ptr());
            let name = CStr::from_ptr(buf.as_ptr()).to_str().unwrap().to_string();
            values.push((name, v));
        }
        let objective = Highs_getObjectiveValue(h);
        Highs_destroy(h);
        HighsRead {
            status,
            objective,
            values,
        }
    }
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() <= 1e-6 * a.abs().max(b.abs()).max(1.0)
}

#[test]
fn highs_reads_both_files_back_to_the_same_optimum() {
    for (label, model) in models() {
        let direct = solve(&model, SolveOptions::default()).unwrap();
        for (ext, text) in [
            (".mps", to_mps(&model).unwrap()),
            (".lp", to_lp(&model).unwrap()),
        ] {
            let read = highs_read(&text, ext);
            assert_eq!(read.status, direct.status, "{label} {ext}:\n{text}");
            assert_eq!(
                read.values.len(),
                model.variables.len(),
                "{label} {ext}: column count"
            );
            if direct.status == LinearStatus::Optimal {
                let want = direct.objective.unwrap();
                assert!(
                    close(read.objective, want),
                    "{label} {ext}: {} vs {want}\n{text}",
                    read.objective
                );
                // The point HiGHS found in the file, named as the file names
                // it, checks out against the original model.
                let v = verify(&model, &read.values, Tolerances::default()).unwrap();
                assert!(v.feasible, "{label} {ext}: {:?}", v.violations);
                assert!(v.missing.is_empty(), "{label} {ext}: {:?}", v.missing);
                assert!(close(v.objective, want), "{label} {ext}");
            }
        }
    }
}

#[test]
fn exported_names_are_safe_distinct_and_keep_what_they_can() {
    for (label, model) in models() {
        let n = exported_names(&model);
        let all: Vec<&String> = n.variables.iter().chain(&n.constraints).collect();
        let distinct: std::collections::BTreeSet<&String> = all.iter().copied().collect();
        assert_eq!(distinct.len(), all.len(), "{label}: {all:?}");
        assert!(
            !all.iter().any(|s| *s == "obj"),
            "{label}: collides with the objective row"
        );
        for (v, e) in model.variables.iter().zip(&n.variables) {
            let safe = e
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && e.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            assert!(safe, "{label}: `{e}` is not safe");
            if v.name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
                && v.name.starts_with(|c: char| c.is_ascii_alphabetic())
                && !["free", "end"].contains(&v.name.as_str())
                && !(v.name.starts_with('e')
                    && v.name[1..].starts_with(|c: char| c.is_ascii_digit()))
            {
                assert_eq!(&v.name, e, "{label}: a safe name was changed");
            }
        }
    }
}

#[test]
fn every_rename_is_listed_and_written_into_the_file_header() {
    let (_, model) = models().remove(3);
    let n = exported_names(&model);
    let renamed = n.renamed(&model);
    let changed: Vec<&str> = renamed.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(
        changed,
        [
            "Person 12",
            "x-1",
            "e1",
            "end",
            "9lives",
            "ünïcode",
            "cap total",
            "obj"
        ]
    );
    // `_v0` is a real variable, so the renamed `Person 12` (index 0) must
    // not take that name.
    assert_eq!(n.variables[4], "_v0");
    assert_ne!(n.variables[0], "_v0");
    let mps = to_mps(&model).unwrap();
    let lp = to_lp(&model).unwrap();
    for r in &renamed {
        let line = format!("{} {:?} is written as {}", r.kind, r.name, r.exported);
        assert!(
            mps.contains(&format!("* {line}")),
            "mps header lacks {line}"
        );
        assert!(lp.contains(&format!("\\ {line}")), "lp header lacks {line}");
    }
}

#[test]
fn integer_columns_are_bracketed_and_always_bounded_in_mps() {
    let (_, model) = models().remove(2);
    let mps = to_mps(&model).unwrap();
    // `box` and `unb_int` are integer; each has an explicit bound.
    assert!(mps.contains("'MARKER' 'INTORG'") && mps.contains("'MARKER' 'INTEND'"));
    assert!(mps.contains(" PL BND unb_int"), "{mps}");
    assert!(mps.contains(" LO BND unb_int 0"), "{mps}");
    assert!(mps.contains(" FX BND fixed 2.5"));
    assert!(mps.contains(" MI BND neg") && mps.contains(" UP BND neg 5"));
    assert!(
        mps.contains(" FR BND _v0"),
        "`free` is a keyword, so renamed: {mps}"
    );
}

#[test]
fn lp_lines_stay_short() {
    for (label, model) in models() {
        for line in to_lp(&model).unwrap().lines() {
            assert!(line.len() <= 255, "{label}: {} chars: {line}", line.len());
        }
    }
}

#[test]
fn numbers_read_back_as_the_same_value() {
    let model = LinearModel {
        sense: Sense::Min,
        variables: vec![var("x", 0.0, INF, false)],
        objective: vec![0.1],
        constraints: vec![con(
            Some("c"),
            &[(0, 1.0 / 3.0)],
            ConstraintOp::Ge,
            123456789.12345679,
        )],
    };
    let mps = to_mps(&model).unwrap();
    let third = format!("{:?}", 1.0 / 3.0);
    assert!(mps.contains(&format!("x c {third}")), "{mps}");
    assert!(mps.contains("x obj 0.1"));
    let rhs = mps.lines().find(|l| l.contains("RHS c")).unwrap();
    let value: f64 = rhs.split_whitespace().last().unwrap().parse().unwrap();
    assert_eq!(value, 123456789.12345679);
}

#[test]
fn a_bad_model_is_refused_not_written() {
    let mut model = models().remove(0).1;
    model.objective[0] = f64::NAN;
    assert!(to_mps(&model).is_err());
    assert!(to_lp(&model).is_err());
}

#[test]
fn gurobi_and_highs_solution_files_are_read() {
    let gurobi = "# Solution for model samyama\n# Objective value = 12\nx 2\ny 3.5\n\n";
    assert_eq!(
        parse_solution(gurobi).unwrap(),
        vec![("x".to_string(), 2.0), ("y".to_string(), 3.5)]
    );
    // HiGHS: only `# Columns`; the rows section below it is not variables.
    let highs = "Model status\nOptimal\n\n# Primal solution values\nFeasible\nObjective 12\n\
                 # Columns 2\nx 2\ny 3.5\n# Rows 1\nc0 5.5\n# Dual solution values\nNone\n";
    assert_eq!(
        parse_solution(highs).unwrap(),
        vec![("x".to_string(), 2.0), ("y".to_string(), 3.5)]
    );
}

#[test]
fn a_malformed_solution_line_is_refused_by_line_number() {
    let e = parse_solution("x 1\ny\n").unwrap_err().0;
    assert!(e.contains("line 2"), "{e}");
    let e = parse_solution("x one\n").unwrap_err().0;
    assert!(e.contains("not a number"), "{e}");
    let e = parse_solution("x inf\n").unwrap_err().0;
    assert!(e.contains("inf"), "{e}");
    assert!(parse_solution("# nothing\n").is_err());
}

#[test]
fn verify_reports_every_kind_of_violation_largest_first() {
    use ConstraintOp::*;
    let model = LinearModel {
        sense: Sense::Max,
        variables: vec![var("x", 0.0, 4.0, true), var("y", 1.0, INF, false)],
        objective: vec![3.0, 2.0],
        constraints: vec![
            con(Some("cap"), &[(0, 1.0), (1, 1.0)], Le, 5.0),
            con(None, &[(0, 1.0), (1, -1.0)], Eq, 0.0),
        ],
    };
    let point = |x: f64, y: f64| vec![("x".to_string(), x), ("y".to_string(), y)];

    let ok = verify(&model, &point(2.0, 2.0), Tolerances::default()).unwrap();
    assert!(ok.feasible && ok.violations.is_empty() && ok.max_violation == 0.0);
    assert_eq!(ok.objective, 10.0);

    // x = 4.5: above its bound by 0.5 and not an integer; y = 0.5: below its
    // bound by 0.5; x + y = 5, fine; x - y = 4, off the equality by 4.
    let bad = verify(&model, &point(4.5, 0.5), Tolerances::default()).unwrap();
    assert!(!bad.feasible);
    let kinds: Vec<(&str, &str)> = bad
        .violations
        .iter()
        .map(|v| (v.kind, v.name.as_str()))
        .collect();
    assert_eq!(
        kinds[0],
        ("constraint", "c1"),
        "the unnamed equality, by its file name"
    );
    assert!(kinds.contains(&("bound", "x")) && kinds.contains(&("bound", "y")));
    assert!(kinds.contains(&("integrality", "x")));
    assert_eq!(bad.max_violation, 4.0);
    assert!(bad
        .violations
        .windows(2)
        .all(|w| w[0].amount >= w[1].amount));
}

#[test]
fn tolerances_scale_with_the_size_of_the_bound() {
    let model = LinearModel {
        sense: Sense::Min,
        variables: vec![var("x", 0.0, 1e9, false)],
        objective: vec![1.0],
        constraints: vec![con(Some("c"), &[(0, 1.0)], ConstraintOp::Le, 1e9)],
    };
    // 1e9 + 100 is 1e-7 relative: inside the scaled tolerance.
    let v = verify(&model, &[("x".into(), 1e9 + 100.0)], Tolerances::default()).unwrap();
    assert!(v.feasible, "{:?}", v.violations);
    // 1e9 + 10000 is 1e-5 relative: outside it.
    let v = verify(
        &model,
        &[("x".into(), 1e9 + 10_000.0)],
        Tolerances::default(),
    )
    .unwrap();
    assert!(!v.feasible);
    // Integrality: 1e-6 off is an integer, 1e-3 is not.
    let int_model = LinearModel {
        variables: vec![var("n", 0.0, 10.0, true)],
        objective: vec![1.0],
        constraints: vec![],
        sense: Sense::Min,
    };
    assert!(
        verify(&int_model, &[("n".into(), 3.000001)], Tolerances::default())
            .unwrap()
            .feasible
    );
    assert!(
        !verify(&int_model, &[("n".into(), 3.001)], Tolerances::default())
            .unwrap()
            .feasible
    );
}

#[test]
fn verify_takes_original_or_exported_names_and_lists_what_is_missing() {
    let (_, model) = models().remove(3);
    let n = exported_names(&model);
    // `Person 12` by its original name, `x-1` by its exported one, the rest absent.
    let v = verify(
        &model,
        &[("Person 12".into(), 1.0), (n.variables[1].clone(), 2.0)],
        Tolerances::default(),
    )
    .unwrap();
    assert_eq!(v.values["Person 12"], 1.0);
    assert_eq!(v.values["x-1"], 2.0);
    assert_eq!(v.missing, ["e1", "end", "_v0", "9lives", "ünïcode"]);
    assert_eq!(v.objective, 5.0);
}

#[test]
fn a_solution_of_another_model_or_naming_a_variable_twice_is_refused() {
    let (_, model) = models().remove(0);
    let e = verify(
        &model,
        &[("x".into(), 1.0), ("z".into(), 1.0)],
        Tolerances::default(),
    )
    .unwrap_err()
    .0;
    assert!(e.contains("z") && e.contains("does not have"), "{e}");
    let e = verify(
        &model,
        &[("x".into(), 1.0), ("x".into(), 2.0)],
        Tolerances::default(),
    )
    .unwrap_err()
    .0;
    assert!(e.contains("twice"), "{e}");
}

#[test]
fn our_own_solution_verifies_against_the_model() {
    for (label, model) in models() {
        let s = solve(&model, SolveOptions::default()).unwrap();
        if s.status != LinearStatus::Optimal {
            continue;
        }
        let named: Vec<(String, f64)> = model
            .variables
            .iter()
            .map(|v| v.name.clone())
            .zip(s.values.unwrap())
            .collect();
        let v = verify(&model, &named, Tolerances::default()).unwrap();
        assert!(v.feasible, "{label}: {:?}", v.violations);
        assert!(close(v.objective, s.objective.unwrap()), "{label}");
    }
}

#[test]
fn whole_numbers_beyond_32_bits_are_written_exactly() {
    let model = LinearModel {
        sense: Sense::Min,
        variables: vec![var("x", -30_000_000_000.0, 5_000_000_000.0, true)],
        objective: vec![-7_000_000_000.0],
        constraints: vec![con(
            Some("c"),
            &[(0, 1.0)],
            ConstraintOp::Le,
            4_000_000_000.0,
        )],
    };
    let mps = to_mps(&model).unwrap();
    assert!(mps.contains("RHS c 4000000000"), "{mps}");
    assert!(mps.contains("x obj -7000000000"), "{mps}");
    assert!(mps.contains("LO BND x -30000000000"), "{mps}");
    let lp = to_lp(&model).unwrap();
    assert!(lp.contains("<= 4000000000"), "{lp}");
    assert!(lp.contains("-30000000000 <= x <= 5000000000"), "{lp}");
}

#[test]
fn an_equality_missed_from_below_is_a_violation_too() {
    let model = LinearModel {
        sense: Sense::Min,
        variables: vec![var("x", 0.0, 10.0, false)],
        objective: vec![1.0],
        constraints: vec![con(Some("eq"), &[(0, 1.0)], ConstraintOp::Eq, 5.0)],
    };
    let below = verify(&model, &[("x".into(), 3.0)], Tolerances::default()).unwrap();
    assert!(!below.feasible);
    assert_eq!(below.violations[0].amount, 2.0);
    let above = verify(&model, &[("x".into(), 7.0)], Tolerances::default()).unwrap();
    assert_eq!(above.violations[0].amount, 2.0);
}
