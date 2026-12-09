//! MPS and LP export, solution import and verification (OPT-14, #1379).
//!
//! OPT-14 asks that a problem can be handed to another solver -- Gurobi,
//! CPLEX, HiGHS -- and that the answer it gives can be brought back and
//! checked. That needs a linear model to write, which is what #1379 found
//! missing; [`LinearModel`](crate::linear::LinearModel) (OPT-05) is that model.
//! The metaheuristic problems in this crate are black boxes and have no linear
//! form: they are not exportable, and nothing here pretends otherwise.
//!
//! * [`to_mps`] writes free-format MPS, [`to_lp`] the CPLEX LP format. Both
//!   are read by Gurobi, CPLEX, HiGHS, SCIP and CBC.
//! * [`parse_solution`] reads a solution back: Gurobi's `.sol` (`name value`
//!   per line) or a HiGHS solution file (its `# Columns` section).
//! * [`verify`] checks a solution against the model -- bounds, constraints,
//!   integrality -- and computes its objective, so a customer can confirm an
//!   external solver's answer, or ours, without trusting either.
//!
//! # Names
//!
//! A variable here is named by whoever wrote the program, and may be any
//! string: `Person 12`, `x-1`, `end`. The file formats are stricter -- no
//! spaces, no leading digit, and in LP no keywords -- and a name they misread
//! silently becomes a different model. So each name is checked; one that is
//! not safe in **both** formats is written as `_v<index>` (`_c<index>` for a
//! constraint), and [`ExportedNames::renamed`] lists every such change. The
//! same names are used by [`verify`], which also accepts the original ones.

use crate::linear::{ConstraintOp, LinearModel, LinearModelError, Sense};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

/// Words the LP format reads as section headers or bound keywords. A variable
/// with one of these names would end a section or change a bound.
const LP_KEYWORDS: &[&str] = &[
    "minimize",
    "minimise",
    "minimum",
    "min",
    "maximize",
    "maximise",
    "maximum",
    "max",
    "subject",
    "such",
    "st",
    "s.t.",
    "st.",
    "bounds",
    "bound",
    "general",
    "generals",
    "gen",
    "integer",
    "integers",
    "binary",
    "binaries",
    "bin",
    "semi",
    "semis",
    "semi-continuous",
    "sos",
    "end",
    "free",
    "infinity",
    "inf",
];

/// Longest name written as is. CPLEX's LP reader allows 255 characters.
const MAX_NAME: usize = 255;

/// Terms per line in an LP file: CPLEX reads lines of at most 560 characters.
const TERMS_PER_LINE: usize = 6;

fn refuse<T>(msg: impl Into<String>) -> Result<T, LinearModelError> {
    Err(LinearModelError(msg.into()))
}

/// Whether `name` reads back as itself in both MPS and LP.
///
/// Letters, digits and `_`; not starting with a digit; not `e`/`E` followed
/// by a digit (LP would read `e1` as an exponent); not an LP keyword; not
/// `obj`, the objective row's name.
fn is_safe(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if name.len() > MAX_NAME || !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return false;
    }
    if matches!(first, 'e' | 'E') && name[1..].starts_with(|c: char| c.is_ascii_digit()) {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    lower != "obj" && !LP_KEYWORDS.contains(&lower.as_str())
}

/// One name the files carry differently from the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Renamed {
    /// `variable` or `constraint`.
    pub kind: &'static str,
    /// The name in the model.
    pub name: String,
    /// The name in the file.
    pub exported: String,
}

/// The names a model is written with: one per variable and per constraint,
/// in model order, all distinct.
#[derive(Debug, Clone, PartialEq)]
pub struct ExportedNames {
    pub variables: Vec<String>,
    pub constraints: Vec<String>,
}

impl ExportedNames {
    /// Every name that differs from the model's, variables first.
    pub fn renamed(&self, model: &LinearModel) -> Vec<Renamed> {
        let vars = model
            .variables
            .iter()
            .zip(&self.variables)
            .filter(|(v, e)| v.name != **e)
            .map(|(v, e)| Renamed {
                kind: "variable",
                name: v.name.clone(),
                exported: e.clone(),
            });
        let cons = model
            .constraints
            .iter()
            .zip(&self.constraints)
            .filter_map(|(c, e)| {
                let name = c.name.as_ref()?;
                (name != e).then(|| Renamed {
                    kind: "constraint",
                    name: name.clone(),
                    exported: e.clone(),
                })
            });
        vars.chain(cons).collect()
    }
}

/// The names [`to_mps`] and [`to_lp`] write `model` with.
///
/// A safe name is kept. Any other becomes `_v<i>` or `_c<i>`, with `_`
/// appended until it collides with nothing else in the model -- including
/// the objective row, `obj`. An unnamed constraint is `c<i>` on the same terms.
pub fn exported_names(model: &LinearModel) -> ExportedNames {
    let mut taken: BTreeSet<String> = BTreeSet::new();
    taken.insert("obj".to_string());
    // Safe names keep themselves, so they are claimed before any generated one.
    for v in &model.variables {
        if is_safe(&v.name) {
            taken.insert(v.name.clone());
        }
    }
    for c in &model.constraints {
        if let Some(n) = c.name.as_deref().filter(|n| is_safe(n)) {
            taken.insert(n.to_string());
        }
    }
    let fresh = |base: String, taken: &mut BTreeSet<String>| {
        let mut name = base;
        while taken.contains(&name) {
            name.push('_');
        }
        taken.insert(name.clone());
        name
    };
    let variables = model
        .variables
        .iter()
        .enumerate()
        .map(|(i, v)| {
            if is_safe(&v.name) {
                v.name.clone()
            } else {
                fresh(format!("_v{i}"), &mut taken)
            }
        })
        .collect();
    // A constraint name may repeat in a model (only variables must be unique),
    // so a safe one is kept only the first time it is seen, and only if no
    // variable has it: every name in a file then means one thing.
    let variable_names: BTreeSet<&str> = model.variables.iter().map(|v| v.name.as_str()).collect();
    let mut used: BTreeSet<String> = BTreeSet::new();
    let constraints = model
        .constraints
        .iter()
        .enumerate()
        .map(|(i, c)| match c.name.as_deref() {
            Some(n) if is_safe(n) && !variable_names.contains(n) && used.insert(n.to_string()) => {
                n.to_string()
            }
            Some(_) => fresh(format!("_c{i}"), &mut taken),
            None => fresh(format!("c{i}"), &mut taken),
        })
        .collect();
    ExportedNames {
        variables,
        constraints,
    }
}

/// A number as text that reads back as the same `f64`: Rust's shortest
/// round-trip form, with an exponent only for very large or small values.
fn num(x: f64) -> String {
    let x = x + 0.0; // -0.0 -> 0.0
    if x == x.trunc() && x.abs() < 1e15 {
        format!("{}", x as i64)
    } else {
        format!("{x:?}")
    }
}

fn header(out: &mut String, comment: &str, model: &LinearModel, names: &ExportedNames) {
    let _ = writeln!(
        out,
        "{comment} Written by Samyama (OPT-14): {} variables ({} integer), {} constraints.",
        model.variables.len(),
        model.variables.iter().filter(|v| v.integer).count(),
        model.constraints.len()
    );
    for r in names.renamed(model) {
        let _ = writeln!(
            out,
            "{comment} {} {:?} is written as {}",
            r.kind, r.name, r.exported
        );
    }
}

/// `model` in free-format MPS.
///
/// The objective row is `obj`; `OBJSENSE` says `MAX` for a maximisation.
/// Every variable has a `COLUMNS` entry, so one with no coefficients still
/// exists, and an integer variable always has an explicit bound: some readers
/// take an integer column with no bound to be binary.
pub fn to_mps(model: &LinearModel) -> Result<String, LinearModelError> {
    model.validate()?;
    let names = exported_names(model);
    let mut out = String::new();
    header(&mut out, "*", model, &names);
    out.push_str("NAME samyama\n");
    if model.sense == Sense::Max {
        out.push_str("OBJSENSE\n    MAX\n");
    }
    out.push_str("ROWS\n N obj\n");
    for (c, name) in model.constraints.iter().zip(&names.constraints) {
        let t = match c.op {
            ConstraintOp::Le => 'L',
            ConstraintOp::Ge => 'G',
            ConstraintOp::Eq => 'E',
        };
        let _ = writeln!(out, " {t} {name}");
    }

    // Column-wise: every (row, coefficient) of each variable.
    let mut by_column: Vec<Vec<(usize, f64)>> = vec![Vec::new(); model.variables.len()];
    for (r, c) in model.constraints.iter().enumerate() {
        for &(v, coef) in &c.terms {
            by_column[v].push((r, coef));
        }
    }
    out.push_str("COLUMNS\n");
    let mut in_integer_block = false;
    let mut marker = 0;
    for (i, v) in model.variables.iter().enumerate() {
        if v.integer != in_integer_block {
            let kind = if v.integer { "INTORG" } else { "INTEND" };
            let _ = writeln!(out, "    MARKER{marker} 'MARKER' '{kind}'");
            marker += 1;
            in_integer_block = v.integer;
        }
        let col = &names.variables[i];
        let _ = writeln!(out, "    {col} obj {}", num(model.objective[i]));
        for &(r, coef) in &by_column[i] {
            let _ = writeln!(out, "    {col} {} {}", names.constraints[r], num(coef));
        }
    }
    if in_integer_block {
        let _ = writeln!(out, "    MARKER{marker} 'MARKER' 'INTEND'");
    }

    out.push_str("RHS\n");
    for (c, name) in model.constraints.iter().zip(&names.constraints) {
        if c.rhs != 0.0 {
            let _ = writeln!(out, "    RHS {name} {}", num(c.rhs));
        }
    }

    out.push_str("BOUNDS\n");
    for (v, name) in model.variables.iter().zip(&names.variables) {
        let (lo, hi) = (v.lower, v.upper);
        if lo == hi {
            let _ = writeln!(out, " FX BND {name} {}", num(lo));
            continue;
        }
        match (lo.is_finite(), hi.is_finite()) {
            (false, false) => {
                let _ = writeln!(out, " FR BND {name}");
            }
            (false, true) => {
                let _ = writeln!(out, " MI BND {name}");
                let _ = writeln!(out, " UP BND {name} {}", num(hi));
            }
            (true, _) => {
                // The MPS default lower bound is 0; anything else is written.
                if lo != 0.0 || v.integer {
                    let _ = writeln!(out, " LO BND {name} {}", num(lo));
                }
                if hi.is_finite() {
                    let _ = writeln!(out, " UP BND {name} {}", num(hi));
                } else if v.integer {
                    let _ = writeln!(out, " PL BND {name}");
                }
            }
        }
    }
    out.push_str("ENDATA\n");
    Ok(out)
}

/// `sum(coef * name)` as LP text, a few terms to a line. An empty sum is
/// written as `0 <first variable>`, which the format needs to have a left side.
fn lp_expression(out: &mut String, terms: &[(usize, f64)], names: &[String]) {
    if terms.is_empty() {
        let _ = write!(out, " 0 {}", names[0]);
        return;
    }
    for (k, &(v, coef)) in terms.iter().enumerate() {
        if k > 0 && k % TERMS_PER_LINE == 0 {
            out.push_str("\n   ");
        }
        let sign = if coef < 0.0 { '-' } else { '+' };
        let mag = num(coef.abs());
        if k == 0 && sign == '+' {
            let _ = write!(out, " {mag} {}", names[v]);
        } else {
            let _ = write!(out, " {sign} {mag} {}", names[v]);
        }
    }
}

/// `model` in the CPLEX LP format.
///
/// Every variable is written in the objective, with coefficient 0 where it
/// has none, so the file declares each one and in model order. Bounds other
/// than the default `[0, +inf)` are listed; integer variables go in `General`.
pub fn to_lp(model: &LinearModel) -> Result<String, LinearModelError> {
    model.validate()?;
    let names = exported_names(model);
    let mut out = String::new();
    header(&mut out, "\\", model, &names);
    out.push_str(match model.sense {
        Sense::Min => "Minimize\n",
        Sense::Max => "Maximize\n",
    });
    out.push_str(" obj:");
    let objective: Vec<(usize, f64)> = model.objective.iter().copied().enumerate().collect();
    lp_expression(&mut out, &objective, &names.variables);
    out.push_str("\nSubject To\n");
    for (c, name) in model.constraints.iter().zip(&names.constraints) {
        let _ = write!(out, " {name}:");
        lp_expression(&mut out, &c.terms, &names.variables);
        let op = match c.op {
            ConstraintOp::Le => "<=",
            ConstraintOp::Ge => ">=",
            ConstraintOp::Eq => "=",
        };
        let _ = writeln!(out, " {op} {}", num(c.rhs));
    }
    out.push_str("Bounds\n");
    for (v, name) in model.variables.iter().zip(&names.variables) {
        let (lo, hi) = (v.lower, v.upper);
        if lo == hi {
            let _ = writeln!(out, " {name} = {}", num(lo));
            continue;
        }
        match (lo.is_finite(), hi.is_finite()) {
            (false, false) => {
                let _ = writeln!(out, " {name} free");
            }
            (false, true) => {
                let _ = writeln!(out, " -inf <= {name} <= {}", num(hi));
            }
            (true, true) => {
                let _ = writeln!(out, " {} <= {name} <= {}", num(lo), num(hi));
            }
            (true, false) if lo != 0.0 => {
                let _ = writeln!(out, " {name} >= {}", num(lo));
            }
            (true, false) => {}
        }
    }
    let integers: Vec<&String> = model
        .variables
        .iter()
        .zip(&names.variables)
        .filter(|(v, _)| v.integer)
        .map(|(_, n)| n)
        .collect();
    if !integers.is_empty() {
        out.push_str("General\n");
        for chunk in integers.chunks(TERMS_PER_LINE * 2) {
            out.push(' ');
            out.push_str(
                &chunk
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(" "),
            );
            out.push('\n');
        }
    }
    out.push_str("End\n");
    Ok(out)
}

/// `(name, value)` pairs read from a solution file.
///
/// * **Gurobi `.sol`** and anything like it: one `name value` per line, `#`
///   comments.
/// * **HiGHS** solution files: only the `# Columns` section is read; the
///   `# Rows` and dual sections that follow carry row values, not variables.
///
/// A line that is not a comment and not `name number` is refused by line
/// number rather than skipped: a skipped line is a variable the check would
/// silently take as 0.
pub fn parse_solution(text: &str) -> Result<Vec<(String, f64)>, LinearModelError> {
    let highs = text
        .lines()
        .any(|l| l.trim_start().starts_with("# Columns"));
    let mut in_columns = !highs;
    let mut out = Vec::new();
    for (i, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if highs {
            if line.starts_with("# Columns") {
                in_columns = true;
                continue;
            }
            if line.starts_with('#') {
                in_columns = false;
                continue;
            }
        }
        if !in_columns || line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let (Some(name), Some(value), None) = (parts.next(), parts.next(), parts.next()) else {
            return refuse(format!(
                "solution line {}: expected `name value`, got `{line}`",
                i + 1
            ));
        };
        let value: f64 = value.parse().map_err(|_| {
            LinearModelError(format!(
                "solution line {}: `{value}` is not a number",
                i + 1
            ))
        })?;
        if !value.is_finite() {
            return refuse(format!("solution line {}: `{name}` is {value}", i + 1));
        }
        out.push((name.to_string(), value));
    }
    if out.is_empty() {
        return refuse("the solution has no `name value` lines");
    }
    Ok(out)
}

/// How far from feasible a point may be and still count as feasible.
///
/// The defaults are those Gurobi and HiGHS use: a constraint or bound may be
/// off by `1e-6`, scaled up by the size of the right-hand side or bound so
/// large numbers are not held to an absolute tolerance they cannot meet in
/// floating point; an integer variable may be `1e-5` from an integer.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Tolerances {
    pub feasibility: f64,
    pub integrality: f64,
}

impl Default for Tolerances {
    fn default() -> Self {
        Self {
            feasibility: 1e-6,
            integrality: 1e-5,
        }
    }
}

/// One way a point fails the model.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Violation {
    /// `bound`, `constraint` or `integrality`.
    pub kind: &'static str,
    /// The variable or constraint, by its name in the model.
    pub name: String,
    /// How far outside, in the units of the bound or constraint.
    pub amount: f64,
    pub detail: String,
}

/// What [`verify`] found.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Verification {
    /// No violation beyond the tolerances.
    pub feasible: bool,
    /// The objective at the point, by the model's coefficients.
    pub objective: f64,
    /// The largest violation, 0 for a feasible point.
    pub max_violation: f64,
    /// Every violation, largest first.
    pub violations: Vec<Violation>,
    /// Variables the solution did not mention; each was taken as 0. Solvers
    /// often leave zeros out of a solution file.
    pub missing: Vec<String>,
    /// The point checked, by the model's variable names.
    pub values: BTreeMap<String, f64>,
    pub tolerances: Tolerances,
}

/// Check `values` against `model`.
///
/// A value may be named by the model's name or by the name the exported
/// files use (see [`exported_names`]). A name that is neither is refused:
/// the solution is of some other model. A variable named twice is refused
/// too. A variable not named at all is taken as 0 and listed in `missing`.
pub fn verify(
    model: &LinearModel,
    values: &[(String, f64)],
    tolerances: Tolerances,
) -> Result<Verification, LinearModelError> {
    model.validate()?;
    let names = exported_names(model);
    let mut index: HashMap<&str, usize> = HashMap::new();
    for (i, v) in model.variables.iter().enumerate() {
        index.insert(v.name.as_str(), i);
        index.insert(names.variables[i].as_str(), i);
    }
    let mut x: Vec<Option<f64>> = vec![None; model.variables.len()];
    let mut unknown = Vec::new();
    for (name, value) in values {
        let Some(&i) = index.get(name.as_str()) else {
            unknown.push(name.as_str());
            continue;
        };
        if !value.is_finite() {
            return refuse(format!("the value of `{name}` is {value}"));
        }
        if x[i].replace(*value).is_some() {
            return refuse(format!(
                "`{}` is given twice in the solution",
                model.variables[i].name
            ));
        }
    }
    if !unknown.is_empty() {
        unknown.truncate(10);
        return refuse(format!(
            "the solution names variables the model does not have: {}",
            unknown.join(", ")
        ));
    }
    let missing: Vec<String> = model
        .variables
        .iter()
        .zip(&x)
        .filter(|(_, v)| v.is_none())
        .map(|(v, _)| v.name.clone())
        .collect();
    let x: Vec<f64> = x.into_iter().map(|v| v.unwrap_or(0.0)).collect();

    let mut violations = Vec::new();
    let scaled = |reference: f64| tolerances.feasibility * reference.abs().max(1.0);
    for (v, &value) in model.variables.iter().zip(&x) {
        if v.lower.is_finite() && value < v.lower - scaled(v.lower) {
            violations.push(Violation {
                kind: "bound",
                name: v.name.clone(),
                amount: v.lower - value,
                detail: format!("{value} is below the lower bound {}", v.lower),
            });
        }
        if v.upper.is_finite() && value > v.upper + scaled(v.upper) {
            violations.push(Violation {
                kind: "bound",
                name: v.name.clone(),
                amount: value - v.upper,
                detail: format!("{value} is above the upper bound {}", v.upper),
            });
        }
        let off = (value - value.round()).abs();
        if v.integer && off > tolerances.integrality {
            violations.push(Violation {
                kind: "integrality",
                name: v.name.clone(),
                amount: off,
                detail: format!("{value} is not an integer"),
            });
        }
    }
    for (i, c) in model.constraints.iter().enumerate() {
        let lhs: f64 = c.terms.iter().map(|&(v, coef)| coef * x[v]).sum();
        let over = match c.op {
            ConstraintOp::Le => lhs - c.rhs,
            ConstraintOp::Ge => c.rhs - lhs,
            ConstraintOp::Eq => (lhs - c.rhs).abs(),
        };
        if over > scaled(c.rhs) {
            let name = c
                .name
                .clone()
                .unwrap_or_else(|| names.constraints[i].clone());
            let op = match c.op {
                ConstraintOp::Le => "<=",
                ConstraintOp::Ge => ">=",
                ConstraintOp::Eq => "=",
            };
            violations.push(Violation {
                kind: "constraint",
                name,
                amount: over,
                detail: format!("left side is {lhs}, which fails {op} {}", c.rhs),
            });
        }
    }
    violations.sort_by(|a, b| b.amount.total_cmp(&a.amount));
    let objective = x
        .iter()
        .zip(&model.objective)
        .map(|(v, c)| v * c)
        .sum::<f64>()
        + 0.0;
    Ok(Verification {
        feasible: violations.is_empty(),
        objective,
        max_violation: violations.first().map_or(0.0, |v| v.amount),
        violations,
        missing,
        values: model
            .variables
            .iter()
            .zip(&x)
            .map(|(v, &value)| (v.name.clone(), value))
            .collect(),
        tolerances,
    })
}
