//! Correlated operators: the seed row, correlated `CALL` and semi-apply.
//!
//! Split out of `operator.rs` (#2001); its public items are re-exported there.

use super::*;

/// The outer row a correlated `CALL { WITH ... }` subquery runs against
/// (#1236). `CorrelatedCallOperator` puts each outer row in the cell; this
/// yields it once per reset, so the body's plan starts from that row with the
/// imported variables bound.
pub struct SeedOperator {
    cell: std::sync::Arc<std::sync::Mutex<Option<Record>>>,
    done: bool,
}

impl SeedOperator {
    pub fn new(cell: std::sync::Arc<std::sync::Mutex<Option<Record>>>) -> Self {
        Self { cell, done: false }
    }
}

impl PhysicalOperator for SeedOperator {
    fn next(&mut self, _store: &GraphStore) -> ExecutionResult<Option<Record>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;
        let row = self
            .cell
            .lock()
            .map_err(|_| ExecutionError::RuntimeError("a CALL { WITH ... } seed was poisoned".to_string()))?
            .clone();
        Ok(row)
    }

    fn reset(&mut self) {
        self.done = false;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "Seed".to_string(),
            details: "the outer row of a CALL { WITH ... }".to_string(),
            children: vec![],
        }
    }
}

/// `MATCH ... CALL { WITH a <body> } RETURN ...` (#1236). For each outer row,
/// the body runs against that row and each row it returns is emitted joined to
/// the outer one. A body that returns nothing drops the outer row, as Cypher's
/// CALL does; a body that aggregates returns one row per outer row, so
/// `RETURN count(q) AS c` answers 0 rather than dropping the row.
pub struct CorrelatedCallOperator {
    outer: OperatorBox,
    body: OperatorBox,
    seed: std::sync::Arc<std::sync::Mutex<Option<Record>>>,
    current: Option<Record>,
}

impl CorrelatedCallOperator {
    pub fn new(
        outer: OperatorBox,
        body: OperatorBox,
        seed: std::sync::Arc<std::sync::Mutex<Option<Record>>>,
    ) -> Self {
        Self { outer, body, seed, current: None }
    }
}

impl PhysicalOperator for CorrelatedCallOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        loop {
            if let Some(outer_row) = &self.current {
                if let Some(inner) = self.body.next(store)? {
                    let mut row = outer_row.clone();
                    row.merge(inner);
                    return Ok(Some(row));
                }
                self.current = None;
            }
            let Some(outer_row) = self.outer.next(store)? else {
                return Ok(None);
            };
            *self
                .seed
                .lock()
                .map_err(|_| ExecutionError::RuntimeError("a CALL { WITH ... } seed was poisoned".to_string()))? =
                Some(outer_row.clone());
            self.body.reset();
            self.current = Some(outer_row);
        }
    }

    fn reset(&mut self) {
        self.outer.reset();
        self.body.reset();
        self.current = None;
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: "CorrelatedCall".to_string(),
            details: "the subquery runs once per outer row".to_string(),
            children: vec![self.outer.describe(), self.body.describe()],
        }
    }
}

/// `WHERE EXISTS { MATCH ... WITH ... RETURN ... }` (#1211). Each outer row is
/// kept once when the subquery, run against that row, returns at least one
/// row, or when it returns none if `negated`. A semi-join: the outer row is
/// never repeated and nothing from the body is added to it. The body is pulled
/// for one row only, since existence is all that is asked.
pub struct SemiApplyOperator {
    outer: OperatorBox,
    body: OperatorBox,
    seed: std::sync::Arc<std::sync::Mutex<Option<Record>>>,
    negated: bool,
}

impl SemiApplyOperator {
    pub fn new(
        outer: OperatorBox,
        body: OperatorBox,
        seed: std::sync::Arc<std::sync::Mutex<Option<Record>>>,
        negated: bool,
    ) -> Self {
        Self { outer, body, seed, negated }
    }
}

impl PhysicalOperator for SemiApplyOperator {
    fn next(&mut self, store: &GraphStore) -> ExecutionResult<Option<Record>> {
        while let Some(row) = self.outer.next(store)? {
            *self
                .seed
                .lock()
                .map_err(|_| ExecutionError::RuntimeError("an EXISTS { } seed was poisoned".to_string()))? =
                Some(row.clone());
            self.body.reset();
            let found = self.body.next(store)?.is_some();
            if found != self.negated {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    fn reset(&mut self) {
        self.outer.reset();
        self.body.reset();
    }

    fn describe(&self) -> OperatorDescription {
        OperatorDescription {
            name: if self.negated { "AntiSemiApply" } else { "SemiApply" }.to_string(),
            details: "the EXISTS { } subquery runs once per outer row".to_string(),
            children: vec![self.outer.describe(), self.body.describe()],
        }
    }
}
