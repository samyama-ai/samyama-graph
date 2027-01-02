//! The Samyama query engine in a browser tab (HW-14, #1692).
//!
//! Read-only: a page loads a `.sgsnap` it has fetched and runs Cypher against
//! it. Nothing is written, and the engine makes no network request of its own.
//! Everything runs on the calling thread, so a page with long queries should
//! hold the [`Graph`] in a Web Worker.

use samyama::{export, snapshot, GraphStore, QueryEngine};
use wasm_bindgen::prelude::*;

/// A snapshot, loaded into memory.
#[wasm_bindgen]
pub struct Graph {
    store: GraphStore,
    engine: QueryEngine,
}

impl Graph {
    pub fn load(sgsnap: &[u8]) -> Result<Self, String> {
        let mut store = GraphStore::new();
        snapshot::import_tenant(&mut store, sgsnap).map_err(|e| e.to_string())?;
        Ok(Self { store, engine: QueryEngine::new() })
    }

    /// The answer as `{"columns": [...], "records": [[...], ...]}`.
    pub fn answer(&self, cypher: &str) -> Result<String, String> {
        let mut batch = self.engine.execute(cypher, &self.store).map_err(|e| e.to_string())?;
        export::resolve_nodes(&mut batch, &self.store);
        Ok(export::to_json(&batch).to_string())
    }
}

#[wasm_bindgen]
impl Graph {
    /// Load the bytes of a `.sgsnap` file.
    #[wasm_bindgen(js_name = fromSnapshot)]
    pub fn from_snapshot(sgsnap: &[u8]) -> Result<Graph, JsError> {
        Self::load(sgsnap).map_err(|e| JsError::new(&e))
    }

    /// Run one read-only statement. The answer is JSON text; see `answer`.
    pub fn query(&self, cypher: &str) -> Result<String, JsError> {
        self.answer(cypher).map_err(|e| JsError::new(&e))
    }

    #[wasm_bindgen(getter, js_name = nodeCount)]
    pub fn node_count(&self) -> usize {
        self.store.node_count()
    }

    #[wasm_bindgen(getter, js_name = edgeCount)]
    pub fn edge_count(&self) -> usize {
        self.store.edge_count()
    }
}
