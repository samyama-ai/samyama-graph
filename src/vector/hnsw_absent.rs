//! Stands in for `hnsw_rs` in a build without the `hnsw` feature (HW-14, #1692):
//! a browser build cannot compile its memory mapping.
//!
//! The same calls over a plain list of vectors, so an index declared `hnsw`
//! answers by comparing the query with every vector. That is exact, and slower
//! as an index grows: fine for the few thousand vectors of a graph in a browser
//! tab, wrong for a server. It keeps no graph, so a checkpoint writes none and
//! a reload rebuilds from the vector list (see `index::graph_io`).

use std::marker::PhantomData;

pub trait Distance<T: Send + Sync> {
    fn eval(&self, a: &[T], b: &[T]) -> f32;
}

pub trait FilterT {
    fn hnsw_filter(&self, id: &usize) -> bool;
}

impl<F: Fn(&usize) -> bool> FilterT for F {
    fn hnsw_filter(&self, id: &usize) -> bool {
        self(id)
    }
}

/// Layer, then place in the layer. Everything is on layer 0 here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointId(pub u8, pub i32);

#[derive(Debug, Clone, Copy)]
pub struct Neighbour {
    pub d_id: usize,
    pub distance: f32,
}

pub struct Point<'b, T> {
    vector: Vec<T>,
    origin: usize,
    id: PointId,
    _borrows: PhantomData<&'b T>,
}

impl<T> Point<'_, T> {
    pub fn get_v(&self) -> &[T] {
        &self.vector
    }
    pub fn get_origin_id(&self) -> usize {
        self.origin
    }
    pub fn get_point_id(&self) -> PointId {
        self.id
    }
    /// No graph, so no neighbours on any layer.
    pub fn get_neighborhood_id(&self) -> Vec<Vec<Neighbour>> {
        Vec::new()
    }
}

pub struct PointIndexation<'b, T>(Vec<Point<'b, T>>);

impl<T: Clone> PointIndexation<'_, T> {
    pub fn get_nb_point(&self) -> usize {
        self.0.len()
    }
    pub fn get_layer_nb_point(&self, layer: usize) -> usize {
        if layer == 0 { self.0.len() } else { 0 }
    }
    pub fn get_point_data(&self, id: &PointId) -> Option<Vec<T>> {
        self.0.get(usize::try_from(id.1).ok()?).map(|p| p.vector.clone())
    }
}

impl<'a, 'b, T> IntoIterator for &'a PointIndexation<'b, T> {
    type Item = &'a Point<'b, T>;
    type IntoIter = std::slice::Iter<'a, Point<'b, T>>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

pub struct Hnsw<'b, T, D> {
    points: PointIndexation<'b, T>,
    distance: D,
}

impl<'b, T: Clone + Send + Sync, D: Distance<T>> Hnsw<'b, T, D> {
    /// The graph's parameters mean nothing without a graph.
    pub fn new(_m: usize, _expected: usize, _layers: usize, _ef_construction: usize, distance: D) -> Self {
        Self { points: PointIndexation(Vec::new()), distance }
    }

    pub fn get_point_indexation(&self) -> &PointIndexation<'b, T> {
        &self.points
    }

    pub fn insert(&mut self, (vector, origin): (&[T], usize)) {
        let id = PointId(0, self.points.0.len() as i32);
        self.points.0.push(Point { vector: vector.to_vec(), origin, id, _borrows: PhantomData });
    }

    /// The `k` nearest that pass, nearest first; ties go to the earlier entry.
    pub fn search_filter(&self, query: &[T], k: usize, _ef: usize, filter: Option<&dyn FilterT>) -> Vec<Neighbour> {
        let mut found: Vec<Neighbour> = self
            .points
            .into_iter()
            .filter(|p| filter.is_none_or(|f| f.hnsw_filter(&p.origin)))
            .map(|p| Neighbour { d_id: p.origin, distance: self.distance.eval(query, &p.vector) })
            .collect();
        found.sort_by(|a, b| a.distance.total_cmp(&b.distance).then(a.d_id.cmp(&b.d_id)));
        found.truncate(k);
        found
    }
}
