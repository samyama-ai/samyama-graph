// Pull sparse matrix-vector step, shared by ArticleRank, Katz, personalised
// PageRank and HITS (ALGO-10, #1691).
//
// One thread per node v:
//
//   y[v] = base(v) + scale * sum over u in nbrs(v) of x[u] * weight[u]
//
// where base(v) is `uniform_base + base_coef * base_vec[v]`. `nbrs` is
// whichever CSR the caller binds: predecessors for a rank that flows along
// edges, successors for HITS's hub step. Each thread sums its own row in CSR
// order, so the result does not depend on scheduling.

@group(0) @binding(0) var<storage, read> offsets: array<u32>;
@group(0) @binding(1) var<storage, read> nbrs: array<u32>;
@group(0) @binding(2) var<storage, read> weight: array<f32>;
@group(0) @binding(3) var<storage, read> base_vec: array<f32>;
@group(0) @binding(4) var<storage, read> x: array<f32>;
@group(0) @binding(5) var<storage, read_write> y: array<f32>;
@group(0) @binding(6) var<uniform> params: SpmvParams;

struct SpmvParams {
    node_count: u32,
    scale: f32,
    uniform_base: f32,
    base_coef: f32,
}

@compute @workgroup_size(256)
fn spmv_pull(@builtin(global_invocation_id) id: vec3<u32>) {
    let v = id.x;
    if (v >= params.node_count) {
        return;
    }
    var sum: f32 = 0.0;
    for (var i = offsets[v]; i < offsets[v + 1u]; i = i + 1u) {
        let u = nbrs[i];
        sum = sum + x[u] * weight[u];
    }
    y[v] = params.uniform_base + params.base_coef * base_vec[v] + params.scale * sum;
}
