//! GPU ArticleRank, Katz, personalised PageRank and HITS (ALGO-10, #1691).
//!
//! All four are repeated pull sparse matrix-vector steps over one CSR,
//! `y[v] = base(v) + scale * sum_{u in nbrs(v)} x[u] * weight[u]`, so they share
//! one kernel (`shaders/spmv_pull.wgsl`) and differ only in the weights, the
//! base term and what happens between steps.
//!
//! **Arithmetic.** The kernel computes in `f32`; the CPU versions in
//! `samyama-graph-algorithms` compute in `f64`. Everything done *between* steps
//! -- the convergence test, HITS's sum normalisation, personalised PageRank's
//! dangling mass, Katz's final L2 normalisation -- is done here on the host in
//! `f64`, from the downloaded step, so the stopping rule is the CPU's own rule
//! applied to the GPU's iterates. That costs one download of `n` floats per
//! step for the three that test convergence (two for HITS); ArticleRank runs a
//! fixed number of steps and downloads once.
//!
//! **Convergence.** Katz and HITS return `None` when they do not converge, as
//! the CPU versions do. An `f32` iterate can stall a little above a tolerance an
//! `f64` one reaches, so a `None` from here does not mean the CPU would say the
//! same: the caller falls back to the CPU rather than reporting it.
//!
//! No CUDA path: on a CUDA build these run through wgpu (Vulkan), like any
//! kernel without one.

use crate::buffer::{
    create_storage_buffer, create_storage_buffer_rw, create_uniform_buffer, download_f32,
    try_dispatch_compute,
};
use crate::context::GpuContext;
use crate::error::GpuError;

const SHADER_SOURCE: &str = include_str!("shaders/spmv_pull.wgsl");
const WORKGROUP_SIZE: u32 = 256;

/// Katz reads two iterates back every this many steps, not every step.
const KATZ_CHECK_INTERVAL: usize = 10;

/// The smallest HITS tolerance the `f32` kernel is sent. HITS tests the L1
/// change of a vector summing to 1, whose rounding noise in `f32` is of the
/// order of `2^-24` per unit of mass: below ~64 of those the iteration cannot
/// tell convergence from noise, runs to `max_iter` and then the CPU runs anyway.
/// Measured: at the engine's default `1e-8`, 1M nodes took 63 s on the GPU
/// against 3.4 s on one CPU core.
pub const HITS_MIN_TOLERANCE: f64 = 64.0 / (1u64 << 24) as f64;

#[repr(C)]
#[derive(Copy, Clone, bytemuck::Pod, bytemuck::Zeroable)]
struct SpmvParams {
    node_count: u32,
    scale: f32,
    uniform_base: f32,
    base_coef: f32,
}

/// One CSR, its per-source weights and base vector, resident on the device.
struct Pull<'a> {
    ctx: &'a GpuContext,
    pipeline: wgpu::ComputePipeline,
    offsets: wgpu::Buffer,
    nbrs: wgpu::Buffer,
    weight: wgpu::Buffer,
    base_vec: wgpu::Buffer,
    node_count: usize,
}

impl<'a> Pull<'a> {
    fn new(
        ctx: &'a GpuContext,
        offsets: &[usize],
        nbrs: &[usize],
        weight: &[f32],
        base_vec: &[f32],
    ) -> Result<Self, GpuError> {
        let node_count = weight.len();
        let max_buf = ctx.device.limits().max_buffer_size as usize;
        let largest = nbrs.len().max(node_count + 1) * std::mem::size_of::<u32>();
        if largest > max_buf {
            return Err(GpuError::DataTooLarge {
                requested: largest,
                available: max_buf,
            });
        }
        let offsets_u32: Vec<u32> = offsets.iter().map(|&o| o as u32).collect();
        // A storage binding cannot be empty: an edgeless graph still binds one slot.
        let mut nbrs_u32: Vec<u32> = nbrs.iter().map(|&t| t as u32).collect();
        if nbrs_u32.is_empty() {
            nbrs_u32.push(0);
        }
        Ok(Self {
            ctx,
            pipeline: ctx.create_compute_pipeline("spmv_pull", SHADER_SOURCE, "spmv_pull"),
            offsets: create_storage_buffer(ctx, "spmv_offsets", bytemuck::cast_slice(&offsets_u32)),
            nbrs: create_storage_buffer(ctx, "spmv_nbrs", bytemuck::cast_slice(&nbrs_u32)),
            weight: create_storage_buffer(ctx, "spmv_weight", bytemuck::cast_slice(weight)),
            base_vec: create_storage_buffer(ctx, "spmv_base", bytemuck::cast_slice(base_vec)),
            node_count,
        })
    }

    /// A read-write vector on the device, initialised to `data`.
    fn vector(&self, label: &str, data: &[f32]) -> wgpu::Buffer {
        create_storage_buffer_rw(self.ctx, label, bytemuck::cast_slice(data))
    }

    /// `y = base + scale * A x`, with `base = uniform_base + base_coef * base_vec`.
    fn step(
        &self,
        x: &wgpu::Buffer,
        y: &wgpu::Buffer,
        scale: f64,
        uniform_base: f64,
        base_coef: f64,
    ) -> Result<(), GpuError> {
        let params = SpmvParams {
            node_count: self.node_count as u32,
            scale: scale as f32,
            uniform_base: uniform_base as f32,
            base_coef: base_coef as f32,
        };
        let params_buf =
            create_uniform_buffer(self.ctx, "spmv_params", bytemuck::bytes_of(&params));
        let layout = self.pipeline.get_bind_group_layout(0);
        let bind_group = self
            .ctx
            .device
            .create_bind_group(&wgpu::BindGroupDescriptor {
                label: Some("spmv_bind_group"),
                layout: &layout,
                entries: &[
                    bind(0, &self.offsets),
                    bind(1, &self.nbrs),
                    bind(2, &self.weight),
                    bind(3, &self.base_vec),
                    bind(4, x),
                    bind(5, y),
                    bind(6, &params_buf),
                ],
            });
        let workgroups = (self.node_count as u32).div_ceil(WORKGROUP_SIZE);
        try_dispatch_compute(self.ctx, &self.pipeline, &bind_group, workgroups)
    }

    fn read(&self, v: &wgpu::Buffer) -> Result<Vec<f64>, GpuError> {
        Ok(download_f32(self.ctx, v, self.node_count)?
            .into_iter()
            .map(f64::from)
            .collect())
    }
}

fn bind(binding: u32, buffer: &wgpu::Buffer) -> wgpu::BindGroupEntry<'_> {
    wgpu::BindGroupEntry {
        binding,
        resource: buffer.as_entire_binding(),
    }
}

fn wgpu_context() -> Result<&'static GpuContext, GpuError> {
    crate::runtime::GpuRuntime::init()
        .wgpu()
        .ok_or(GpuError::NoAdapter)
}

fn out_degree(out_offsets: &[usize], i: usize) -> usize {
    out_offsets[i + 1] - out_offsets[i]
}

/// The CPU's convergence measure: the L1 distance between two iterates.
fn l1(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(x, y)| (x - y).abs()).sum()
}

/// ArticleRank on the GPU; the same recurrence as
/// `samyama_graph_algorithms::article_rank`: `iterations` steps from `1/n`,
/// each giving `(1 - damping)/n + damping * sum_{u->v} rank[u] / (deg(u) + avg)`.
pub fn gpu_article_rank(
    node_count: usize,
    out_offsets: &[usize],
    in_offsets: &[usize],
    in_sources: &[usize],
    damping: f64,
    iterations: usize,
) -> Result<Vec<f64>, GpuError> {
    let n = node_count;
    if n == 0 {
        return Ok(Vec::new());
    }
    let ctx = wgpu_context()?;
    let avg_out = (0..n)
        .map(|i| out_degree(out_offsets, i) as f64)
        .sum::<f64>()
        / n as f64;
    let weight: Vec<f32> = (0..n)
        .map(|u| match out_degree(out_offsets, u) {
            0 => 0.0,
            d => (1.0 / (d as f64 + avg_out)) as f32,
        })
        .collect();
    let pull = Pull::new(ctx, in_offsets, in_sources, &weight, &vec![0.0; n])?;
    let mut x = pull.vector("ar_a", &vec![(1.0 / n as f64) as f32; n]);
    let mut y = pull.vector("ar_b", &vec![0.0; n]);
    for _ in 0..iterations {
        pull.step(&x, &y, damping, (1.0 - damping) / n as f64, 0.0)?;
        std::mem::swap(&mut x, &mut y);
    }
    pull.read(&x)
}

/// Katz centrality on the GPU; the same recurrence and stopping rule as
/// `samyama_graph_algorithms::katz_centrality`: from `0`, `x = alpha * A^T x + beta`
/// over incoming edges, until the L1 change is below `n * tol`, then scaled to
/// unit L2 norm. `None` when it has not converged in `max_iter` steps.
pub fn gpu_katz(
    node_count: usize,
    in_offsets: &[usize],
    in_sources: &[usize],
    alpha: f64,
    beta: f64,
    max_iter: usize,
    tol: f64,
) -> Result<Option<Vec<f64>>, GpuError> {
    let n = node_count;
    if n == 0 {
        return Ok(Some(Vec::new()));
    }
    let ctx = wgpu_context()?;
    let pull = Pull::new(ctx, in_offsets, in_sources, &vec![1.0; n], &vec![0.0; n])?;
    let mut x = pull.vector("katz_a", &vec![0.0; n]);
    let mut y = pull.vector("katz_b", &vec![0.0; n]);
    for step in 1..=max_iter {
        pull.step(&x, &y, alpha, beta, 0.0)?;
        // The test is the CPU's, on two consecutive iterates, but only every
        // KATZ_CHECK_INTERVAL steps: a converged iterate keeps converging, so
        // stopping a few steps after the CPU would changes it by less than the
        // tolerance, and the read-back per step is what made this slow.
        if step % KATZ_CHECK_INTERVAL != 0 && step != max_iter {
            std::mem::swap(&mut x, &mut y);
            continue;
        }
        let last = pull.read(&x)?;
        let now = pull.read(&y)?;
        if l1(&now, &last) < n as f64 * tol {
            let norm = now.iter().map(|v| v * v).sum::<f64>().sqrt();
            let scaled = if norm > 0.0 {
                now.iter().map(|v| v / norm).collect()
            } else {
                now
            };
            return Ok(Some(scaled));
        }
        std::mem::swap(&mut x, &mut y);
    }
    Ok(None)
}

/// Personalised PageRank on the GPU; the same recurrence and stopping rule as
/// `samyama_graph_algorithms::personalised_page_rank`. `teleport` is the
/// teleport distribution (summing to 1); dangling nodes' mass is returned to
/// it, not spread uniformly. Returns the last iterate whether or not it met
/// `n * tol`, as the CPU version does.
#[allow(clippy::too_many_arguments)] // mirrors the CPU signature plus the CSR
pub fn gpu_personalised_page_rank(
    node_count: usize,
    out_offsets: &[usize],
    in_offsets: &[usize],
    in_sources: &[usize],
    teleport: &[f64],
    damping: f64,
    max_iter: usize,
    tol: f64,
) -> Result<Vec<f64>, GpuError> {
    let n = node_count;
    if n == 0 {
        return Ok(Vec::new());
    }
    let ctx = wgpu_context()?;
    let dangling: Vec<usize> = (0..n)
        .filter(|&i| out_degree(out_offsets, i) == 0)
        .collect();
    let weight: Vec<f32> = (0..n)
        .map(|u| match out_degree(out_offsets, u) {
            0 => 0.0,
            d => (1.0 / d as f64) as f32,
        })
        .collect();
    let teleport_f32: Vec<f32> = teleport.iter().map(|&t| t as f32).collect();
    let pull = Pull::new(ctx, in_offsets, in_sources, &weight, &teleport_f32)?;
    let mut x = pull.vector("ppr_a", &teleport_f32);
    let mut y = pull.vector("ppr_b", &vec![0.0; n]);
    let mut last: Vec<f64> = teleport_f32.iter().map(|&t| f64::from(t)).collect();
    for _ in 0..max_iter {
        let dangling_mass: f64 = dangling.iter().map(|&i| last[i]).sum();
        // rank[v] = damping * (sum + dangling * t[v]) + (1 - damping) * t[v]
        pull.step(
            &x,
            &y,
            damping,
            0.0,
            damping * dangling_mass + (1.0 - damping),
        )?;
        let now = pull.read(&y)?;
        let converged = l1(&now, &last) < n as f64 * tol;
        last = now;
        std::mem::swap(&mut x, &mut y);
        if converged {
            break;
        }
    }
    Ok(last)
}

/// `1 / sum`, or `1` when the sum is not positive -- the CPU's `normalise_sum`
/// leaves such a vector as it is.
/// HITS scores: `(hubs, authorities)`.
pub type HubsAuthorities = (Vec<f64>, Vec<f64>);

fn inverse_sum(v: &[f64]) -> f64 {
    let s: f64 = v.iter().sum();
    if s > 0.0 {
        1.0 / s
    } else {
        1.0
    }
}

/// HITS on the GPU; the same recurrence and stopping rule as
/// `samyama_graph_algorithms::hits`. Returns `(hubs, authorities)`, each summing
/// to 1, or `None` when the hubs' L1 change has not fallen below `tol` (not
/// `n * tol`) in `max_iter` iterations -- and, without touching the device,
/// when `tol` is below [`HITS_MIN_TOLERANCE`]; the caller checks that first.
///
/// The device holds unnormalised vectors; each step's input is normalised by
/// passing `1 / sum` as the kernel's `scale`, so nothing is uploaded between
/// steps.
pub fn gpu_hits(
    node_count: usize,
    out_offsets: &[usize],
    out_targets: &[usize],
    in_offsets: &[usize],
    in_sources: &[usize],
    max_iter: usize,
    tol: f64,
) -> Result<Option<HubsAuthorities>, GpuError> {
    let n = node_count;
    if n == 0 {
        return Ok(Some((Vec::new(), Vec::new())));
    }
    if tol < HITS_MIN_TOLERANCE {
        return Ok(None);
    }
    let ctx = wgpu_context()?;
    let ones = vec![1.0_f32; n];
    let zeros = vec![0.0_f32; n];
    // authority[v] = sum of the hubs pointing at v: a pull over predecessors.
    let to_auth = Pull::new(ctx, in_offsets, in_sources, &ones, &zeros)?;
    // hub[v] = sum of the authorities v points at: a pull over successors.
    let to_hub = Pull::new(ctx, out_offsets, out_targets, &ones, &zeros)?;

    let start = (1.0 / n as f64) as f32;
    let mut hub_raw = to_auth.vector("hits_hub_a", &vec![start; n]);
    let mut hub_next = to_auth.vector("hits_hub_b", &zeros);
    let auth_raw = to_auth.vector("hits_auth", &zeros);
    let mut hubs: Vec<f64> = vec![f64::from(start); n];
    let mut hub_scale = inverse_sum(&hubs);
    for _ in 0..max_iter {
        to_auth.step(&hub_raw, &auth_raw, hub_scale, 0.0, 0.0)?;
        let auth_now = to_auth.read(&auth_raw)?;
        let auth_scale = inverse_sum(&auth_now);
        to_hub.step(&auth_raw, &hub_next, auth_scale, 0.0, 0.0)?;
        let hub_now_raw = to_hub.read(&hub_next)?;
        hub_scale = inverse_sum(&hub_now_raw);
        let hub_now: Vec<f64> = hub_now_raw.iter().map(|h| h * hub_scale).collect();
        let err = l1(&hub_now, &hubs);
        hubs = hub_now;
        std::mem::swap(&mut hub_raw, &mut hub_next);
        if err < tol {
            let auth: Vec<f64> = auth_now.iter().map(|a| a * auth_scale).collect();
            return Ok(Some((hubs, auth)));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inverse_sum_leaves_an_all_zero_vector_alone() {
        assert_eq!(inverse_sum(&[0.0, 0.0]), 1.0);
        assert_eq!(inverse_sum(&[1.0, 3.0]), 0.25);
    }

    #[test]
    fn l1_is_the_sum_of_absolute_differences() {
        assert_eq!(l1(&[1.0, -2.0], &[0.5, 1.0]), 3.5);
    }
}
