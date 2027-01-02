//! GPU buffer helpers for uploading/downloading data

use crate::context::GpuContext;
use crate::error::GpuError;

/// CSR buffers uploaded to GPU
pub struct CsrBuffers {
    pub out_offsets: wgpu::Buffer,
    pub out_targets: wgpu::Buffer,
    pub in_offsets: wgpu::Buffer,
    pub in_sources: wgpu::Buffer,
    pub out_degrees: wgpu::Buffer,
    pub node_count: u32,
    pub edge_count: u32,
}

/// Upload raw CSR arrays to GPU buffers
///
/// All arrays should be u32. out_degrees is computed from out_offsets.
pub fn upload_csr(
    ctx: &GpuContext,
    node_count: usize,
    out_offsets: &[usize],
    out_targets: &[usize],
    in_offsets: &[usize],
    in_sources: &[usize],
) -> CsrBuffers {
    let out_offsets_u32: Vec<u32> = out_offsets.iter().map(|&x| x as u32).collect();
    let out_targets_u32: Vec<u32> = out_targets.iter().map(|&x| x as u32).collect();
    let in_offsets_u32: Vec<u32> = in_offsets.iter().map(|&x| x as u32).collect();
    let in_sources_u32: Vec<u32> = in_sources.iter().map(|&x| x as u32).collect();

    let out_degrees_u32: Vec<u32> = (0..node_count)
        .map(|i| (out_offsets[i + 1] - out_offsets[i]) as u32)
        .collect();

    let out_offsets_buf =
        create_storage_buffer(ctx, "out_offsets", bytemuck::cast_slice(&out_offsets_u32));
    let out_targets_buf =
        create_storage_buffer(ctx, "out_targets", bytemuck::cast_slice(&out_targets_u32));
    let in_offsets_buf =
        create_storage_buffer(ctx, "in_offsets", bytemuck::cast_slice(&in_offsets_u32));
    let in_sources_buf =
        create_storage_buffer(ctx, "in_sources", bytemuck::cast_slice(&in_sources_u32));
    let out_degrees_buf =
        create_storage_buffer(ctx, "out_degrees", bytemuck::cast_slice(&out_degrees_u32));

    CsrBuffers {
        out_offsets: out_offsets_buf,
        out_targets: out_targets_buf,
        in_offsets: in_offsets_buf,
        in_sources: in_sources_buf,
        out_degrees: out_degrees_buf,
        node_count: node_count as u32,
        edge_count: out_targets.len() as u32,
    }
}

/// Create a uniform buffer from data
pub fn create_uniform_buffer(ctx: &GpuContext, label: &str, data: &[u8]) -> wgpu::Buffer {
    use wgpu::util::DeviceExt;
    ctx.device
        .create_buffer_init(&wgpu::util::BufferInitDescriptor {
            label: Some(label),
            contents: data,
            usage: wgpu::BufferUsages::UNIFORM,
        })
}

/// Create a read-only storage buffer from data
pub fn create_storage_buffer(ctx: &GpuContext, label: &str, data: &[u8]) -> wgpu::Buffer {
    use wgpu::util::DeviceExt;
    ctx.device
        .create_buffer_init(&wgpu::util::BufferInitDescriptor {
            label: Some(label),
            contents: data,
            usage: wgpu::BufferUsages::STORAGE,
        })
}

/// Create a read-write storage buffer from data
pub fn create_storage_buffer_rw(ctx: &GpuContext, label: &str, data: &[u8]) -> wgpu::Buffer {
    use wgpu::util::DeviceExt;
    ctx.device
        .create_buffer_init(&wgpu::util::BufferInitDescriptor {
            label: Some(label),
            contents: data,
            usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        })
}

/// Create an empty read-write storage buffer of given size
pub fn create_empty_buffer_rw(ctx: &GpuContext, label: &str, size: u64) -> wgpu::Buffer {
    ctx.device.create_buffer(&wgpu::BufferDescriptor {
        label: Some(label),
        size,
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        mapped_at_creation: false,
    })
}

/// Create a staging buffer for reading back results
pub fn create_staging_buffer(ctx: &GpuContext, label: &str, size: u64) -> wgpu::Buffer {
    ctx.device.create_buffer(&wgpu::BufferDescriptor {
        label: Some(label),
        size,
        usage: wgpu::BufferUsages::MAP_READ | wgpu::BufferUsages::COPY_DST,
        mapped_at_creation: false,
    })
}

/// Download f32 data from a GPU buffer
pub fn download_f32(
    ctx: &GpuContext,
    source: &wgpu::Buffer,
    count: usize,
) -> Result<Vec<f32>, GpuError> {
    let size = (count * std::mem::size_of::<f32>()) as u64;
    let staging = create_staging_buffer(ctx, "staging_f32", size);

    let mut encoder = ctx
        .device
        .create_command_encoder(&wgpu::CommandEncoderDescriptor {
            label: Some("download_f32"),
        });
    encoder.copy_buffer_to_buffer(source, 0, &staging, 0, size);
    ctx.queue.submit(Some(encoder.finish()));

    let slice = staging.slice(..);
    let (tx, rx) = std::sync::mpsc::channel();
    slice.map_async(wgpu::MapMode::Read, move |result| {
        let _ = tx.send(result);
    });
    ctx.device.poll(wgpu::Maintain::Wait);
    crate::fault::check_readback()?;

    rx.recv()
        .map_err(|_| GpuError::BufferMapFailed("channel recv failed".into()))?
        .map_err(|e| GpuError::BufferMapFailed(e.to_string()))?;

    let data = slice.get_mapped_range();
    let result: Vec<f32> = bytemuck::cast_slice(&data).to_vec();
    drop(data);
    staging.unmap();

    Ok(result)
}

/// Download u32 data from a GPU buffer
pub fn download_u32(
    ctx: &GpuContext,
    source: &wgpu::Buffer,
    count: usize,
) -> Result<Vec<u32>, GpuError> {
    let size = (count * std::mem::size_of::<u32>()) as u64;
    let staging = create_staging_buffer(ctx, "staging_u32", size);

    let mut encoder = ctx
        .device
        .create_command_encoder(&wgpu::CommandEncoderDescriptor {
            label: Some("download_u32"),
        });
    encoder.copy_buffer_to_buffer(source, 0, &staging, 0, size);
    ctx.queue.submit(Some(encoder.finish()));

    let slice = staging.slice(..);
    let (tx, rx) = std::sync::mpsc::channel();
    slice.map_async(wgpu::MapMode::Read, move |result| {
        let _ = tx.send(result);
    });
    ctx.device.poll(wgpu::Maintain::Wait);
    crate::fault::check_readback()?;

    rx.recv()
        .map_err(|_| GpuError::BufferMapFailed("channel recv failed".into()))?
        .map_err(|e| GpuError::BufferMapFailed(e.to_string()))?;

    let data = slice.get_mapped_range();
    let result: Vec<u32> = bytemuck::cast_slice(&data).to_vec();
    drop(data);
    staging.unmap();

    Ok(result)
}

/// [`dispatch_compute`], refusing a workgroup count the device cannot take.
///
/// Every kernel here dispatches one dimension, and a dimension is capped at
/// `max_compute_workgroups_per_dimension` (65,535 on every wgpu backend this
/// crate targets): 16.7M items at 256 per workgroup. Above it wgpu raises a
/// validation error, which its default handler turns into a panic -- the
/// process dies instead of falling back to the CPU. Measured: triangle count
/// on a 2M-node, 17M-edge graph. This returns [`GpuError::DataTooLarge`]
/// first, which every caller already turns into a CPU fallback.
pub fn try_dispatch_compute(
    ctx: &GpuContext,
    pipeline: &wgpu::ComputePipeline,
    bind_group: &wgpu::BindGroup,
    workgroup_count: u32,
) -> Result<(), GpuError> {
    check_workgroups(
        workgroup_count,
        ctx.device.limits().max_compute_workgroups_per_dimension,
    )?;
    dispatch_compute(ctx, pipeline, bind_group, workgroup_count);
    Ok(())
}

/// `Err` when `workgroup_count` exceeds one dimension's `limit`.
pub(crate) fn check_workgroups(workgroup_count: u32, limit: u32) -> Result<(), GpuError> {
    if workgroup_count > limit {
        return Err(GpuError::DataTooLarge {
            requested: workgroup_count as usize,
            available: limit as usize,
        });
    }
    Ok(())
}

/// Dispatch a compute pipeline and wait for completion.
///
/// Panics (through wgpu's error handler) when `workgroup_count` exceeds the
/// device's per-dimension limit; [`try_dispatch_compute`] checks first.
pub fn dispatch_compute(
    ctx: &GpuContext,
    pipeline: &wgpu::ComputePipeline,
    bind_group: &wgpu::BindGroup,
    workgroup_count: u32,
) {
    let mut encoder = ctx
        .device
        .create_command_encoder(&wgpu::CommandEncoderDescriptor {
            label: Some("compute_dispatch"),
        });
    {
        let mut pass = encoder.begin_compute_pass(&wgpu::ComputePassDescriptor {
            label: Some("compute_pass"),
            timestamp_writes: None,
        });
        pass.set_pipeline(pipeline);
        pass.set_bind_group(0, bind_group, &[]);
        pass.dispatch_workgroups(workgroup_count, 1, 1);
    }
    ctx.queue.submit(Some(encoder.finish()));
}

#[cfg(test)]
mod dispatch_limit_tests {
    use super::*;

    #[test]
    fn a_workgroup_count_over_the_limit_is_an_error_not_a_panic() {
        assert!(check_workgroups(65_535, 65_535).is_ok());
        match check_workgroups(66_964, 65_535) {
            Err(GpuError::DataTooLarge {
                requested,
                available,
            }) => {
                assert_eq!((requested, available), (66_964, 65_535));
            }
            other => panic!("expected DataTooLarge, got {other:?}"),
        }
    }
}
