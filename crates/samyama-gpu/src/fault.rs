//! A GPU that is lost or busy in the middle of a kernel, on demand (HW-10, #2260).
//!
//! HW-10 asks that no query fails because a GPU is absent, busy, or lost
//! mid-execution. "Absent" is testable on any machine; "busy" and "lost" are
//! not, because nobody can unplug a device on cue. This module is the cue.
//!
//! One point, [`READBACK`], sits in every function that reads a kernel's
//! result back to the host: `buffer::download_f32` / `download_u32` for wgpu
//! and their CUDA twins. That is after the kernel was submitted and before its
//! answer exists, which is where a real lost device shows up: wgpu reports it
//! as a failed buffer map, CUDA as a failed device-to-host copy. Every kernel
//! reads back through these, so the one point covers all of them, including
//! ones added later.
//!
//! Armed with the `fail` crate's grammar, by `fail::cfg` in a test or the
//! `FAILPOINTS` environment variable in a server:
//!
//! | action | error | models |
//! |---|---|---|
//! | `return(lost)` (or `return`) | [`GpuError::BufferMapFailed`] naming a lost device | the device disappeared mid-kernel |
//! | `return(timeout)` | [`GpuError::Timeout`] | the device is busy and the kernel did not finish |
//!
//! Compiled only with the `failpoints` feature, which no release build enables;
//! without it [`check_readback`] is an inlined `Ok(())`.

use crate::error::GpuError;

/// The failpoint in every kernel's read-back.
pub const READBACK: &str = "gpu::readback";

/// The text a lost device injected at [`READBACK`] carries, so a log line can be
/// traced to the injection rather than mistaken for a real loss.
pub const INJECTED_LOSS: &str = "device lost (injected at gpu::readback)";

/// The error `return(arg)` at [`READBACK`] stands for.
pub fn injected(arg: Option<&str>) -> GpuError {
    match arg.map(str::trim) {
        Some("timeout") => GpuError::Timeout,
        _ => GpuError::BufferMapFailed(INJECTED_LOSS.to_string()),
    }
}

/// `Err` when [`READBACK`] is armed; called by each read-back before it reads.
#[cfg(feature = "failpoints")]
pub(crate) fn check_readback() -> Result<(), GpuError> {
    fail::fail_point!(READBACK, |arg: Option<String>| Err(injected(
        arg.as_deref()
    )));
    Ok(())
}

/// Without the `failpoints` feature there is nothing to inject.
#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub(crate) fn check_readback() -> Result<(), GpuError> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_argument_chooses_lost_or_busy() {
        assert!(matches!(injected(Some("timeout")), GpuError::Timeout));
        for arg in [None, Some("lost"), Some(" lost ")] {
            match injected(arg) {
                GpuError::BufferMapFailed(m) => assert_eq!(m, INJECTED_LOSS),
                other => panic!("{arg:?}: expected a failed map, got {other:?}"),
            }
        }
    }

    #[cfg(not(feature = "failpoints"))]
    #[test]
    fn without_the_feature_the_point_never_fires() {
        assert!(check_readback().is_ok());
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn an_armed_point_fails_the_read_back_and_disarming_restores_it() {
        let scenario = fail::FailScenario::setup();
        fail::cfg(READBACK, "return(timeout)").unwrap();
        assert!(matches!(check_readback(), Err(GpuError::Timeout)));
        fail::cfg(READBACK, "return(lost)").unwrap();
        assert!(matches!(
            check_readback(),
            Err(GpuError::BufferMapFailed(_))
        ));
        fail::remove(READBACK);
        assert!(check_readback().is_ok());
        scenario.teardown();
    }
}
