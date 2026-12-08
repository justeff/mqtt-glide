//! Shared wire helpers for the MQTT 5 codec: `framing` (fixed header, Remaining Length),
//! `primitives` (§1.5 data types) and the `ensure!` macro.

/// Helper macro for early error return on condition failure
macro_rules! ensure {
    ($cond:expr, $e:expr) => {
        if !($cond) {
            return Err($e);
        }
    };
}

mod framing;
mod primitives;

pub(crate) use framing::*;
pub(crate) use primitives::*;
