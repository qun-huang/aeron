//! Transport adapters that bind the abstract `ControlPublication` /
//! `FragmentSource` traits (see `client::transport`) to a concrete Aeron
//! transport.
//!
//! Today only the rusteron-client backend is implemented (gated by the
//! `rusteron-transport` Cargo feature). The in-tree CMake+bindgen path
//! described in plan §4.2 is reserved for a follow-up.

#[cfg(feature = "rusteron-transport")]
pub mod rusteron;

#[cfg(feature = "rusteron-transport")]
pub use rusteron::{RusteronControlPublication, RusteronFragmentSource};
