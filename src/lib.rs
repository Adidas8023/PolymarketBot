//! Compatibility shim for `PolyBot`.
//!
//! The trading application in `examples/arb_strategy` uses Polymarket's CLOB V2
//! Rust SDK directly. Re-export the same SDK from this package so the local
//! library target cannot accidentally compile or expose the old V1 SDK code that
//! still exists in this repository for historical reference.

pub use polymarket_client_sdk_v2::*;
