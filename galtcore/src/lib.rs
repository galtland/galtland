// SPDX-License-Identifier: AGPL-3.0-only

//! Identifiers, signing, wire format and per-peer checks. No I/O: callers pass bytes and the current time.

pub mod bars;
pub mod frame;
pub mod id;
pub mod link;
pub mod receive;
pub mod wire;
