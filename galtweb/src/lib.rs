// SPDX-License-Identifier: AGPL-3.0-only

//! The part of the web page that is not JavaScript: which gateways to use, how to meet them through a relay, and what
//! to believe of what they send. Frames are checked by `galtcore`, as everywhere else.

pub mod mp4;
pub mod player;
pub mod sdp;
pub mod viewer;

#[cfg(target_arch = "wasm32")]
mod page;
