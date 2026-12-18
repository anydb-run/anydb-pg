//! Regression coverage for the two `07f3d` review passes.
//!
//! The suite is split into two modules so each file stays well under the
//! per-file line cap while the cargo target keeps its historical name.

#[path = "../issue07f3d_review/mod.rs"]
mod issue07f3d_review;
