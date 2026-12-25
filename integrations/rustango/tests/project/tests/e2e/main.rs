//! The real program with real servers, because nothing less would show the exit codes.
#![allow(clippy::unwrap_used, reason = "clippy does not see that the helpers are tests too")]

mod gate;
mod order;
mod project;
mod runs;
mod servers;
#[cfg(feature = "tenancy")]
mod tenants;
mod verbs;
