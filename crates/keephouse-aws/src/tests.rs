//! Tests against [`crate::fake`], an AWS inside the test process.

mod changes;
mod contract;
mod errors;
mod exec;
mod iam;
mod launch;
mod moto;
mod names;
mod secrets;
mod steps;
mod topology;
mod traffic;

use keephouse_core::{Error, Result};

/// The rules that refused.
fn rules<T: std::fmt::Debug>(result: Result<T>) -> Vec<String> {
    match result {
        Err(Error::Refused(refusals)) => refusals.into_iter().map(|r| r.rule).collect(),
        other => panic!("this should be refused, not {other:?}"),
    }
}

/// The text of the error.
fn error<T: std::fmt::Debug>(result: Result<T>) -> String {
    result.expect_err("this should be an error").to_string()
}
