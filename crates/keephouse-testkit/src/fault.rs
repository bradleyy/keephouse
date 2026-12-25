//! Making calls go wrong.

use crate::journal::{Call, Kind};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// The call fails and changes nothing, but the error does not say so.
    Fails(String),
    /// The call never leaves, and the caller is told: [`Error::NotSent`](keephouse_core::Error::NotSent). Only for
    /// scripts, files and SQL.
    NotSent(String),
    /// The script runs nothing and exits with this status and error text. Only for [`Kind::Run`].
    Exits(i32, String),
    /// The call changes nothing and never answers. A call with its own timeout then times out.
    Hangs,
    /// The call takes effect, but the caller gets an error.
    ReplyLost,
}

/// Which calls a [`Fault`] hits. By default the next one of its kind, once.
#[derive(Debug, Clone)]
pub struct On {
    kind: Kind,
    pattern: String,
    skip: u32,
    times: Option<u32>,
}

impl On {
    #[must_use]
    pub fn next(kind: Kind) -> Self {
        Self { kind, pattern: String::new(), skip: 0, times: Some(1) }
    }

    /// Only calls that match, as in [`Call::matches`].
    #[must_use]
    pub fn matching(mut self, pattern: impl Into<String>) -> Self {
        self.pattern = pattern.into();
        self
    }

    /// Let this many matching calls pass first.
    #[must_use]
    pub fn after(mut self, calls: u32) -> Self {
        self.skip = calls;
        self
    }

    #[must_use]
    pub fn times(mut self, calls: u32) -> Self {
        self.times = Some(calls);
        self
    }

    #[must_use]
    pub fn always(mut self) -> Self {
        self.times = None;
        self
    }
}

#[derive(Default)]
pub(crate) struct Faults(Vec<(On, Fault, u32)>);

impl Faults {
    pub fn add(&mut self, on: On, fault: Fault) {
        self.0.push((on, fault, 0));
    }

    /// The fault for this call, if any. The first one that matches wins.
    pub fn hit(&mut self, call: &Call) -> Option<Fault> {
        for (on, fault, hits) in &mut self.0 {
            if on.kind != call.kind || !call.matches(&on.pattern) || on.times == Some(0) {
                continue;
            }
            if on.skip > 0 {
                on.skip -= 1;
                continue;
            }
            on.times = on.times.map(|left| left - 1);
            *hits += 1;
            return Some(fault.clone());
        }
        None
    }

    pub fn unused(&self) -> Vec<String> {
        self.0.iter().filter(|(_, _, hits)| *hits == 0).map(|(on, fault, _)| format!("{fault:?} on {on:?}")).collect()
    }
}
