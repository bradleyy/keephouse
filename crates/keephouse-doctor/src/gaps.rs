//! What a check could not see.

use std::fmt::Display;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::future::join_all;
use keephouse_core::check::{Finding, Gap, Looked};
use keephouse_core::sql::Sql;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Result};
use keephouse_server::system;

/// The places a check could not look at, each with the reason.
///
/// A check with gaps still reports what it found elsewhere, and never counts as passed.
#[derive(Debug, Default)]
pub struct Gaps(Vec<Gap>);

pub(crate) fn gap(place: impl Into<String>, reason: impl Display) -> Gap {
    Gap { place: place.into(), reason: brief(reason) }
}

impl Gaps {
    /// `place` is the name of a node where there is one, so that the report can group by it.
    pub fn add(&mut self, place: impl Into<String>, reason: impl Display) {
        self.0.push(gap(place, reason));
    }

    pub(crate) fn extend(&mut self, more: Self) {
        self.0.extend(more.0);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// After a second look: the gaps of the first stay, except at the places that the second one saw.
    pub(crate) fn keep_unseen(&mut self, first: Self) {
        // A gap without a place is about the whole check.
        let is_unseen = |gap: &Gap| self.0.iter().any(|now| now.place == gap.place || now.place.is_empty());
        let unseen = first.0.into_iter().filter(is_unseen).collect();
        self.add_new(Self(unseen));
    }

    /// Without those that are there already.
    pub(crate) fn add_new(&mut self, more: Self) {
        for gap in more.0 {
            if !self.0.contains(&gap) {
                self.0.push(gap);
            }
        }
    }

    /// Hand over what the check knows before it goes on, for example to look a second time. Should its time
    /// run out, the report shows this and says that it was not confirmed.
    pub fn so_far(&self, findings: &[Finding]) {
        let handed_over = Looked { findings: findings.to_vec(), gaps: self.0.clone() };
        // Outside of a report there is nobody to hand it to.
        let _ = HANDOVER.try_with(|place| *place.lock().unwrap_or_else(PoisonError::into_inner) = handed_over);
    }

    /// The result of a check that found `findings`.
    #[must_use]
    pub fn finish(self, findings: Vec<Finding>) -> Looked {
        Looked { findings, gaps: self.0 }
    }
}

tokio::task_local! {
    /// What a check had when it last called [`Gaps::so_far`].
    static HANDOVER: Arc<Mutex<Looked>>;
}

/// Let `check` run and collect what it hands over, which stays when the check is cut off.
pub(crate) async fn collecting<T>(check: impl Future<Output = T>) -> (T, Looked) {
    let place = Arc::<Mutex<Looked>>::default();
    let result = HANDOVER.scope(place.clone(), check).await;
    let handed_over = std::mem::take(&mut *place.lock().unwrap_or_else(PoisonError::into_inner));
    (result, handed_over)
}

/// An error is one gap at `place`.
pub(crate) fn seen_at(place: &str, looked: Result<Looked>) -> Looked {
    looked.unwrap_or_else(|error| Looked { findings: Vec::new(), gaps: vec![gap(place, error)] })
}

/// An error when a row policy hides rows of one of these system tables from us, because then a missing row means nothing.
/// A check that asks whether every table shows need not ask this: it covers all tables but those that a server creates
/// when it first needs them.
pub(crate) async fn shows_all_rows(sql: &dyn Sql, node: &Node, tables: &[&str]) -> Result<()> {
    if system::no_policy_hides(sql, node, tables).await? {
        return Ok(());
    }
    let tables: Vec<_> = tables.iter().map(|table| format!("system.{table}")).collect();
    let reason = "a row policy hides rows from the ClickHouse user that kh uses; drop it for that user. It is on";
    Err(Error::Other(format!("{reason} {}", tables.join(" or ")).into()))
}

/// What nobody was asked about cannot be called healthy.
const NOBODY: &str = "there is no node to look at";

/// Ask several nodes the same thing at once, for a check that compares their answers. No nodes at all is a
/// gap too.
pub async fn ask_each<'a, T, Fut>(
    nodes: impl IntoIterator<Item = &'a Node>,
    ask: impl Fn(&'a Node) -> Fut,
) -> (Vec<(&'a Node, T)>, Gaps)
where
    Fut: Future<Output = Result<T>>,
{
    let mut answers = Vec::new();
    let mut gaps = Gaps::default();
    let asked = nodes.into_iter().map(|node| {
        let answer = ask(node);
        async move { (node, answer.await) }
    });
    for (node, answer) in join_all(asked).await {
        match answer {
            Ok(answer) => answers.push((node, answer)),
            Err(error) => gaps.add(&node.name, error),
        }
    }
    if answers.is_empty() && gaps.0.is_empty() {
        gaps.add("", NOBODY);
    }
    (answers, gaps)
}

/// Look at several nodes at once, for a check that judges each on its own. A node that could not be looked at is a gap,
/// and so is having no node at all.
pub async fn look_at_each<'a, Fut>(nodes: impl IntoIterator<Item = &'a Node>, look: impl Fn(&'a Node) -> Fut) -> Looked
where
    Fut: Future<Output = Result<Looked>>,
{
    let looked = nodes.into_iter().map(|node| {
        let found = look(node);
        async move { seen_at(&node.name, found.await) }
    });
    let looked = join_all(looked).await;
    let (mut findings, mut gaps) = (Vec::new(), Gaps::default());
    if looked.is_empty() {
        gaps.add("", NOBODY);
    }
    for one in looked {
        findings.extend(one.findings);
        gaps.0.extend(one.gaps);
    }
    gaps.finish(findings)
}
