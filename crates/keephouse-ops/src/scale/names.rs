//! What a new node is called, and which Keeper id it gets.

use std::collections::BTreeSet;
use std::ops::Range;

use keephouse_core::{Error, Node, Refusal, Result};
use uuid::Uuid;

use crate::begin::OperationId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Names {
    pub name: String,
    pub host: String,
    /// `None` for a node that runs only Keeper.
    pub replica: Option<String>,
}

impl Names {
    pub fn of(node: &Node) -> Self {
        Self { name: node.name.clone(), host: node.host.clone(), replica: node.replica.clone() }
    }

    /// Like the last of `siblings`, with the next number that nothing in `used` has.
    ///
    /// # Errors
    /// When there are no siblings, or their host names have nothing to do with their names.
    pub fn after<'a>(
        siblings: impl IntoIterator<Item = &'a Node>,
        used: &BTreeSet<String>,
    ) -> std::result::Result<Self, Refusal> {
        let last = siblings.into_iter().max_by_key(|n| (split(&n.name).1, &n.name));
        let last = last.ok_or_else(|| Refusal::new("unclear-name", "there is no node to name the new one after"))?;
        let domain = last.host.strip_prefix(&last.name).filter(|rest| rest.is_empty() || rest.starts_with('.'));
        let Some(domain) = domain.filter(|_| !last.name.is_empty()) else {
            let reason = format!(
                "the host name `{}` does not begin with the node's name, `{}`, so a new node cannot be named like it",
                last.host, last.name
            );
            return Err(Refusal::new("unclear-name", reason)
                .with_fix("Give the nodes Name tags that are the first part of their host names"));
        };
        let name = next(&last.name, |name| !used.contains(name) && !used.contains(&format!("{name}{domain}")));
        let replica = last.replica.as_ref().map(|replica| {
            if *replica == last.name { name.clone() } else { next(replica, |replica| !used.contains(replica)) }
        });
        Ok(Self { host: format!("{name}{domain}"), name, replica })
    }
}

/// The number at the end, and what is before it. `web` counts as the first one, so `web-2` follows.
fn split(name: &str) -> (String, u64, usize) {
    let stem = name.trim_end_matches(|c: char| c.is_ascii_digit());
    let digits = &name[stem.len()..];
    match digits.parse() {
        Ok(number) => (stem.to_owned(), number, digits.len()),
        Err(_) => (format!("{name}-"), 1, 0),
    }
}

fn next(name: &str, is_free: impl Fn(&String) -> bool) -> String {
    let (stem, mut number, width) = split(name);
    loop {
        number += 1;
        let name = format!("{stem}{number:0width$}");
        if is_free(&name) {
            return name;
        }
    }
}

/// A Keeper id that no member of any cluster had before: the second at which the operation began,
/// counted from 2024.
///
/// The next free number would not do. Once the member with the highest id is gone for good, nothing in
/// the cluster remembers it. A process that is still around under that id could then vote for the new
/// one, and Keeper 26.3 aborts when a member comes back.
///
/// # Errors
/// When the operation's id holds no time.
pub fn new_keeper_id(operation: &OperationId) -> Result<u32> {
    const START_OF_2024: u64 = 1_704_067_200;
    let nonce = operation.as_str().rsplit(':').next().and_then(|nonce| Uuid::try_parse(nonce).ok());
    let seconds = nonce.and_then(|nonce| nonce.get_timestamp()).map(|time| time.to_unix().0);
    let id = seconds.and_then(|seconds| u32::try_from(seconds.checked_sub(START_OF_2024)?).ok());
    // Keeper reads its ids as signed numbers.
    id.filter(|id| *id > 0 && i32::try_from(*id).is_ok()).ok_or_else(|| {
        Error::Config(format!("the operation `{operation}` has no usable start time; check this machine's clock"))
    })
}

/// The ids that the machines of one operation can get. No operation launches so many.
pub(crate) fn own_keeper_ids(operation: &OperationId) -> Result<Range<u32>> {
    let first = new_keeper_id(operation)?;
    Ok(first..first.saturating_add(10))
}

/// [`new_keeper_id`], or a later one when earlier machines of the operation are gone and had that id. `used` has
/// those of all machines that the provider still shows and of all members.
///
/// The ids of an operation only go up. The first machine may be forgotten when the third is launched, and a
/// member that comes back is as bad as one that is there twice.
///
/// # Errors
/// Those of [`new_keeper_id`].
pub(crate) fn next_keeper_id(operation: &OperationId, used: &BTreeSet<u32>) -> Result<u32> {
    let own = own_keeper_ids(operation)?;
    Ok(used.range(own.clone()).next_back().map_or(own.start, |last| last + 1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::cluster;

    fn named(names: &[(&str, &str, &str)]) -> Vec<Node> {
        let node = cluster().node("s1r1");
        let named = |(name, host, replica): &(&str, &str, &str)| Node {
            name: (*name).into(),
            host: (*host).into(),
            replica: (!replica.is_empty()).then(|| (*replica).into()),
            ..node.clone()
        };
        names.iter().map(named).collect()
    }

    #[test]
    fn a_name_goes_on_counting_and_is_never_one_that_was_used() {
        for (siblings, used, expected) in [
            (
                vec![("ch-1-1", "ch-1-1", "ch-1-1"), ("ch-1-2", "ch-1-2", "ch-1-2")],
                vec![],
                ("ch-1-3", "ch-1-3", "ch-1-3"),
            ),
            // By number, not by letter, and with a domain.
            (vec![("ch10", "ch10.db", "r10"), ("ch9", "ch9.db", "r9")], vec![], ("ch11", "ch11.db", "r11")),
            (vec![("ch-01", "ch-01.x.y", "01")], vec![], ("ch-02", "ch-02.x.y", "02")),
            (vec![("ch-09", "ch-09", "09")], vec![], ("ch-10", "ch-10", "10")),
            (vec![("main", "main", "main")], vec![], ("main-2", "main-2", "main-2")),
            // A name, a host and a replica that somebody had.
            (vec![("s1", "s1.sim", "s1")], vec!["s2", "s3.sim"], ("s4", "s4.sim", "s4")),
            (vec![("s1", "s1.sim", "r1")], vec!["r2", "r3"], ("s2", "s2.sim", "r4")),
            // More digits than a number has are part of the name.
            (
                vec![("a99999999999999999999", "a99999999999999999999", "")],
                vec![],
                ("a99999999999999999999-2", "a99999999999999999999-2", ""),
            ),
        ] {
            let used = used.into_iter().map(ToOwned::to_owned).collect();
            let names = Names::after(&named(&siblings), &used).unwrap();
            let replica = names.replica.as_deref().unwrap_or_default();
            assert_eq!((names.name.as_str(), names.host.as_str(), replica), expected, "{siblings:?}");
        }
    }

    #[test]
    fn a_host_that_is_not_made_from_the_name_is_not_guessed() {
        for (name, host) in [("ch-1", "ip-10-0-0-12.internal"), ("ch-1", "ch-12"), ("", "ch-1")] {
            let refused = Names::after(&named(&[(name, host, "r1")]), &BTreeSet::new()).unwrap_err();
            assert_eq!(refused.rule, "unclear-name");
            assert!(refused.reason.contains(host), "{refused}");
        }
        assert_eq!(Names::after(&[], &BTreeSet::new()).unwrap_err().rule, "unclear-name");
    }

    #[test]
    fn a_keeper_id_is_the_same_for_the_same_operation_only() {
        let at = |id: &str| new_keeper_id(&OperationId::parse(&format!("add:keeper:{id}")).unwrap());
        // 2024-12-20 15:11:51 UTC, and one second later.
        assert_eq!(at("0193e4a0-0000-7000-8000-000000000001").unwrap(), 30_640_311);
        assert_eq!(at("0193e4a0-03e8-7000-8000-000000000002").unwrap(), 30_640_312);
        // The clock says 1970.
        assert!(at("00000000-0001-7000-8000-000000000001").is_err());
        let now = new_keeper_id(&OperationId::new("add", "keeper").unwrap()).unwrap();
        assert!(now > 60_000_000 && i32::try_from(now).is_ok(), "{now}");
    }

    #[test]
    fn the_keeper_ids_of_an_operation_only_go_up() {
        let operation = OperationId::parse("add:keeper:0193e4a0-0000-7000-8000-000000000001").unwrap();
        let next = |used: &[u32]| next_keeper_id(&operation, &used.iter().copied().collect()).unwrap() - 30_640_311;
        assert_eq!(next(&[1, 2, 3, 30_640_310, 40_000_000]), 0);
        assert_eq!(next(&[1, 30_640_311]), 1);
        // The provider has forgotten the first machine.
        assert_eq!(next(&[1, 30_640_312]), 2);
    }
}
