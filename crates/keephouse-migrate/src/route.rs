//! Where a statement has to go.

use keephouse_core::Refusal;
use serde::{Deserialize, Serialize};

use crate::action::{Action, Reach, Thing};
use crate::cluster::Host;
use crate::facts::Facts;

/// Where a statement is sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "route", rename_all = "kebab-case")]
pub enum Route {
    /// To any one server. ClickHouse itself brings it to the others, if there are any.
    Once,
    /// With ON CLUSTER.
    Queue,
    /// To these hosts themselves, as `host:port`.
    Hosts { hosts: Vec<String> },
}

/// What a route depends on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Shape {
    pub replicated: bool,
    pub in_replicated_database: bool,
    /// The servers keep it in Keeper, where one of them puts it for all.
    pub in_keeper: bool,
}

impl Shape {
    pub fn of(facts: &Facts) -> Self {
        Self {
            replicated: facts.is_replicated(),
            in_replicated_database: facts.in_replicated_database(),
            in_keeper: false,
        }
    }
}

/// Where a statement has to go so that every host gets it, and none gets it twice.
///
/// # Errors
/// When there is no safe way with the connections at hand.
pub(crate) fn route(action: &Action, shape: Shape, hosts: &[Host]) -> Result<Route, Refusal> {
    let alive: Vec<&Host> = hosts.iter().filter(|h| !h.left_behind).collect();
    if hosts.len() == 1 {
        return Ok(Route::Once);
    }
    let shards = hosts.iter().map(|h| h.shard).max().unwrap_or(1);
    let everywhere = |what: &str| {
        // Each host does this for itself, so a host that is away misses it.
        if alive.len() < hosts.len() {
            return Err(
                Refusal::new("host-down", format!("{what} needs every host")).with_fix("Bring the host back first")
            );
        }
        if !hosts.iter().all(|h| h.direct) {
            return Err(needs_hosts(what));
        }
        Ok(Route::Hosts { hosts: hosts.iter().map(label).collect() })
    };
    let per_table = |what: &str| {
        if !shape.replicated {
            return everywhere(what);
        }
        if shards == 1 {
            return Ok(Route::Once);
        }
        let mut chosen: Vec<String> = Vec::new();
        for shard in 1..=shards {
            match alive.iter().find(|h| h.shard == shard && h.direct) {
                Some(host) => chosen.push(label(host)),
                None => return Err(needs_hosts(what)),
            }
        }
        Ok(Route::Hosts { hosts: chosen })
    };
    match action {
        Action::Run { reach: Reach::Host, .. }
        | Action::Create { thing: Thing::Function, .. }
        | Action::Replace { thing: Thing::Function, .. }
        | Action::Drop { thing: Thing::Function, .. }
            if shape.in_keeper =>
        {
            Ok(Route::Once)
        }
        Action::Run { reach: Reach::Host, .. } => Ok(Route::Queue),
        Action::Insert { .. } | Action::Run { reach: Reach::Once, .. } | Action::Rebuild { .. } => Ok(Route::Once),
        // The database brings it to every host, and once to each shard of a replicated table.
        Action::Create { thing: Thing::Table, .. }
        | Action::Replace { thing: Thing::Table, .. }
        | Action::Drop { thing: Thing::Table, .. }
        | Action::Rename { thing: Thing::Table, .. }
        | Action::Exchange { .. }
        | Action::Alter { .. }
        | Action::Mutate { .. }
        | Action::Rework { .. }
        | Action::Run { reach: Reach::Table, .. }
            if shape.in_replicated_database =>
        {
            Ok(Route::Once)
        }
        Action::Run { reach: Reach::Parts, .. } if shape.in_replicated_database => per_table("this statement"),
        // The queue may hand a statement to a host twice if that host dies at the wrong moment, so
        // only statements that take it go through there.
        Action::Exchange { .. } => everywhere("EXCHANGE"),
        Action::Replace { holds_data: true, .. } => everywhere("CREATE OR REPLACE TABLE"),
        Action::Mutate { .. } => per_table("a change of rows"),
        Action::Run { reach: Reach::Table | Reach::Parts, harmless: false, .. } => per_table("this statement"),
        Action::Create { .. }
        | Action::Replace { .. }
        | Action::Drop { .. }
        | Action::Rename { .. }
        | Action::Alter { .. }
        | Action::Rework { .. }
        | Action::Run { .. } => Ok(Route::Queue),
    }
}

fn needs_hosts(what: &str) -> Refusal {
    Refusal::new("needs-every-host", format!("{what} has to be sent to certain hosts, and the connection leads to any"))
        .with_fix("Give the address of every host")
}

pub(crate) fn label(host: &Host) -> String {
    format!("{}:{}", host.name, host.port)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::action::Name;

    #[test]
    fn harmful_statements_stay_out_of_the_queue() {
        let host = |number: u32, shard: u32| Host::fake(&format!("ch{number}"), shard, number);
        let name = |name: &str| Name { database: Some("d".into()), name: name.into() };
        let hosts = [host(1, 1), host(2, 1), host(3, 2), host(4, 2)];
        let shape = Shape { replicated: true, ..Shape::default() };
        let table = || name("a");
        let within = Shape { in_replicated_database: true, ..shape };
        let run = |reach, harmless| Action::Run { table: Some(table()), reach, harmless, known: true };
        let to = |hosts: &[&str]| Ok(Route::Hosts { hosts: hosts.iter().map(ToString::to_string).collect() });
        let all = ["ch1:9000", "ch2:9000", "ch3:9000", "ch4:9000"];
        for (action, shape, expected) in [
            (Action::Exchange { first: table(), second: name("b") }, shape, to(&all)),
            (Action::Mutate { table: table() }, shape, to(&["ch1:9000", "ch3:9000"])),
            (Action::Mutate { table: table() }, Shape::default(), to(&all)),
            (Action::Drop { thing: Thing::Table, name: table(), if_present: false }, shape, Ok(Route::Queue)),
            (run(Reach::Parts, true), shape, Ok(Route::Queue)),
            (run(Reach::Parts, false), shape, to(&["ch1:9000", "ch3:9000"])),
            // Measured on 26.12: a `Replicated` database spreads UPDATE and TRUNCATE, but not OPTIMIZE and
            // the commands for partitions.
            (Action::Exchange { first: table(), second: name("b") }, within, Ok(Route::Once)),
            (Action::Mutate { table: table() }, within, Ok(Route::Once)),
            (run(Reach::Table, false), within, Ok(Route::Once)),
            (run(Reach::Parts, true), within, to(&["ch1:9000", "ch3:9000"])),
            (run(Reach::Parts, false), Shape { replicated: false, ..within }, to(&all)),
            (run(Reach::Host, true), Shape::default(), Ok(Route::Queue)),
            (run(Reach::Host, true), Shape { in_keeper: true, ..Shape::default() }, Ok(Route::Once)),
        ] {
            assert_eq!(route(&action, shape, &hosts), expected, "{action:?}");
        }
        assert_eq!(route(&Action::Mutate { table: table() }, shape, &hosts[..1]), Ok(Route::Once));
        let mut away = host(2, 1);
        away.left_behind = true;
        let refused = route(&Action::Exchange { first: table(), second: name("b") }, shape, &[host(1, 1), away]);
        assert_eq!(refused.unwrap_err().rule, "host-down");
    }
}
