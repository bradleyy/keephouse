//! What the replicas of a host have in Keeper, and how a new machine gets the place of the one before it.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::sql::literal;
use keephouse_schema::Object;
use keephouse_sql::{Lexer, TokenKind};

use super::{Act, Examiner, Found, Item, Lack, Live, Open, What, ledger, path};
use crate::catchup::book::Expect;
use crate::catchup::host::{Registered, View};

impl Examiner<'_> {
    /// Where the tables that this host lacks would be in Keeper.
    pub(super) fn taken_paths(
        &self,
        host: usize,
        live: &Live,
        found: &BTreeMap<Item, Found>,
        references: &BTreeMap<Item, Vec<usize>>,
    ) -> BTreeSet<String> {
        let missing = found.iter().filter(|(_, gap)| gap.what == What::Missing).map(|(item, _)| item);
        let mut paths: BTreeSet<String> =
            missing.flat_map(|item| self.places(host, live, item, references).unwrap_or_default()).collect();
        paths.extend(self.ledger_path(host));
        paths
    }

    /// The path of the ledger, for a host that lacks it.
    pub(super) fn ledger_path(&self, host: usize) -> Option<String> {
        let lacks =
            |view: &View| view.seen.as_ref().is_ok_and(|live| live.born.is_none() && live.get(&ledger()).is_none());
        let of = |(_, live): (usize, &Live)| live.get(&ledger()).and_then(path).map(ToOwned::to_owned);
        (self.cluster.is_some() && lacks(&self.views[host])).then(|| self.live().find_map(of))?
    }

    /// The paths of an object that this host lacks: of a table, or of what is inside a view.
    fn places(
        &self,
        host: usize,
        live: &Live,
        item: &Item,
        references: &BTreeMap<Item, Vec<usize>>,
    ) -> Option<BTreeSet<String>> {
        let (peer, wanted) = self.wanted(host, item, references, false)?;
        if self.views[peer].shard == self.views[host].shard {
            return Some(wanted.iter().filter_map(path).map(ToOwned::to_owned).collect());
        }
        let from = self.views[peer].seen.as_ref().ok()?.inventory.shard.as_ref()?;
        let shards = self.shard_macros(host, live);
        let of = |object| shards.iter().filter_map(move |to| on_shard(object, from, to));
        Some(wanted.iter().flat_map(of).collect())
    }

    /// The macro `shard` of a host. One without the database of the connection cannot be asked, and then the
    /// ledger may still know the machine before it. What does not fit leads to a path that is not there.
    fn shard_macros(&self, host: usize, live: &Live) -> BTreeSet<String> {
        if !live.no_database {
            return live.inventory.shard.iter().cloned().collect();
        }
        let replicas = self.ledger_path(host).and_then(|path| self.evidence.replicas.get(&path));
        let own = replicas.into_iter().flatten().filter(|r| self.is_heir(host, live, r));
        own.flat_map(|r| r.replica.match_indices('-').map(|(at, _)| r.replica[..at].to_owned())).collect()
    }

    /// Whether a replica in Keeper is that of the machine whose place this one has. That is one with the same
    /// name, or one that called its replicas the same and is not in the cluster any more.
    fn is_heir(&self, host: usize, live: &Live, replica: &Registered) -> bool {
        let view = &self.views[host];
        let macros = live.inventory.replica.iter();
        let mut same: BTreeSet<String> = macros.clone().cloned().collect();
        // As in the ledger.
        same.extend(macros.zip(&live.inventory.shard).map(|(replica, shard)| format!("{shard}-{replica}")));
        let others: Vec<&View> =
            self.views.iter().enumerate().filter(|(other, _)| *other != host).map(|(_, view)| view).collect();
        // Several servers on one machine have its name, and differ in their ports.
        if others.iter().any(|other| other.name == view.name) {
            return format!("{}:{}", replica.host, replica.port) == view.label;
        }
        // A host that does not answer may be the one, under a name that only Keeper knows.
        let all_answer = others.iter().all(|view| view.seen.as_ref().is_ok_and(|live| !live.no_database));
        let is_other = others.iter().any(|view| {
            view.name == replica.host || view.seen.as_ref().is_ok_and(|live| live.names.contains(&replica.host))
        });
        replica.host == view.name
            || live.names.contains(&replica.host)
            || same.contains(&replica.replica) && all_answer && !is_other
    }

    fn registered(&self, path: &str) -> &[Registered] {
        self.evidence.replicas.get(path).map(Vec::as_slice).unwrap_or_default()
    }

    /// The statements that make Keeper forget the machine before this one. The host is here and does not have
    /// the table, so nobody can come back to that replica.
    pub(super) fn forget(&self, host: usize, live: &Live, path: &str) -> Vec<String> {
        let gone = self.registered(path).iter().filter(|r| !live.no_database && !r.active);
        gone.filter(|r| self.is_heir(host, live, r)).map(|r| drop_replica(r, path)).collect()
    }

    /// Who still holds the place of this host in Keeper: a session outlives its machine for a while.
    pub(super) fn holder(&self, host: usize, live: &Live, path: &str) -> Option<&str> {
        let active = self.registered(path).iter().filter(|r| r.active);
        active.filter(|r| self.is_heir(host, live, r)).map(|r| r.host.as_str()).next()
    }

    pub(super) fn held(host: usize, item: &Item, holder: &str) -> Open {
        let why = format!(
            "the place of {item} in Keeper is still held by an open session of {holder}. It ends by itself soon after \
             the old machine has stopped"
        );
        Open { host, item: Some(item.clone()), why, busy: true }
    }

    /// Whether every machine of a shard is a new one, and what Keeper still has of a table is a list of replicas
    /// that nobody comes back for.
    fn is_lost(&self, host: usize, item: &Item, expect: &Expect, path: &str) -> bool {
        let of_shard = |other: &usize| self.views[*other].shard == self.views[host].shard;
        let is_new = |other: usize| {
            let Ok(live) = &self.views[other].seen else { return false };
            let before = |deed: &usize| matches!(self.lacks(other, &self.book.deeds[*deed]), Some(Lack::Before));
            let kept = live.dropped.iter().any(|d| d.item == *item) || is_detached(live, item);
            live.busy.is_none() && !live.items.contains_key(item) && !kept && expect.deeds.first().is_some_and(before)
        };
        let replicas = self.registered(path);
        !replicas.is_empty() && replicas.iter().all(|r| !r.active) && (0..self.views.len()).filter(of_shard).all(is_new)
    }

    /// Make room in Keeper for the tables that this host gets.
    pub(super) fn free_places(
        &self,
        host: usize,
        live: &Live,
        items: &BTreeMap<Item, Expect>,
        references: &BTreeMap<Item, Vec<usize>>,
        all: &mut BTreeMap<Item, Found>,
        outstanding: &mut Vec<Open>,
    ) {
        for (item, gap) in all.iter_mut().filter(|(_, gap)| gap.what == What::Missing && gap.repair) {
            // Then the old replica is still here.
            if is_detached(live, item) {
                continue;
            }
            let mut forget = Vec::new();
            for path in self.places(host, live, item, references).unwrap_or_default() {
                if let Some(holder) = self.holder(host, live, &path) {
                    outstanding.push(Self::held(host, item, holder));
                } else if items.get(item).is_some_and(|expect| self.is_lost(host, item, expect, &path)) {
                    let shard = self.views[host].shard;
                    gap.text = format!(
                        "{item} is missing on {}. Every host of its shard is a new one, so the rows of shard {shard} are \
                         lost, unless a machine outside of the cluster still has them",
                        self.views[host].label
                    );
                    // The others then find the first one there.
                    if self.views.iter().position(|view| view.shard == shard) == Some(host) {
                        gap.destroys = true;
                        forget.extend(self.registered(&path).iter().map(|r| drop_replica(r, &path)));
                    }
                } else {
                    forget.extend(self.forget(host, live, &path));
                }
            }
            if !forget.is_empty() {
                gap.acts.insert(0, Act::Here(forget));
            }
        }
    }
}

fn is_detached(live: &Live, item: &Item) -> bool {
    live.inventory.detached.iter().any(|key| Item::of(key).as_ref() == Some(item))
}

fn drop_replica(replica: &Registered, path: &str) -> String {
    format!("SYSTEM DROP REPLICA {} FROM ZKPATH {}", literal(&replica.replica), literal(path))
}

/// The path that a table has on another shard. `None` unless the same rule gives the path that is known.
fn on_shard(object: &Object, from: &str, to: &str) -> Option<String> {
    let rule = rule(&object.definition)?;
    let fill = |shard: &str| {
        let text = rule.replace("{uuid}", object.uuid.as_deref().unwrap_or_default());
        let text = text.replace("{database}", object.key.database.as_deref().unwrap_or_default());
        text.replace("{table}", &object.key.name).replace("{shard}", shard).trim_end_matches('/').to_owned()
    };
    (fill(from) == path(object)?.trim_end_matches('/')).then(|| fill(to))
}

/// The path in a definition, with its macros.
fn rule(definition: &str) -> Option<&str> {
    let mut tokens = Lexer::new(definition).filter(|token| token.is_significant());
    let text = |start, end| definition.get(start..end);
    tokens.find(|t| {
        let word = text(t.start, t.end).unwrap_or_default();
        t.kind == TokenKind::BareWord && word.starts_with("Replicated") && word.ends_with("MergeTree")
    })?;
    tokens.next().filter(|token| token.kind == TokenKind::Open)?;
    let first = tokens.next().filter(|token| token.kind == TokenKind::String)?;
    text(first.start + 1, first.end.checked_sub(1)?).filter(|path| !path.contains(['\\', '\'']))
}

#[cfg(test)]
mod tests {
    use super::rule;

    #[test]
    fn the_path_in_a_definition() {
        let of = |engine: &str| {
            let text =
                format!("CREATE TABLE d.`ReplicatedMergeTree` (`x` String DEFAULT '(') ENGINE = {engine} ORDER BY x");
            rule(&text).map(ToOwned::to_owned)
        };
        let path = "/t/{uuid}/{shard}";
        assert_eq!(of(&format!("ReplicatedSummingMergeTree('{path}', '{{replica}}', n)")).as_deref(), Some(path));
        assert_eq!(of("ReplicatedMergeTree"), None);
        assert_eq!(of("MergeTree"), None);
        assert_eq!(of("ReplicatedMergeTree('/it\\'s', 'r')"), None);
    }
}
