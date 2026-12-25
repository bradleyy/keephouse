//! Compares the hosts with the ledger and with each other, says why each differs, and what would put
//! it right. Nothing here asks or changes anything.
//!
//! What an object should look like is what the hosts have that missed no step of it. When those do not
//! agree and nobody knows who changed it, there is no telling which is right, and nothing is repaired.
//!
//! A repair gives a host what it lacks. It touches an object that is there only when the ledger explains
//! what the host has: it is as it was before a step that this host missed (`chain`). It never changes rows.
//! What a host has in Keeper is in `place`, and what no repair can bring is in `rest`.

mod chain;
mod place;
mod rest;

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::Error;
use keephouse_core::sql::ident;
use keephouse_core::text::brief;
use keephouse_schema::{Kind, Object, Plan, Secrets};
use keephouse_sql::split;

use self::chain::{Chain, Chains};
use super::book::{Book, CaughtUp, Deed, Expect, Item, Sort};
use super::host::{Evidence, Live, Pending, View, time};
use super::local;
use super::report::{Cause, Gap, Remedy, What};
use crate::action::{Action, Name, OWN_DATABASE, Thing};
use crate::cluster::Task;
use crate::facts::server_problem;
use crate::files::Set;

/// How far the clocks of Keeper and of the servers may be apart, in milliseconds.
const SKEW: i64 = 5000;

/// The end of the name under which keephouse-schema puts an old Distributed table aside.
pub(super) const ASIDE: &str = ".keephouse";

/// Something that puts one host right.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Fix {
    pub host: usize,
    pub item: Item,
    pub act: Act,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) enum Act {
    /// Statements for the host itself, in order.
    Here(Vec<String>),
    /// For a host that answers nothing yet. It takes this from the queue of ON CLUSTER.
    Queue(String),
    /// Drop it if it still is the one with this UUID.
    Drop { item: Item, uuid: String, statement: String },
    /// A step of a migration, if everything it works on is as it was for the others. The text of an ALTER may
    /// hold a secret, so only its name is shown.
    Step { deed: usize, sql: String, guards: Vec<Guard> },
    /// Make the table of the ledger.
    Ledger,
}

/// What a table has to be right before a step. `None` when that is not known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Guard {
    pub name: Name,
    pub uuid: Option<String>,
    /// Of its definition, as in the ledger.
    pub hash: Option<String>,
}

/// Something that keeps a host from being judged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Open {
    pub host: usize,
    /// `None` when it is about all that the host has.
    pub item: Option<Item>,
    pub why: String,
    /// The host answers and works on it, so this will end by itself.
    pub busy: bool,
}

/// What the repair that is going on did so far.
#[derive(Debug, Default)]
pub(super) struct SoFar {
    /// Tables that it made in the place of some that had been there.
    pub made: BTreeSet<(usize, Item)>,
    /// Tables that it changed.
    pub changed: BTreeSet<(usize, Item)>,
}

#[derive(Debug, Default)]
pub(super) struct Examined {
    pub gaps: Vec<Gap>,
    /// In the order in which they have to run.
    pub fixes: Vec<Fix>,
    pub outstanding: Vec<Open>,
    /// What the ledger does not say yet about hosts that missed something.
    pub caught_up: Vec<CaughtUp>,
    /// What differs somewhere, and the places in Keeper that may be taken.
    pub suspects: BTreeSet<Item>,
    pub paths: BTreeSet<String>,
}

impl Examined {
    /// Whether an object is missing that the host once had. One that it never had lost no rows.
    pub fn replaces(&self, label: &str, item: &Item) -> bool {
        let object = item.to_string();
        let mut gaps = self.gaps.iter().filter(|gap| gap.host == label && gap.object == object);
        gaps.any(|gap| gap.what == What::Missing && !matches!(gap.cause, Cause::Missed { .. }))
    }
}

pub(super) struct Examiner<'a> {
    pub book: &'a Book,
    pub views: &'a [View],
    pub evidence: &'a Evidence,
    pub set: &'a Set,
    pub so_far: &'a SoFar,
    /// The cluster's name. `None` for a single server.
    pub cluster: Option<&'a str>,
}

/// What is wrong with one object on one host.
struct Found {
    what: What,
    cause: Cause,
    /// Before the cause.
    text: String,
    /// The ledger allows to put it right.
    repair: bool,
    acts: Vec<Act>,
    destroys: bool,
    advice: Option<String>,
    /// The object that has its place.
    partner: Option<Item>,
    /// There is nothing left for keephouse-schema to find.
    settled: bool,
}

impl Found {
    fn new(what: What, cause: Cause, text: String) -> Self {
        Self {
            repair: what == What::Missing || matches!(cause, Cause::Missed { .. } | Cause::Replaced | Cause::Joined),
            what,
            cause,
            text,
            acts: Vec::new(),
            destroys: false,
            advice: None,
            partner: None,
            settled: false,
        }
    }

    fn leave(mut self, advice: impl Into<String>) -> Self {
        self.repair = false;
        self.advice = Some(advice.into());
        self
    }
}

/// Why a host lacks the effect of a step.
enum Lack {
    Away,
    Failed(String),
    /// It was not there yet, or not this machine.
    Before,
}

impl std::fmt::Debug for Act {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Here(statements) => write!(f, "Here({statements:?})"),
            Self::Queue(statement) => write!(f, "Queue({statement:?})"),
            Self::Drop { uuid, statement, .. } => write!(f, "Drop({uuid}, {statement:?})"),
            Self::Step { deed, .. } => write!(f, "Step({deed})"),
            Self::Ledger => f.write_str("Ledger"),
        }
    }
}

impl Act {
    pub fn shown(&self, book: &Book) -> Vec<String> {
        match self {
            Self::Here(statements) => statements.clone(),
            Self::Queue(statement) | Self::Drop { statement, .. } => vec![statement.clone()],
            Self::Step { deed, sql, .. } => match book.deeds.get(*deed) {
                Some(deed) if matches!(deed.action, Action::Alter { .. }) => {
                    vec![format!("{}: {}", deed.id, deed.title)]
                }
                _ => vec![sql.clone()],
            },
            Self::Ledger => vec!["create the ledger, keephouse.migrations".to_owned()],
        }
    }
}

fn quoted(name: &Name) -> String {
    match &name.database {
        Some(database) => format!("{}.{}", ident(database), ident(&name.name)),
        None => ident(&name.name),
    }
}

fn uuid(objects: Option<&Vec<Object>>) -> Option<&str> {
    objects?.first()?.uuid.as_deref()
}

fn same(a: &[Object], b: &[Object]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.key == b.key && a.normalized == b.normalized)
}

fn replicates(objects: &[Object]) -> bool {
    objects.iter().any(|o| o.table.as_ref().is_some_and(|t| t.replica.is_some()))
}

fn path(object: &Object) -> Option<&str> {
    Some(&object.table.as_ref()?.replica.as_ref()?.path)
}

fn is_aside(item: &Item) -> bool {
    item.name.name.ends_with(ASIDE)
}

pub(super) fn ledger() -> Item {
    Item::table(&Name { database: Some(OWN_DATABASE.into()), name: "migrations".into() })
}

impl<'a> Examiner<'a> {
    pub fn run(&self) -> Examined {
        let items = self.items();
        let references = self.references(&items);
        let mut examined = Examined::default();
        for (host, view) in self.views.iter().enumerate() {
            let live = match &view.seen {
                Ok(Live { busy: Some(why), .. }) => {
                    examined.outstanding.push(Open { host, item: None, why: why.clone(), busy: true });
                    continue;
                }
                Err(why) => {
                    examined.outstanding.push(Open { host, item: None, why: why.clone(), busy: false });
                    continue;
                }
                Ok(live) => live,
            };
            for (item, why) in live.waits.iter().filter(|(item, _)| items.contains_key(*item)) {
                let busy = !why.contains("read-only");
                examined.outstanding.push(Open { host, item: Some(item.clone()), why: why.clone(), busy });
                examined.suspects.insert(item.clone());
            }
            for pending in live.mutations.iter().filter(|pending| self.is_ours(host, pending, &items)) {
                let item = Some(pending.item.clone());
                examined.outstanding.push(Open { host, item, why: pending.why.clone(), busy: true });
            }
            let chains = self.chains(host, live, &items);
            let mut found = self.present(host, live, &items, &references, &chains);
            found.extend(self.absent(host, live, &items, &references, &chains));
            self.plan(host, live, &items, &references, &chains, &mut found);
            examined.paths.extend(self.taken_paths(host, live, &found, &references));
            examined.suspects.extend(found.keys().cloned());
            self.close(host, live, found, &items, &references, &mut examined);
            self.rows(host, live, &items, &mut examined.gaps);
            self.unseen(host, live, &items, &mut examined.gaps);
        }
        self.drifted(&items, &references, &mut examined);
        self.unmanaged(&items, &mut examined);
        // The table of the ledger is made on all hosts at once. Before that, all need the database, and its place
        // in Keeper.
        examined.fixes.sort_by_key(|fix| match &fix.act {
            Act::Queue(_) => 0,
            Act::Here(_) if fix.item == ledger() => 1,
            Act::Ledger => 2,
            _ => 3,
        });
        examined.gaps.sort_by_key(|gap| self.views.iter().position(|view| view.label == gap.host));
        self.caught_up(&items, &mut examined);
        examined
    }

    fn live(&self) -> impl Iterator<Item = (usize, &'a Live)> + use<'a> {
        let views = self.views;
        let live = views.iter().enumerate().filter_map(|(host, view)| Some((host, view.seen.as_ref().ok()?)));
        live.filter(|(_, live)| live.busy.is_none())
    }

    /// Whether a mutation comes from a migration or from this repair. Applications have some at work at any
    /// time, and those are not our business.
    fn is_ours(&self, host: usize, pending: &Pending, items: &BTreeMap<Item, Expect>) -> bool {
        let of_step = |deed: &Deed| {
            matches!(deed.action, Action::Alter { .. } | Action::Mutate { .. } | Action::Rework { .. })
                && deed.at <= pending.at + SKEW
                && (deed.open || pending.at <= deed.over + SKEW)
        };
        let Some(expect) = items.get(&pending.item) else { return false };
        expect.deeds.iter().any(|deed| of_step(&self.book.deeds[*deed]))
            || self.so_far.changed.contains(&(host, pending.item.clone()))
    }

    /// What the ledger names, and the databases that this needs.
    fn items(&self) -> BTreeMap<Item, Expect> {
        let mut items = self.book.items.clone();
        for (item, expect) in self.book.items.iter().filter(|(_, expect)| expect.present) {
            let Some(parent) = item.parent() else { continue };
            if !self.book.items.contains_key(&parent) {
                let of_database = items.entry(parent).or_insert(Expect { present: true, deeds: Vec::new() });
                of_database.deeds.extend(&expect.deeds);
                of_database.deeds.sort_unstable();
                of_database.deeds.dedup();
            }
        }
        // It goes with its database.
        let gone: BTreeSet<Item> = items.iter().filter(|(_, e)| !e.present).map(|(item, _)| item.clone()).collect();
        items.retain(|item, _| item.parent().is_none_or(|parent| !gone.contains(&parent)));
        items
    }

    /// The hosts that have each object as it should be.
    fn references(&self, items: &BTreeMap<Item, Expect>) -> BTreeMap<Item, Vec<usize>> {
        // A UUID with two names is on its way from one to the other, and then it counts which of the
        // two a host has. Otherwise tables may well have another one on each host.
        let mut names: BTreeMap<&str, BTreeSet<&Item>> = BTreeMap::new();
        for (item, id) in self.live().flat_map(|(_, live)| &live.items).map(|(item, o)| (item, uuid(Some(o)))) {
            names.entry(id.unwrap_or_default()).or_default().insert(item);
        }
        let moves = |id: &str| !id.is_empty() && names.get(id).is_some_and(|names| names.len() > 1);
        let mut references = BTreeMap::new();
        for (item, expect) in items.iter().filter(|(_, expect)| expect.present) {
            let mut have: Vec<(usize, &Vec<Object>)> =
                self.live().filter_map(|(host, live)| Some((host, live.items.get(item)?))).collect();
            let is_sure = |host: usize| self.may_be_old(host, item, expect).is_none();
            let sure: BTreeSet<Option<&str>> =
                have.iter().filter(|(host, _)| is_sure(*host)).map(|(_, objects)| uuid(Some(objects))).collect();
            have.retain(|(host, objects)| sure.is_empty() || sure.contains(&uuid(Some(objects))) || is_sure(*host));
            let by_uuid = have.iter().any(|(_, objects)| moves(uuid(Some(objects)).unwrap_or_default()));
            let mut groups: Vec<(&Vec<Object>, Vec<usize>)> = Vec::new();
            for (host, objects) in have {
                let is_same = |other: &Vec<Object>| {
                    same(objects, other) && (!by_uuid || uuid(Some(objects)) == uuid(Some(other)))
                };
                match groups.iter_mut().find(|(other, _)| is_same(other)) {
                    Some((_, hosts)) => hosts.push(host),
                    None => groups.push((objects, vec![host])),
                }
            }
            let mut groups: Vec<Vec<usize>> = groups.into_iter().map(|(_, hosts)| hosts).collect();
            if groups.len() > 1 {
                // Best are hosts that missed nothing. Next, those that caught up, and those that somebody filled
                // later.
                let was_away = |host: usize| {
                    let label = &self.views[host].label;
                    expect.deeds.iter().any(|deed| self.book.deeds[*deed].unchecked.contains(label))
                };
                let worth = |host: usize| match self.missed(host, expect) {
                    None if !was_away(host) => 3,
                    None => 2,
                    Some(Cause::Missed { .. }) => 0,
                    Some(_) => 1,
                };
                let best = |group: &Vec<usize>| group.iter().map(|host| worth(*host)).max().unwrap_or(0);
                let top = groups.iter().map(best).max().unwrap_or(0);
                groups.retain(|group| top > 0 && best(group) == top);
            }
            if groups.len() > 1 {
                groups.retain(|group| !group.iter().any(|host| self.by_hand(*host, item, expect).is_some()));
            }
            if let [group] = groups.as_slice() {
                references.insert(item.clone(), group.clone());
            }
        }
        references
    }

    /// The object as this host should have it. `itself` allows its own one, if that is as it should be.
    fn wanted(
        &self,
        host: usize,
        item: &Item,
        references: &BTreeMap<Item, Vec<usize>>,
        itself: bool,
    ) -> Option<(usize, Vec<Object>)> {
        let group = references.get(item)?;
        let near = |other: &&usize| self.views[**other].shard == self.views[host].shard;
        let own = group.iter().find(|other| itself && **other == host);
        let mut others = group.iter().filter(|other| **other != host);
        let peer = *own.or_else(|| others.clone().find(near)).or_else(|| others.next())?;
        Some((peer, self.views[peer].seen.as_ref().ok()?.items.get(item)?.clone()))
    }

    /// Whether this host never got the effect of a step.
    fn lacks(&self, host: usize, deed: &Deed) -> Option<Lack> {
        let label = &self.views[host].label;
        let live = self.views[host].seen.as_ref().ok()?;
        // Of the machine that is there now, a repair has written down what it has.
        let known = self.known(host, live);
        if known.is_some_and(|known| deed.seq <= known.through && !known.but.contains(&deed.seq)) {
            return None;
        }
        let away = deed.unchecked.contains(label);
        let took_part = || self.newness(host) == Cause::Replaced;
        let failed = || match deed.tasks.get(label) {
            Some(Task::Failed(code, text)) => Lack::Failed(server_problem(*code, text).message),
            _ => Lack::Away,
        };
        if self.cluster.is_some() && live.born.is_none_or(|born| born > deed.at + SKEW) {
            return Some(if away && !took_part() { Lack::Away } else { Lack::Before });
        }
        if away {
            return (deed.tasks.get(label) != Some(&Task::Finished)).then(failed);
        }
        (deed.unproved && is_as_before(deed, label, live)).then(failed)
    }

    /// The steps of an object that passed this host by, as a cause.
    fn missed(&self, host: usize, expect: &Expect) -> Option<Cause> {
        self.missed_of(host, expect.deeds.iter().copied())
    }

    fn missed_of(&self, host: usize, deeds: impl Iterator<Item = usize>) -> Option<Cause> {
        let mut steps = Vec::new();
        let mut error = None;
        for deed in deeds.map(|deed| &self.book.deeds[deed]) {
            match self.lacks(host, deed) {
                None => continue,
                Some(Lack::Before) => return Some(self.newness(host)),
                Some(Lack::Away) => {}
                Some(Lack::Failed(why)) => error = error.or(Some(why)),
            }
            steps.push(deed.id.clone());
        }
        (!steps.is_empty()).then_some(Cause::Missed { steps, error })
    }

    /// Whether a host without anything from an earlier time was ever here.
    fn newness(&self, host: usize) -> Cause {
        let label = &self.views[host].label;
        let took_part = self.book.deeds.iter().any(|deed| deed.before.iter().any(|b| b.host == *label));
        if took_part { Cause::Replaced } else { Cause::Joined }
    }

    /// Somebody changed it after the last step of a migration that this host has.
    fn by_hand(&self, host: usize, item: &Item, expect: &Expect) -> Option<Cause> {
        let hands = &self.evidence.hands;
        let hand = hands.get(&(host, item.clone())).or_else(|| hands.get(&(host, item.parent()?)))?;
        let deeds = expect.deeds.iter().map(|deed| &self.book.deeds[*deed]);
        let last = deeds.filter(|deed| self.lacks(host, deed).is_none()).map(|deed| deed.at).max();
        // The query log has whole seconds.
        if !hand.sure || last.is_some_and(|last| hand.at + 1000 <= last) {
            return None;
        }
        Some(Cause::ByHand { host: self.views[host].label.clone(), user: hand.user.clone(), at: time(hand.at) })
    }

    fn cause(&self, host: usize, item: &Item, expect: &Expect) -> Cause {
        self.by_hand(host, item, expect).or_else(|| self.missed(host, expect)).unwrap_or(Cause::Unknown)
    }

    /// Objects that should be here.
    fn present(
        &self,
        host: usize,
        live: &Live,
        items: &BTreeMap<Item, Expect>,
        references: &BTreeMap<Item, Vec<usize>>,
        chains: &Chains,
    ) -> BTreeMap<Item, Found> {
        let mut all = BTreeMap::new();
        for (item, expect) in items.iter().filter(|(_, expect)| expect.present) {
            let chain = chains.get(item);
            let waits = |item: &Item| live.waits.contains_key(item);
            // What goes to another name with a step is not here any more.
            let goes = chains.iter().any(|(to, chain)| chain.at == *item && to != item);
            let have = live.items.get(item).filter(|_| !goes);
            let itself = have.is_some() && chain.is_none_or(|chain| chain.at == *item);
            let Some((peer, wanted)) = self.wanted(host, item, references, itself) else {
                all.extend(self.nobody_knows(host, item, expect, have).map(|gap| (item.clone(), gap)));
                continue;
            };
            if waits(item) || chain.is_some_and(|chain| waits(&chain.at)) {
                continue;
            }
            let gap = match (chain.filter(|chain| chain.at != *item), have) {
                (Some(chain), _) => Some(self.moved(host, item, chain, live, chains, (&wanted, references))),
                (None, None) => Some(self.missing(host, item, expect, live, items, references, (peer, &wanted))),
                (None, Some(have)) => self.differs(host, item, expect, live, references, chain, have, (peer, &wanted)),
            };
            all.extend(gap.map(|gap| (item.clone(), gap)));
        }
        all
    }

    /// There is no host that shows how it should be.
    fn nobody_knows(&self, host: usize, item: &Item, expect: &Expect, have: Option<&Vec<Object>>) -> Option<Found> {
        let label = &self.views[host].label;
        let anybody = self.live().any(|(_, live)| live.items.contains_key(item));
        let is_open = expect.deeds.last().is_some_and(|deed| self.book.deeds[*deed].open);
        let cause = self.cause(host, item, expect);
        Some(match have {
            None if !anybody && is_open => return None,
            None => {
                let gap = Found::new(What::Missing, cause, format!("{item} is missing on {label}"));
                gap.leave(if anybody {
                    "The other hosts do not agree on what it is. Put that right first"
                } else {
                    "No host has it, so there is nothing to copy. If it was dropped on purpose, write a migration that \
                     drops it. Otherwise create it by hand"
                })
            }
            Some(_) => {
                let text = format!("{item} is not defined the same on every host, and {label} may be right or wrong");
                Found::new(What::Differs, cause, text)
                    .leave(format!("Compare SHOW CREATE {} on the hosts, and change the wrong ones", show(item)))
            }
        })
    }

    /// Another name has what should be here, and the ledger has the steps that bring it.
    fn moved(
        &self,
        host: usize,
        item: &Item,
        chain: &Chain,
        live: &Live,
        chains: &Chains,
        (wanted, references): (&[Object], &BTreeMap<Item, Vec<usize>>),
    ) -> Found {
        let cause = self.missed_of(host, chain.steps.iter().map(|way| way.deed)).unwrap_or(Cause::Unknown);
        let text = format!("{item} is still called {} on {}", chain.at, self.views[host].label);
        let mut gap = Found::new(What::Moved, cause, text);
        gap.partner = Some(chain.at.clone());
        self.replay(host, item, chain, live, (&wanted[0], references), &mut gap);
        // What a migration dropped may still have the name.
        let goes = |item: &Item| chains.iter().any(|(to, other)| other.at == *item && to != item);
        if let Some(have) = live.items.get(item).filter(|_| gap.repair && !goes(item)) {
            let id = uuid(Some(have)).unwrap_or_default();
            gap.acts.insert(0, drop_act(item, &have[0], id));
            gap.destroys |= holds_rows(have);
        }
        gap
    }

    #[expect(clippy::too_many_arguments, reason = "all of it is needed to find out why")]
    fn missing(
        &self,
        host: usize,
        item: &Item,
        expect: &Expect,
        live: &Live,
        items: &BTreeMap<Item, Expect>,
        references: &BTreeMap<Item, Vec<usize>>,
        (peer, wanted): (usize, &[Object]),
    ) -> Found {
        let label = &self.views[host].label;
        let id = wanted.first().and_then(|o| o.uuid.as_deref());
        let other = live.items.iter().find(|(_, objects)| id.is_some() && uuid(Some(objects)) == id);
        if let Some((other, _)) = other.filter(|(other, _)| *other != item) {
            let cause = self.by_hand(host, item, expect).or_else(|| self.by_hand(host, other, expect));
            let cause = cause.or_else(|| self.missed(host, expect)).unwrap_or(Cause::Unknown);
            let mut gap = Found::new(What::Moved, cause, format!("{item} is still called {other} on {label}"));
            gap.repair &= items.contains_key(other);
            gap.partner = Some(other.clone());
            return self.refuse_copy(host, peer, wanted, gap);
        }
        let mut gap =
            Found::new(What::Missing, self.cause(host, item, expect), format!("{item} is missing on {label}"));
        let trail = self.book.trail(item, expect);
        if let Some((old, deed)) = self.waits_for_rename(host, live, &trail, references) {
            return gap.leave(format!(
                "The host missed {}, and it still has {old}, which may be what should be called {item} now. It is not as \
                 it was before that step, or nobody can tell. Look at it, and if it is right, run that step there by \
                 hand",
                self.place_of(deed)
            ));
        }
        if let Some(advice) = self.just_dropped(live, item, wanted) {
            return gap.leave(advice);
        }
        let rows = |live: &Live| live.get(item)?.table.as_ref()?.rows;
        let fullest = self.live().filter_map(|(other, live)| Some((rows(live)?, other))).max();
        if let Some((most, other)) = fullest.filter(|(most, _)| *most > 0)
            && wanted.first().is_some_and(Object::keeps_rows_to_itself)
        {
            let other = &self.views[other].label;
            gap.text = format!(
                "{item} is missing on {label}. It does not replicate, so a new one comes without its rows ({other} has \
                 {most} in its own)"
            );
        }
        self.refuse_copy(host, peer, wanted, gap)
    }

    #[expect(clippy::too_many_arguments, reason = "all of it is needed to find out why")]
    fn differs(
        &self,
        host: usize,
        item: &Item,
        expect: &Expect,
        live: &Live,
        references: &BTreeMap<Item, Vec<usize>>,
        chain: Option<&Chain>,
        have: &[Object],
        (peer, wanted): (usize, &[Object]),
    ) -> Option<Found> {
        let label = &self.views[host].label;
        let id = wanted.first().and_then(|o| o.uuid.as_deref());
        let mine = have.first().and_then(|o| o.uuid.as_deref());
        let is_owner = |other: &&Item| {
            let theirs = self.wanted(host, other, references, true);
            *other != item && theirs.is_some_and(|(_, theirs)| uuid(Some(&theirs)) == mine)
        };
        // With thousands of tables this takes long, so only when there is something to find.
        let is_other = mine.is_some() && mine != id;
        if let Some(owner) = references.keys().filter(|_| is_other).find(is_owner) {
            let text = format!("what is called {item} on {label} should be {owner}");
            let mut gap = Found::new(What::Moved, self.cause(host, item, expect), text);
            gap.partner = Some(owner.clone());
            return Some(gap);
        }
        if let Some(id) = mine.filter(|mine| Some(*mine) != id && self.was_dropped(host, mine)) {
            let cause = self.missed(host, expect).unwrap_or(Cause::Unknown);
            let text = format!("{item} on {label} is an old one that a migration dropped and made anew");
            let mut gap = Found::new(What::Differs, cause, text);
            gap.repair = true;
            gap.acts.push(drop_act(item, &have[0], id));
            gap.destroys = holds_rows(have);
            return Some(self.refuse_copy(host, peer, wanted, gap));
        }
        if let Some(deed) = self.may_be_old(host, item, expect).filter(|_| mine != id) {
            let cause = self.missed(host, expect).unwrap_or(Cause::Unknown);
            let text = format!("{item} on {label} is not the one that the other hosts have");
            return Some(Found::new(What::Differs, cause, text).leave(format!(
                "The host missed {}. What it has here may be an old one, and may have rows that nothing else has. If \
                 nobody needs it, run DROP {} SYNC there, and then `kh migrate repair`",
                self.place_of(deed),
                show(item)
            )));
        }
        if same(have, wanted) {
            return self.split(host, item, expect, have);
        }
        let mut gap = Found::new(
            What::Differs,
            self.cause(host, item, expect),
            format!("{item} on {label} is not defined as on the other hosts"),
        );
        let local = match (have, wanted) {
            ([have, ..], [want, ..]) if have.key.kind == Kind::Table && want.key.kind == Kind::Table => {
                local::changes(&have.normalized, &want.normalized)
            }
            _ => None,
        };
        let keeps_rows = holds_rows(have) && have.first().is_some_and(|o| o.engine.as_deref() != Some("Distributed"));
        // Without a hash that fits, only what is not lost with it may be made anew.
        gap.repair = chain.is_some() || ((local.is_some() || !keeps_rows) && self.is_untouched(host, item, expect));
        if gap.repair {
            let steps = chain.map(|chain| chain.steps.iter().map(|way| way.deed));
            gap.cause = steps.and_then(|steps| self.missed_of(host, steps)).or_else(|| self.missed(host, expect))?;
        } else if !matches!(gap.cause, Cause::ByHand { .. }) {
            if let Cause::Missed { steps, .. } = &gap.cause {
                let last = steps.last().map(ToString::to_string).unwrap_or_default();
                gap.text = format!("{}, and it is not as it was before {last} either", gap.text);
            }
            gap.cause = self.by_peer(host, item, expect, have).unwrap_or(Cause::Unknown);
        }
        if let Some(commands) = local {
            let table = quoted(&item.name);
            gap.acts.push(Act::Here(commands.iter().map(|c| format!("ALTER TABLE {table} {c}")).collect()));
            gap.settled = true;
        } else if let Some(chain) = chain.filter(|_| keeps_rows) {
            self.replay(host, item, chain, live, (&wanted[0], references), &mut gap);
        } else if keeps_rows && let Some(who) = self.brings(host, item, &have[0], references) {
            return Some(gap.leave(who));
        }
        Some(self.refuse_copy(host, peer, wanted, gap))
    }

    /// The change of a replicated table may have come from another replica.
    fn by_peer(&self, host: usize, item: &Item, expect: &Expect, have: &[Object]) -> Option<Cause> {
        if !replicates(have) {
            return None;
        }
        let mut peers = self.live().filter(|(other, live)| {
            self.views[*other].shard == self.views[host].shard
                && live.items.get(item).is_some_and(|theirs| same(theirs, have))
        });
        peers.find_map(|(other, _)| self.by_hand(other, item, expect))
    }

    /// A definition that cannot be taken over as it is.
    fn refuse_copy(&self, host: usize, peer: usize, wanted: &[Object], gap: Found) -> Found {
        if gap.settled {
            return gap;
        }
        let (label, from) = (&self.views[host].label, &self.views[peer].label);
        if wanted.iter().any(|o| o.hides_secret) {
            gap.leave(format!(
                "Its definition holds a password, which keephouse does not send from here. Create it on {label} by hand, \
                 as on {from}"
            ))
        } else if self.views[peer].shard != self.views[host].shard
            && replicates(wanted)
            && !wanted.iter().all(|o| o.definition.contains("{shard}"))
        {
            gap.leave(format!(
                "No other replica of its shard has it, and with the path it has on {from} the two shards would share \
                 their rows. Create it on {label} by hand"
            ))
        } else {
            gap
        }
    }

    /// Hosts of one shard whose tables are in different places in Keeper.
    fn split(&self, host: usize, item: &Item, expect: &Expect, have: &[Object]) -> Option<Found> {
        let mine = path(have.first()?)?;
        let shard = self.views[host].shard;
        let (peer, theirs) = self.live().find_map(|(other, live)| {
            let theirs = path(live.get(item)?).filter(|theirs| *theirs != mine)?;
            (other != host && self.views[other].shard == shard).then_some((other, theirs))
        })?;
        let cause = self.cause(host, item, expect);
        if cause == Cause::Unknown && self.cause(peer, item, expect) != Cause::Unknown {
            // It is the other one that was made anew.
            return None;
        }
        let (label, peer) = (&self.views[host].label, &self.views[peer].label);
        Some(Found {
            what: What::Split,
            cause,
            text: format!(
                "{item} on {label} and on {peer} do not replicate to each other. In Keeper one is at {mine} and the \
                 other at {theirs}"
            ),
            repair: false,
            acts: Vec::new(),
            destroys: false,
            advice: Some(format!(
                "Find out which of the two is wrong. Move the rows that only that one has to the other, run DROP TABLE \
                 {} SYNC there, and then `kh migrate repair`",
                quoted(&item.name)
            )),
            partner: None,
            settled: true,
        })
    }

    /// Objects that should be gone.
    fn absent(
        &self,
        host: usize,
        live: &Live,
        items: &BTreeMap<Item, Expect>,
        references: &BTreeMap<Item, Vec<usize>>,
        chains: &Chains,
    ) -> BTreeMap<Item, Found> {
        let mut all = BTreeMap::new();
        for (item, expect) in items.iter().filter(|(_, expect)| !expect.present) {
            let Some(have) = live.items.get(item) else { continue };
            // A run that goes on with this step will see to it.
            if expect.deeds.last().is_none_or(|deed| self.book.deeds[*deed].open) {
                continue;
            }
            let id = uuid(Some(have));
            let is_moved = |other: &Item| {
                id.is_some() && self.wanted(host, other, references, true).is_some_and(|(_, o)| uuid(Some(&o)) == id)
            };
            if chains.values().any(|chain| chain.at == *item) || references.keys().any(is_moved) {
                continue;
            }
            all.insert(item.clone(), self.left_over(host, item, expect, live, have));
        }
        all
    }

    fn left_over(&self, host: usize, item: &Item, expect: &Expect, live: &Live, have: &[Object]) -> Found {
        let label = &self.views[host].label;
        let missed = || self.missed(host, expect).unwrap_or(Cause::Unknown);
        let still =
            Found::new(What::LeftOver, missed(), format!("{item} is still on {label}, and a migration dropped it"));
        let id = have.first().and_then(|o| o.uuid.as_deref());
        if let Some(id) = id.filter(|id| self.was_dropped(host, id)) {
            let inside = |other: &&Item| item.sort == Sort::Database && other.parent().as_ref() == Some(item);
            let strange = live.items.keys().filter(inside).filter(|other| !self.book.items.contains_key(*other));
            let strange: Vec<String> = strange.map(ToString::to_string).collect();
            if !strange.is_empty() {
                return still.leave(format!(
                    "No migration made {}. Move that somewhere else, or drop the database by hand",
                    strange.join(", ")
                ));
            }
            let acts = vec![drop_act(item, &have[0], id)];
            let destroys = item.sort == Sort::Database || holds_rows(have);
            return Found { repair: true, acts, destroys, settled: true, ..still };
        }
        // A person who believes that it was dropped may delete the only copy of its rows.
        let trail = self.book.trail(item, expect);
        let way = self.replaced_by(host, &trail);
        if let Some(way) = way.filter(|way| self.made_apart(&trail, way.deed)) {
            let deed = &self.book.deeds[way.deed];
            let place = self.place_of(deed);
            if matches!(deed.action, Action::Drop { .. }) {
                return still.leave(format!(
                    "The host missed {place}. Each host made this table for itself, so nobody can prove that it is the one \
                     that was meant. If it is, run DROP {} SYNC there",
                    show(item)
                ));
            }
            let text = format!("{item} is still on {label}, and a migration gave it another name");
            return Found::new(What::LeftOver, missed(), text).leave(format!(
                "The host missed {place}. It may have the only copy of its rows, so do not drop it before you know where \
                 they are. Compare the hosts, and give it its new name by hand if it is the one"
            ));
        }
        let cause = self.by_hand(host, item, expect).unwrap_or(Cause::Unknown);
        let text = format!("{item} is on {label} again after a migration dropped it or gave it another name");
        Found::new(What::LeftOver, cause, text).leave(
            "It is not the one that the migration was about, so keephouse leaves it alone. If nobody needs it, drop it by \
             hand",
        )
    }

    /// Let keephouse-schema find the statements.
    fn plan(
        &self,
        host: usize,
        live: &Live,
        items: &BTreeMap<Item, Expect>,
        references: &BTreeMap<Item, Vec<usize>>,
        chains: &Chains,
        all: &mut BTreeMap<Item, Found>,
    ) {
        // What is settled already stays out of it on both sides, and so does what cannot be judged yet.
        let is_settled = |item: &Item| {
            all.get(item).is_some_and(|gap| gap.advice.is_some() || gap.settled) || live.waits.contains_key(item)
        };
        // What goes to another name, or goes for good, makes room for what is missing.
        let goes = |item: &Item| {
            chains.iter().any(|(to, chain)| chain.at == *item && to != item)
                || all.get(item).is_some_and(|gap| matches!(gap.acts.first(), Some(Act::Drop { .. })))
        };
        let (mut source, mut target) = (live.inventory.clone(), live.inventory.clone());
        "its peers".clone_into(&mut source.node);
        self.views[host].label.clone_into(&mut target.node);
        source.replica = None;
        source.detached.clear();
        source.objects.clear();
        for item in references.keys().filter(|item| !is_settled(item)) {
            let itself = live.items.contains_key(item) && !goes(item);
            let Some((peer, mut wanted)) = self.wanted(host, item, references, itself) else { continue };
            if self.views[peer].shard != self.views[host].shard {
                // The other shard's place in Keeper is another one, as it should be.
                for object in &mut wanted {
                    let have = live.items.get(item).into_iter().flatten().find(|o| o.key == object.key);
                    let replica = have.and_then(|o| o.table.as_ref()).and_then(|t| t.replica.clone());
                    if let (Some(table), Some(replica)) = (&mut object.table, replica) {
                        table.replica = Some(replica);
                    }
                }
            }
            source.objects.extend(wanted);
        }
        let partners: BTreeSet<&Item> = all.values().filter_map(|gap| gap.partner.as_ref()).collect();
        target.objects.retain(|object| {
            let Some(item) = Item::of(&object.key) else { return false };
            let base = item
                .name
                .name
                .strip_suffix(ASIDE)
                .map(|name| Item { name: Name { name: name.into(), ..item.name.clone() }, ..item.clone() });
            let known = items.contains_key(&item)
                || partners.contains(&item)
                || base.is_some_and(|base| items.contains_key(&base));
            known && !is_settled(&item) && !goes(&item)
        });
        source.objects.sort_by(|a, b| a.key.cmp(&b.key));
        let plan = match Plan::new(&source, &target, Secrets::Avoid) {
            Ok(plan) => plan,
            Err(error) => {
                let why = match error {
                    Error::Refused(refusals) => refusals.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "),
                    error => brief(error),
                };
                for gap in all.values_mut().filter(|gap| gap.repair) {
                    gap.repair = false;
                    gap.acts.clear();
                    gap.advice = Some(why.clone());
                }
                return;
            }
        };
        for step in plan.steps {
            let Some(mut item) = Item::of(&step.key) else { continue };
            if let Some(base) = item.name.name.strip_suffix(ASIDE).filter(|_| !items.contains_key(&item)) {
                item.name.name = base.to_owned();
            }
            let label = &self.views[host].label;
            if live.no_database && item.sort == Sort::Database {
                let Some((gap, create)) = all.get_mut(&item).zip(step.statements.first()) else { continue };
                if source.objects.iter().any(|o| o.key == step.key && o.engine.as_deref() == Some("Replicated")) {
                    gap.repair = false;
                    let name = ident(&item.name.name);
                    // The first step for a database is to create it.
                    gap.advice.get_or_insert_with(|| {
                        format!(
                            "Until {label} has this database, the user of this connection cannot log in there, and ON \
                             CLUSTER does not reach a host through a Replicated database that it lacks. So do this as \
                             another user. On another host of its shard, with the macros of {label}: SYSTEM DROP \
                             DATABASE REPLICA '<shard>|<replica>' FROM DATABASE {name}; SYSTEM DROP REPLICA \
                             '<replica>' FROM DATABASE {name}. Then on {label}: {create}"
                        )
                    });
                } else if let Some(statement) = self.on_cluster(create) {
                    gap.acts.push(Act::Queue(statement));
                }
                continue;
            }
            let gap = all.entry(item.clone()).or_insert_with(|| {
                let cause = self.cause(host, &item, items.get(&item).unwrap_or(&Expect::default()));
                Found { repair: true, ..Found::new(What::Differs, cause, format!("{item} on {label} is not complete")) }
            });
            gap.acts.push(Act::Here(step.statements));
        }
        for left in plan.left {
            let Some(gap) = Item::of(&left.key).and_then(|item| all.get_mut(&item)) else { continue };
            let fix = left.fix.map(|fix| format!(". {fix}")).unwrap_or_default();
            gap.advice = Some(if gap.repair {
                format!("{}{fix}", left.reason)
            } else {
                format!(
                    "keephouse leaves this alone. Compare SHOW CREATE TABLE {} on the hosts. Undo the change with ALTER \
                     TABLE, or write a migration that does it everywhere",
                    quoted(&Name { database: left.key.database, name: left.key.name })
                )
            });
            gap.repair = false;
        }
        let by_hand: BTreeSet<Item> = all
            .iter()
            .filter(|(item, gap)| item.sort == Sort::Database && gap.what == What::Missing && gap.advice.is_some())
            .map(|(item, _)| item.clone())
            .collect();
        for (_, gap) in all.iter_mut().filter(|(item, _)| item.parent().is_some_and(|p| by_hand.contains(&p))) {
            gap.repair = false;
            gap.acts.clear();
            gap.advice = Some("Its database has to be there first".to_owned());
        }
    }

    fn on_cluster(&self, sql: &str) -> Option<String> {
        let sql = sql.replacen("CREATE DATABASE ", "CREATE DATABASE IF NOT EXISTS ", 1);
        split(&sql).ok()?.first()?.with_on_cluster(self.cluster?).ok()
    }

    /// Put what was found into words, and what repairs it into order.
    fn close(
        &self,
        host: usize,
        live: &Live,
        mut all: BTreeMap<Item, Found>,
        items: &BTreeMap<Item, Expect>,
        references: &BTreeMap<Item, Vec<usize>>,
        examined: &mut Examined,
    ) {
        let label = self.views[host].label.clone();
        self.free_places(host, live, items, references, &mut all, &mut examined.outstanding);
        // An EXCHANGE is a step of two tables and runs once.
        let mut taken: BTreeSet<usize> = BTreeSet::new();
        for gap in all.values_mut() {
            gap.acts.retain(|act| !matches!(act, Act::Step { deed, .. } if !taken.insert(*deed)));
        }
        // Two tables that change places need one statement.
        let done_by_other: Vec<Item> = all
            .iter()
            .filter(|(_, gap)| gap.what == What::Moved && gap.acts.is_empty() && gap.advice.is_none())
            .filter(|(_, gap)| gap.partner.as_ref().and_then(|p| all.get(p)).is_some_and(|p| !p.acts.is_empty()))
            .map(|(item, _)| item.clone())
            .collect();
        all.retain(|item, _| !done_by_other.contains(item));
        // Its tables come with it.
        let brought: BTreeMap<Item, Vec<Act>> = all
            .iter()
            .filter(|(item, gap)| item.sort == Sort::Database && gap.repair && !gap.acts.is_empty())
            .map(|(item, gap)| (item.clone(), gap.acts.clone()))
            .collect();

        // Steps run in the order of the ledger.
        let mut fixes: Vec<((u8, usize), Fix)> = Vec::new();
        if let Some(path) = self.ledger_path(host) {
            let forget = self.forget(host, live, &path);
            if let Some(holder) = self.holder(host, live, &path) {
                examined.outstanding.push(Self::held(host, &ledger(), holder));
            }
            let mut acts = Vec::new();
            if !forget.is_empty() {
                acts.push(Act::Here(forget));
            }
            acts.push(Act::Ledger);
            let object = ledger().to_string();
            let message = format!("{object}, the ledger, is missing on {label}: {}", self.newness(host));
            let remedy = Remedy::Repair { statements: self.shown(&acts), destroys: false };
            examined.gaps.push(Gap {
                host: label.clone(),
                object: object.clone(),
                what: What::Missing,
                cause: self.newness(host),
                message,
                remedy,
            });
            fixes.extend(acts.into_iter().map(|act| ((1, 0), Fix { host, item: ledger(), act })));
        }
        for (item, gap) in all {
            let object = item.to_string();
            let brings = item.parent().and_then(|parent| brought.get(&parent));
            let statements =
                self.shown(if gap.acts.is_empty() { brings.map(Vec::as_slice).unwrap_or_default() } else { &gap.acts });
            let remedy = if gap.repair && !statements.is_empty() {
                Remedy::Repair { statements, destroys: gap.destroys }
            } else if let Some(advice) = gap.advice {
                Remedy::Person { advice }
            } else if statements.is_empty() {
                Remedy::Person { advice: format!("Compare SHOW CREATE {} on the hosts", show(&item)) }
            } else {
                let of = |act: &Act| match act {
                    Act::Step { deed, .. } => vec![self.place_of(&self.book.deeds[*deed])],
                    act => act.shown(self.book),
                };
                let statements: Vec<String> = gap.acts.iter().flat_map(of).collect();
                let advice = format!(
                    "keephouse leaves this alone. To make it like the others, run this on {label}: {}. To keep it, \
                     write a migration that does it everywhere",
                    statements.join("; ")
                );
                Remedy::Person { advice }
            };
            if matches!(remedy, Remedy::Repair { .. }) {
                for act in gap.acts {
                    let rank = match (&act, gap.what) {
                        // Before that the host answers nothing.
                        (Act::Queue(_), _) => (0, 0),
                        (Act::Ledger, _) => (1, 0),
                        (Act::Here(_), What::Missing) if item.sort != Sort::Table => (2, 0),
                        // An old one makes room, and what a view reads from may go only after the view.
                        (Act::Drop { .. }, What::Differs | What::Moved) => (3, 0),
                        // What is made anew may need the columns and the names that these give.
                        (Act::Step { deed, .. }, _) => (4, *deed),
                        (Act::Here(_), What::Missing | What::Moved) => (5, 0),
                        (Act::Here(_), _) => (6, 0),
                        (Act::Drop { .. }, _) => (7, 0),
                    };
                    fixes.push((rank, Fix { host, item: item.clone(), act }));
                }
            }
            let message = format!("{}: {}", gap.text, gap.cause);
            examined.gaps.push(Gap { host: label.clone(), object, what: gap.what, cause: gap.cause, message, remedy });
        }
        fixes.sort_by_key(|(rank, _)| *rank);
        examined.fixes.extend(fixes.into_iter().map(|(_, fix)| fix));
    }

    fn shown(&self, acts: &[Act]) -> Vec<String> {
        acts.iter().flat_map(|act| act.shown(self.book)).collect()
    }
}

fn show(item: &Item) -> String {
    let kind = match item.sort {
        Sort::Database => "DATABASE",
        Sort::Function => "FUNCTION",
        Sort::Table => "TABLE",
    };
    format!("{kind} {}", quoted(&item.name))
}

fn holds_rows(objects: &[Object]) -> bool {
    objects.iter().any(|o| o.table.as_ref().is_some_and(|t| t.has_own_data))
}

fn drop_act(item: &Item, object: &Object, uuid: &str) -> Act {
    let kind = match object.key.kind {
        Kind::Database => "DATABASE",
        Kind::Dictionary => "DICTIONARY",
        Kind::View | Kind::MaterializedView => "VIEW",
        _ => "TABLE",
    };
    // With SYNC its name and its place in Keeper are free afterwards.
    let statement = format!("DROP {kind} {} SYNC", quoted(&item.name));
    Act::Drop { item: item.clone(), uuid: uuid.to_owned(), statement }
}

/// Whether this host still shows what it had when the statement was about to be sent.
fn is_as_before(deed: &Deed, label: &str, live: &Live) -> bool {
    let Some(before) = deed.before.iter().find(|b| b.host == label) else { return false };
    let had = |place: usize| before.objects[place].as_ref().map(|o| o.id.as_str()).filter(|id| !id.is_empty());
    let has = |thing: Thing, name: &Name| uuid(live.items.get(&Item::new(thing, name)));
    match &deed.action {
        Action::Create { thing, name, .. } => !live.items.contains_key(&Item::new(*thing, name)),
        Action::Replace { thing, name, .. } | Action::Drop { thing, name, .. } => {
            had(0).is_some() && has(*thing, name) == had(0)
        }
        Action::Rename { thing, from, .. } => had(0).is_some() && has(*thing, from) == had(0),
        Action::Exchange { first, second } => {
            had(0).is_some() && has(Thing::Table, first) == had(0) && has(Thing::Table, second) == had(1)
        }
        Action::Alter { table, .. } => {
            before.objects[0].as_ref().is_some_and(|o| live.hashes.get(&Item::table(table)) == Some(&o.definition))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
