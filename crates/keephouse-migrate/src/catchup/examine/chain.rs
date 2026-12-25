//! Finds out at which step of an object's history a host stands.
//!
//! The ledger has a hash of the definition that an object had before each step. The step whose hash a
//! host still shows is the first one that it lacks. What came before that it has, whatever the ledger
//! says about who was away: the queue or an earlier repair brought it.
//!
//! A host that came back got the steps after that, and so its definition is like none in the ledger. Then
//! it has to be certain that nothing else happened to it since (`gap_in`). When neither fits, somebody
//! changed the object, and no step can run there without risk.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::sql::literal;
use keephouse_schema::{Kind, Object};

use super::{Act, Examiner, Found, Guard, Item, Lack, Live, SKEW, Sort, path, quoted, replicates};
use crate::action::{Action, Change, Part, Rewrites, Thing};
use crate::catchup::book::{Deed, Expect, Way};
use crate::catchup::local;
use crate::facts;
use crate::files::{Migration, Step};
use crate::route::Route;

/// Where an object of one host stands.
#[derive(Debug, Clone)]
pub(super) struct Chain {
    /// What the host calls it.
    pub at: Item,
    /// The steps that the host lacks, in order.
    pub steps: Vec<Way>,
    /// Its UUID is that of the ledger. Without, its name and definition are all there is to go by.
    pub sure: bool,
    /// The hash of its definition now, if the host has some later steps already.
    pub ahead: Option<String>,
}

/// Steps that this host lacks, for all that it has under some name.
pub(super) type Chains = BTreeMap<Item, Chain>;

/// Whether something else has the name from this step on.
fn replaces(action: &Action) -> bool {
    match action {
        Action::Create { .. } | Action::Drop { .. } => true,
        Action::Replace { holds_data, .. } => *holds_data,
        _ => false,
    }
}

/// What a step does to rows, if it does.
fn work_on_rows(action: &Action) -> Option<&'static str> {
    match action {
        Action::Mutate { .. } => Some("changes rows"),
        Action::Rework { .. } => Some("writes the parts of the table again"),
        Action::Rebuild { .. } => Some("builds the table anew"),
        _ => None,
    }
}

impl Examiner<'_> {
    /// Find the place of everything that this host lacks steps of.
    pub(super) fn chains(&self, host: usize, live: &Live, items: &BTreeMap<Item, Expect>) -> Chains {
        let present = items.iter().filter(|(item, expect)| expect.present && item.sort == Sort::Table);
        let mut chains: Chains =
            present.filter_map(|(item, expect)| Some((item.clone(), self.chain(host, live, item, expect)?))).collect();
        // A name is free when nothing has it, or what has it goes away before. And one object cannot become two.
        let is_stuck = |chains: &Chains, item: &Item, chain: &Chain| {
            let goes = chains.iter().any(|(to, other)| other.at == *item && to != item);
            let occupant = live.items.get(item).filter(|_| chain.at != *item && !goes);
            let rival =
                chains.iter().any(|(to, other)| other.at == chain.at && to != item && (other.sure || !chain.sure));
            let alone = chain.steps.iter().any(|way| {
                matches!(self.book.deeds[way.deed].action, Action::Exchange { .. })
                    && !chains.iter().any(|(to, other)| to != item && other.steps.iter().any(|w| w.deed == way.deed))
            });
            rival
                || alone
                || occupant.is_some_and(|have| !super::uuid(Some(have)).is_some_and(|id| self.was_dropped(host, id)))
        };
        loop {
            let stuck: BTreeSet<Item> =
                chains.iter().filter(|(item, chain)| is_stuck(&chains, item, chain)).map(|(i, _)| i.clone()).collect();
            if stuck.is_empty() {
                return chains;
            }
            chains.retain(|item, _| !stuck.contains(item));
        }
    }

    fn chain(&self, host: usize, live: &Live, item: &Item, expect: &Expect) -> Option<Chain> {
        let trail = self.book.trail(item, expect);
        let Some((index, sure)) = self.matches(host, live, &trail).into_iter().next() else {
            return self.gap_in(host, live, item, expect, &trail);
        };
        Some(Chain { at: trail[index].name.clone(), steps: trail[index..].to_vec(), sure, ahead: None })
    }

    /// The steps at the end of a history that this host lacks and that found the object as it is here, from the
    /// last to the first. And whether the object is that one for certain.
    fn matches(&self, host: usize, live: &Live, trail: &[Way]) -> Vec<(usize, bool)> {
        let is_open = |(_, way): &(usize, &Way)| {
            let deed = &self.book.deeds[way.deed];
            self.lacks(host, deed).is_some() && !replaces(&deed.action)
        };
        let fits = |(index, way): (usize, &Way)| {
            let was = self.was(host, &self.book.deeds[way.deed], way.place)?;
            let object = live.get(&way.name)?;
            if live.hashes.get(&way.name) != Some(&was.definition) {
                return None;
            }
            Some((index, self.is_the_one(host, trail, way, object)?))
        };
        trail.iter().enumerate().rev().take_while(is_open).filter_map(fits).collect()
    }

    /// A host that missed something, came back, and got later steps. The ledger has what the table was on this
    /// very host before the first of those. The server knows when the definition changed last, which has to be
    /// with the last of them. If there were several, the query log has to show that nobody came in between.
    fn gap_in(&self, host: usize, live: &Live, item: &Item, expect: &Expect, trail: &[Way]) -> Option<Chain> {
        let deed = |way: &Way| &self.book.deeds[way.deed];
        // Whatever this repair did to it is not over, or did not work.
        if self.so_far.changed.contains(&(host, item.clone())) {
            return None;
        }
        let is_missed = |way: &Way| matches!(self.lacks(host, deed(way)), Some(Lack::Away | Lack::Failed(_)));
        let first = trail.iter().position(is_missed)?;
        let had: Vec<usize> = (first..trail.len()).filter(|index| !is_missed(&trail[*index])).collect();
        let (next, last) = (*had.first()?, *had.last()?);
        // A statement that has the old name in it cannot run any more.
        if trail[first..].iter().any(|w| w.name != *item || !matches!(deed(w).action, Action::Alter { .. })) {
            return None;
        }
        let object = live.get(item)?;
        let own = deed(&trail[next]).before.iter().find(|b| b.host == self.views[host].label)?;
        let own = own.objects[0].as_ref().filter(|own| Some(&own.id) == object.uuid.as_ref())?;
        let fits = |index: &usize| {
            let was = self.was(host, deed(&trail[*index]), Some(0));
            was.is_some_and(|was| was.definition == own.definition)
        };
        let start = (first..next).rev().find(fits)?;
        let is_quiet = *live.changed.get(item)? <= deed(&trail[last]).over + SKEW
            && (had.len() == 1 || self.is_untouched(host, item, expect));
        let steps = trail[start..].iter().filter(|way| is_missed(way)).cloned().collect();
        let ahead = live.hashes.get(item).filter(|_| is_quiet).cloned()?;
        Some(Chain { at: item.clone(), steps, sure: true, ahead: Some(ahead) })
    }

    /// Steps that this host may have or not: the definition is the same before and after them, so it does not
    /// tell, and they do more than to change that.
    pub(super) fn doubtful(&self, host: usize, live: &Live, items: &BTreeMap<Item, Expect>) -> BTreeSet<usize> {
        let known = self.known(host, live).map(|known| known.unseen.as_slice()).unwrap_or_default();
        let deeds = self.book.deeds.iter().enumerate();
        let mut doubtful: BTreeSet<usize> =
            deeds.filter(|(_, deed)| known.contains(&deed.seq)).map(|(index, _)| index).collect();
        for (item, expect) in items.iter().filter(|(item, expect)| expect.present && item.sort == Sort::Table) {
            let trail = self.book.trail(item, expect);
            let fits = self.matches(host, live, &trail);
            let Some((first, _)) = fits.last() else { continue };
            // The steps from the last match on will run, unless there is nothing left to do.
            let is_level = self.live().any(|(other, theirs)| {
                let lacks = trail[*first..].iter().any(|way| self.lacks(other, &self.book.deeds[way.deed]).is_some());
                !lacks && live.hashes.contains_key(item) && live.hashes.get(item) == theirs.hashes.get(item)
            });
            let until = if is_level { trail.len() } else { fits[0].0 };
            let changes_values = |way: &&Way| {
                let deed = &self.book.deeds[way.deed];
                let step = self.text(deed).map(|(_, step)| step.destroys || step.rewrites == Rewrites::Columns);
                let (alone, own) = match live.get(&way.name) {
                    Some(object) => (object.keeps_rows_to_itself(), replicates(std::slice::from_ref(object))),
                    None => (false, false),
                };
                matches!(deed.action, Action::Alter { .. })
                    && step.unwrap_or(true)
                    && (alone || own && self.passed_shard(host, deed))
            };
            doubtful.extend(trail[*first..until].iter().filter(changes_values).map(|way| way.deed));
        }
        doubtful
    }

    /// What an object was before a step, on this host if the ledger knows that, or else on the others if those
    /// were all alike.
    fn was<'b>(&self, host: usize, deed: &'b Deed, place: Option<usize>) -> Option<&'b facts::Object> {
        let place = place?;
        let label = &self.views[host].label;
        let own = deed.before.iter().find(|b| b.host == *label);
        if let Some(own) = own {
            return own.objects[place].as_ref();
        }
        let mut all = deed.before.iter().map(|b| b.objects[place].as_ref());
        let first = all.next()??;
        all.all(|other| other.is_some_and(|o| o.definition == first.definition)).then_some(first)
    }

    /// Whether this object is the one that a step was about: for certain, or as far as its name says. `None`
    /// when it is another one.
    fn is_the_one(&self, host: usize, trail: &[Way], way: &Way, object: &Object) -> Option<bool> {
        let (deed, place) = (&self.book.deeds[way.deed], way.place?);
        let uuid = object.uuid.as_deref()?;
        let id = |b: &facts::Before| b.objects[place].as_ref().map(|o| o.id.clone());
        if let Some(own) = deed.before.iter().find(|b| b.host == self.views[host].label) {
            return (id(own).as_deref() == Some(uuid)).then_some(true);
        }
        let ids: BTreeSet<Option<String>> = deed.before.iter().map(id).collect();
        if ids.len() == 1 && ids.contains(&Some(uuid.to_owned())) {
            return Some(true);
        }
        (ids.len() > 1 || self.made_apart(trail, way.deed)).then_some(false)
    }

    /// Whether each host made the object for itself, so that its UUID is another one on each.
    pub(super) fn made_apart(&self, trail: &[Way], until: usize) -> bool {
        let before = trail.iter().take_while(|way| way.deed < until).map(|way| &self.book.deeds[way.deed]);
        !before.fold(false, |shared, deed| match (&deed.action, &deed.route) {
            (Action::Create { .. } | Action::Replace { .. }, Some(route)) => !matches!(route, Route::Hosts { .. }),
            (Action::Drop { .. }, _) => false,
            // A CREATE that found its work done has no route, and says nothing about who did it.
            _ => shared,
        })
    }

    /// The text of a step, and the file it is in.
    fn text(&self, deed: &Deed) -> Option<(&Migration, &Step)> {
        let migration = self.set.find(&deed.id.migration)?;
        let step = migration.steps(deed.id.direction).get(deed.id.step.checked_sub(1)?)?;
        (step.fingerprint == deed.fingerprint).then_some((migration, step))
    }

    /// Where a person finds the statement of a step. It may hold a secret, so it is not repeated.
    pub(super) fn place_of(&self, deed: &Deed) -> String {
        match self.text(deed) {
            Some((migration, step)) => {
                let file = migration.file.file_name().unwrap_or(migration.file.as_os_str()).to_string_lossy();
                format!("{}, line {} of {file}: {}", deed.id, step.line, deed.title)
            }
            None => format!("{}: {}", deed.id, deed.title),
        }
    }

    /// Give the host the steps that it lacks, one after the other, or say why that cannot be.
    pub(super) fn replay(
        &self,
        host: usize,
        item: &Item,
        chain: &Chain,
        live: &Live,
        (wanted, references): (&Object, &BTreeMap<Item, Vec<usize>>),
        gap: &mut Found,
    ) {
        let Some(object) = live.get(&chain.at) else { return };
        let mut refuse = |advice: String| {
            gap.repair = false;
            gap.acts.clear();
            gap.advice = Some(advice);
        };
        let keeps_rows = object.key.kind == Kind::Table
            && object.table.as_ref().is_some_and(|t| t.has_own_data)
            && object.engine.as_deref() != Some("Distributed");
        let kind = if object.key.kind == Kind::Dictionary { "DICTIONARY" } else { "TABLE" };
        let own = replicates(std::slice::from_ref(object));
        let mut added: Vec<&String> = Vec::new();
        let mut from_others = None;
        let mut acts = Vec::new();
        let mut destroys = false;
        for way in &chain.steps {
            let deed = &self.book.deeds[way.deed];
            let was = self.was(host, deed, way.place);
            let mut guards = vec![Guard {
                name: way.name.name.clone(),
                uuid: object.uuid.clone(),
                hash: match &chain.ahead {
                    Some(now) => acts.is_empty().then(|| now.clone()),
                    None => was.map(|o| o.definition.clone()),
                },
            }];
            let sql = match &deed.action {
                Action::Rename { thing: Thing::Table, from, to } => {
                    format!("RENAME {kind} {} TO {}", quoted(from), quoted(to))
                }
                Action::Exchange { first, second } if chain.sure => {
                    let other = way.place.map(|place| 1 - place);
                    guards.push(Guard {
                        name: if other == Some(0) { first.clone() } else { second.clone() },
                        uuid: self.was(host, deed, other).map(|o| o.id.clone()),
                        hash: None,
                    });
                    let kind = if kind == "TABLE" { "TABLES" } else { "DICTIONARIES" };
                    format!("EXCHANGE {kind} {} AND {}", quoted(first), quoted(second))
                }
                // Whatever keeps no rows gets a new definition afterwards.
                Action::Alter { .. } | Action::Replace { .. } if !keeps_rows => continue,
                Action::Alter { every_host, changes, .. } => {
                    if own
                        && !every_host
                        && let Some(who) = self.brings(host, item, object, references)
                    {
                        from_others = Some(who);
                        continue;
                    }
                    let Some((_, step)) = self.text(deed) else {
                        return refuse(format!("The file of {} is not here, so its statement is not known", deed.id));
                    };
                    if was.is_none() {
                        return refuse(format!(
                            "The ledger does not say what it was like before {}. If {} lacks that, run the statement \
                             there by hand",
                            self.place_of(deed),
                            self.views[host].label
                        ));
                    }
                    // A narrower type cuts values off.
                    destroys |= step.destroys || step.rewrites == Rewrites::Columns;
                    added.extend(changes.iter().filter_map(|change| match change {
                        Change::Add { part: Part::Column, name, .. } => Some(name),
                        _ => None,
                    }));
                    step.sql.clone()
                }
                action => {
                    let Some(work) = work_on_rows(action) else {
                        return refuse(format!(
                            "It missed {}, and nobody can tell from here which table is which. Compare the hosts, and \
                             run that there by hand if it is right",
                            self.place_of(deed)
                        ));
                    };
                    if own && !self.passed_shard(host, deed) {
                        continue;
                    }
                    // It may have read a column that a later step drops.
                    return refuse(format!(
                        "It missed {} too, which {work}, and keephouse does not run that again. Run the steps that it \
                         missed there by hand, one after the other",
                        deed.id
                    ));
                }
            };
            acts.push(Act::Step { deed: way.deed, sql, guards });
        }
        // The host has later columns already, so a new one goes to the end if nobody says otherwise.
        let places = if chain.ahead.is_some() { local::places(&wanted.normalized, &added) } else { Vec::new() };
        if !places.is_empty() {
            let table = quoted(&item.name);
            acts.push(Act::Here(places.iter().map(|place| format!("ALTER TABLE {table} {place}")).collect()));
        }
        let trail = self.book.items.get(item).map(|expect| self.book.trail(item, expect)).unwrap_or_default();
        let mut earlier = trail.iter().map(|way| &self.book.deeds[way.deed]).filter(|deed| {
            work_on_rows(&deed.action).is_some()
                && self.lacks(host, deed).is_some()
                && (!own || self.passed_shard(host, deed))
        });
        if let Some(deed) = earlier.next_back().filter(|_| destroys) {
            let work = work_on_rows(&deed.action).unwrap_or_default();
            return refuse(format!(
                "It may lack {}, which {work}, and the steps after that delete what this may need. Run the steps that \
                 it missed there by hand, one after the other",
                deed.id
            ));
        }
        if let Some(who) = from_others.filter(|_| acts.is_empty()) {
            return refuse(who);
        }
        // Of what keeps no rows, only the name is done here.
        gap.settled = !acts.is_empty();
        gap.acts = acts;
        gap.destroys = destroys;
    }

    /// Who brings an ALTER of a replicated table to this host, unless it is the one to run it for its shard.
    pub(super) fn brings(
        &self,
        host: usize,
        item: &Item,
        object: &Object,
        references: &BTreeMap<Item, Vec<usize>>,
    ) -> Option<String> {
        let mine = path(object)?;
        let label = &self.views[host].label;
        let group = references.get(item).map(Vec::as_slice).unwrap_or_default();
        let has_it = |(other, live): &(usize, &Live)| {
            self.views[*other].shard == self.views[host].shard
                && live.items.values().flatten().any(|theirs| path(theirs) == Some(mine))
        };
        let of_shard: Vec<usize> = self.live().filter(has_it).map(|(other, _)| other).collect();
        if of_shard.iter().any(|other| *other != host && group.contains(other)) {
            return Some(format!(
                "Another replica of its shard has the change, so it should come by itself. Look at \
                 system.replication_queue on {label}"
            ));
        }
        let first = of_shard.first().filter(|first| **first != host)?;
        Some(format!("It comes from {} once that one is put right", self.views[*first].label))
    }

    /// The step that this host missed and that put something else under this name than what a step before had
    /// put there. What the host has may then be the old one, even if that looks the same.
    pub(super) fn may_be_old(&self, host: usize, item: &Item, expect: &Expect) -> Option<&Deed> {
        let trail = self.book.trail(item, expect);
        let first = self.replaced_by(host, &trail).filter(|_| !self.made_apart(&trail, usize::MAX))?.deed;
        let gives = |deed: &Deed| match &deed.action {
            Action::Create { thing, name, .. } | Action::Replace { thing, name, .. } => {
                Item::new(*thing, name) == *item
            }
            Action::Rename { thing, to, .. } => Item::new(*thing, to) == *item,
            Action::Exchange { first, second } => [first, second].into_iter().any(|name| Item::table(name) == *item),
            _ => false,
        };
        self.book.deeds[..first].iter().any(gives).then(|| &self.book.deeds[first])
    }

    /// The first step of those that the host missed that put something else in the place of what was there, or
    /// took it away.
    pub(super) fn replaced_by<'t>(&self, host: usize, trail: &'t [Way]) -> Option<&'t Way> {
        let is_missed =
            |way: &&Way| matches!(self.lacks(host, &self.book.deeds[way.deed]), Some(Lack::Away | Lack::Failed(_)));
        let lacking = trail.iter().rev().take_while(is_missed);
        let changes = |way: &&Way| {
            let action = &self.book.deeds[way.deed].action;
            replaces(action) || matches!(action, Action::Rename { .. } | Action::Exchange { .. })
        };
        lacking.filter(changes).last()
    }

    /// A table that still has the name from before a RENAME that this host missed. It may hold the only copy of
    /// its rows, so nothing may be made in its place.
    pub(super) fn waits_for_rename(
        &self,
        host: usize,
        live: &Live,
        trail: &[Way],
        references: &BTreeMap<Item, Vec<usize>>,
    ) -> Option<(Item, &Deed)> {
        for way in trail.iter().rev() {
            let deed = &self.book.deeds[way.deed];
            self.lacks(host, deed)?;
            if replaces(&deed.action) {
                return None;
            }
            if !matches!(deed.action, Action::Rename { .. } | Action::Exchange { .. }) {
                continue;
            }
            let Some(old) = live.items.get(&way.name) else { continue };
            // The name may have a new owner, which is the same on the other hosts.
            let owner = self.wanted(host, &way.name, references, false).map(|(_, objects)| objects);
            if owner.is_none_or(|owner| super::uuid(Some(&owner)) != super::uuid(Some(old))) {
                return Some((way.name.clone(), deed));
            }
        }
        None
    }

    /// Whether the ledger has a DROP for this very object, and the host missed it.
    pub(super) fn was_dropped(&self, host: usize, uuid: &str) -> bool {
        self.book.deeds.iter().any(|deed| {
            let ends = matches!(deed.action, Action::Drop { .. } | Action::Replace { holds_data: true, .. });
            ends && deed.before.iter().any(|b| b.objects[0].as_ref().is_some_and(|o| o.id == uuid))
                && matches!(self.lacks(host, deed), Some(Lack::Away | Lack::Failed(_)))
        })
    }

    /// Whether nobody touched an object of this host by hand since it missed its first step. The query log has
    /// to go back that far. This is for objects without rows of their own, and for what no hash can show: a
    /// table that replicates may have got some changes from the others and still lack those of its own.
    pub(super) fn is_untouched(&self, host: usize, item: &Item, expect: &Expect) -> bool {
        let mut first = None;
        for deed in expect.deeds.iter().map(|deed| &self.book.deeds[*deed]) {
            match self.lacks(host, deed) {
                None => {}
                Some(Lack::Before) => return false,
                Some(_) => first = Some(first.map_or(deed.at, |at: i64| at.min(deed.at))),
            }
        }
        let hands = &self.evidence.hands;
        let by_hand = hands.contains_key(&(host, item.clone()))
            || item.parent().is_some_and(|parent| hands.contains_key(&(host, parent)));
        let reach = self.evidence.reach.get(&host);
        !by_hand && first.zip(reach).is_some_and(|(first, reach)| *reach <= first)
    }

    /// `UNDROP TABLE` for a table that was dropped a moment ago, or when it is gone for good.
    pub(super) fn just_dropped(&self, live: &Live, item: &Item, wanted: &[Object]) -> Option<String> {
        let holds = |object: &&Object| object.table.as_ref().is_some_and(|t| t.has_own_data);
        let by_uuid = |object: &Object| live.dropped.iter().find(|d| object.uuid.as_ref() == Some(&d.uuid));
        // One that a migration dropped is another matter.
        let by_step = |uuid: &str| {
            let deeds = self.book.deeds.iter().filter(|deed| matches!(deed.action, Action::Drop { .. }));
            deeds.flat_map(|deed| &deed.before).any(|b| b.objects[0].as_ref().is_some_and(|o| o.id == uuid))
        };
        let object = wanted.iter().find(holds)?;
        let by_name = live.dropped.iter().filter(|d| d.item == *item && !by_step(&d.uuid)).max_by_key(|d| d.until);
        let dropped = by_uuid(object).or(by_name)?;
        let until = super::time(dropped.until);
        Some(if object.key.kind == Kind::Table {
            format!(
                "It was dropped a moment ago, and until {until} ClickHouse still has it with its rows. To get it back: \
                 UNDROP TABLE {} UUID {}. If it may go, wait until then, and `kh migrate repair` makes a new one",
                quoted(&dropped.item.name),
                literal(&dropped.uuid)
            )
        } else {
            format!(
                "It was dropped a moment ago, and until {until} ClickHouse still has its rows, so there is no room for \
                 a new one. Run this again after that"
            )
        })
    }
}
