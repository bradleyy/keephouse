//! What no repair can bring, because it would change rows, cannot be seen or is nobody's order. And what the
//! ledger should remember of a host that caught up.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_schema::Object;

use super::{Cause, Examined, Examiner, Gap, Item, Lack, Live, Remedy, SKEW, Sort, What, is_aside, same};
use crate::action::{Action, Change, Name, Part, Reach};
use crate::catchup::book::{CaughtUp, Deed, Expect};
use crate::facts::{Facts, is_so, part_name};

impl Examiner<'_> {
    /// Tables that a repair made, or a new machine got, without the rows that others have.
    pub(super) fn rows(&self, host: usize, live: &Live, items: &BTreeMap<Item, Expect>, gaps: &mut Vec<Gap>) {
        let label = &self.views[host].label;
        let known = self.known(host, live).map(|known| known.empty.as_slice()).unwrap_or_default();
        for (item, expect) in items.iter().filter(|(_, expect)| expect.present) {
            let Some(object) = live.get(item).filter(|o| o.keeps_rows_to_itself()) else { continue };
            // Tables that do not replicate may well differ. Only of these is it known that they lost something.
            let missed = self.missed(host, expect).filter(|cause| matches!(cause, Cause::Replaced | Cause::Joined));
            let is_made = known.contains(&item.name) || self.so_far.made.contains(&(host, item.clone()));
            let (cause, why) = match missed {
                Some(cause) => (cause.clone(), cause.to_string()),
                None if is_made => (Cause::Unknown, "a repair had to make it anew".to_owned()),
                None => continue,
            };
            let rows = |o: &Object| o.table.as_ref().and_then(|t| t.rows).unwrap_or(0);
            let fullest = self.live().filter_map(|(other, live)| Some((rows(live.get(item)?), other))).max();
            let Some((most, other)) = fullest.filter(|(most, _)| rows(object) == 0 && *most > 0) else { continue };
            let other = &self.views[other].label;
            gaps.push(Gap {
                host: label.clone(),
                object: item.to_string(),
                what: What::Rows,
                message: format!(
                    "{item} does not replicate. It is empty on {label} and has {most} rows on {other}: {why}"
                ),
                cause,
                remedy: Remedy::Person {
                    advice:
                        "keephouse never runs a step that changes rows a second time. If this host needs the rows, \
                             copy them"
                            .into(),
                },
            });
        }
    }

    /// No replica of its shard has the step, so none can hand it on.
    pub(super) fn passed_shard(&self, host: usize, deed: &Deed) -> bool {
        let of_shard = self.views.iter().enumerate().filter(|(_, view)| view.shard == self.views[host].shard);
        let mut lacking = of_shard.map(|(other, view)| match view.seen {
            Ok(_) => self.lacks(other, deed).is_some(),
            Err(_) => deed.unchecked.contains(&view.label),
        });
        lacking.all(|lacks| lacks)
    }

    /// Whether a host may lack something that this step did and that nobody can see.
    fn is_unseen(&self, host: usize, live: &Live, deed: &Deed, lack: &Lack) -> bool {
        match &deed.action {
            Action::Run { reach: Reach::Host, .. } => true,
            // The rows of a new machine came from a replica that has it, or are not there.
            Action::Run { table: Some(table), reach: Reach::Table | Reach::Parts, .. }
            | Action::Mutate { table }
            | Action::Rework { table, .. } => {
                let table = live.get(&Item::table(table));
                let alone = table.is_some_and(Object::keeps_rows_to_itself);
                table.is_some() && !matches!(lack, Lack::Before) && (alone || self.passed_shard(host, deed))
            }
            _ => false,
        }
    }

    pub(super) fn unseen(&self, host: usize, live: &Live, items: &BTreeMap<Item, Expect>, gaps: &mut Vec<Gap>) {
        let label = &self.views[host].label;
        let doubtful = self.doubtful(host, live, items);
        let mut lacking: BTreeMap<(&str, usize), (&Deed, Lack)> = BTreeMap::new();
        for (index, deed) in self.book.deeds.iter().enumerate() {
            let Some(lack) = self.lacks(host, deed) else { continue };
            if doubtful.contains(&index) {
                lacking.insert((&deed.title, index), (deed, lack));
            } else if self.is_unseen(host, live, deed, &lack) {
                // Of the same statement, the last one counts.
                lacking.insert((&deed.title, 0), (deed, lack));
            }
        }
        for ((title, _), (deed, lack)) in lacking {
            let cause = match lack {
                Lack::Before => self.newness(host),
                Lack::Away => Cause::Missed { steps: vec![deed.id.clone()], error: None },
                Lack::Failed(why) => Cause::Missed { steps: vec![deed.id.clone()], error: Some(why) },
            };
            gaps.push(Gap {
                host: label.clone(),
                object: deed.id.to_string(),
                what: What::Unseen,
                message: format!("nobody can see whether {label} has the effect of `{title}`: {cause}"),
                cause,
                remedy: Remedy::Person { advice: format!("If it does not, run that step on {label} by hand") },
            });
        }
    }

    /// Changes by hand that reached every host, so that there is no difference to see.
    pub(super) fn drifted(
        &self,
        items: &BTreeMap<Item, Expect>,
        references: &BTreeMap<Item, Vec<usize>>,
        examined: &mut Examined,
    ) {
        let is_open = |deed: &usize| self.book.deeds[*deed].open || self.book.deeds[*deed].unproved;
        let settled = items.iter().filter(|(item, expect)| {
            expect.present && item.sort == Sort::Table && !expect.deeds.is_empty() && !expect.deeds.iter().any(is_open)
        });
        for (item, expect) in settled {
            let label = |host: usize| &self.views[host].label;
            let is_known = examined.gaps.iter().any(|gap| gap.object == item.to_string())
                || examined.outstanding.iter().any(|open| open.item.as_ref() == Some(item));
            if is_known {
                continue;
            }
            let last = expect.deeds.iter().map(|deed| self.book.deeds[*deed].over).max().unwrap_or(0);
            let have: Vec<(usize, &Live)> = self.live().filter(|(_, live)| live.items.contains_key(item)).collect();
            // Two tables that changed places on one host have one gap for both.
            let alike = references.get(item).map(Vec::as_slice).unwrap_or_default();
            if have.iter().any(|(host, _)| !alike.contains(host)) {
                continue;
            }
            let hand = |host: usize| {
                let hand = self.evidence.hands.get(&(host, item.clone())).filter(|hand| hand.sure)?;
                (hand.at > last).then(|| self.by_hand(host, item, expect))?
            };
            let since = |live: &Live| live.changed.get(item).is_none_or(|at| *at > last + SKEW);
            // What one host has unchanged since the last step is what the migrations gave to all.
            let all_changed = have.iter().all(|(_, live)| since(live));
            let parts = self.parts(item, expect);
            for (host, live) in &have {
                let shape = live.parts.get(item).map(|parts| Facts { parts: parts.clone(), ..Facts::default() });
                let odd = shape.and_then(|shape| parts.iter().find(|(_, (change, _))| !is_so(change, &shape)));
                let text = match odd {
                    Some(((part, name), (change, deed))) => {
                        let is_added = matches!(change, Change::Add { .. });
                        let (now, did) = if is_added { ("lacks", "added") } else { ("has", "removed") };
                        let id = &self.book.deeds[*deed].id;
                        format!("{item} {now} the {} that {id} {did}, on {}", part_name(*part, name), label(*host))
                    }
                    None if all_changed && hand(*host).is_some() => {
                        format!("{item} was changed after the last migration, on {}", label(*host))
                    }
                    None => continue,
                };
                let elsewhere = || have.iter().find_map(|(other, _)| hand(*other));
                let cause = hand(*host).or_else(elsewhere).unwrap_or(Cause::Unknown);
                examined.gaps.push(Gap {
                    host: label(*host).clone(),
                    object: item.to_string(),
                    what: What::Drifted,
                    message: format!("{text}. Every host has it so: {cause}"),
                    cause,
                    remedy: Remedy::Person {
                        advice:
                            "keephouse leaves this alone. To keep it, write a migration that says the same, with IF \
                                 EXISTS or IF NOT EXISTS where it is done already. Otherwise undo it by hand"
                                .into(),
                    },
                });
                examined.suspects.insert(item.clone());
            }
            if all_changed && !have.is_empty() {
                examined.suspects.insert(item.clone());
            }
        }
    }

    /// What the steps did last to each column, index and projection that they name, and which step that was.
    fn parts(&self, item: &Item, expect: &Expect) -> BTreeMap<(Part, String), (Change, usize)> {
        let mut parts = BTreeMap::new();
        for way in self.book.trail(item, expect) {
            match &self.book.deeds[way.deed].action {
                Action::Create { if_absent: true, .. } => {}
                Action::Create { .. } | Action::Replace { .. } | Action::Drop { .. } | Action::Rebuild { .. } => {
                    parts.clear();
                }
                Action::Alter { changes, .. } => {
                    let apart = |change: &Change| match change {
                        Change::Rename { from, to } => {
                            let part = Part::Column;
                            vec![
                                Change::Remove { part, name: from.clone(), if_needed: false },
                                Change::Add { part, name: to.clone(), if_needed: false },
                            ]
                        }
                        change => vec![change.clone()],
                    };
                    for change in changes.iter().flat_map(apart) {
                        if let Change::Add { part, name, .. } | Change::Remove { part, name, .. } = &change {
                            parts.insert((*part, name.clone()), (change, way.deed));
                        }
                    }
                }
                _ => {}
            }
        }
        parts
    }

    /// What the ledger says about the machine that is there now.
    pub(super) fn known(&self, host: usize, live: &Live) -> Option<&CaughtUp> {
        self.book.caught_up.get(&self.views[host].label).filter(|known| known.born == live.born)
    }

    /// Which hosts have come further than the ledger says. Its records of steps never change, so without this
    /// a host would lack for ever what it once missed.
    pub(super) fn caught_up(&self, items: &BTreeMap<Item, Expect>, examined: &mut Examined) {
        if self.cluster.is_none() {
            return;
        }
        // A step that is not over yet is for whoever goes on with it.
        let open = self.book.deeds.iter().find(|deed| deed.open).map_or(u64::MAX, |deed| deed.seq);
        let closed: Vec<(usize, &Deed)> =
            self.book.deeds.iter().enumerate().take_while(|(_, deed)| deed.seq < open).collect();
        let Some(through) = closed.last().map(|(_, deed)| deed.seq) else { return };
        for (host, live) in self.live().filter(|(_, live)| !live.no_database && live.born.is_some()) {
            let label = &self.views[host].label;
            let gaps: Vec<&Gap> = examined.gaps.iter().filter(|gap| gap.host == *label).collect();
            let is_off = |item: &Item| {
                let name = item.to_string();
                let wrong = |gap: &&Gap| gap.object == name && !matches!(gap.what, What::Rows | What::Drifted);
                gaps.iter().any(wrong)
                    || examined.outstanding.iter().any(|o| o.host == host && o.item.as_ref() == Some(item))
            };
            let doubtful = self.doubtful(host, live, items);
            let mut unseen = Vec::new();
            let mut but = Vec::new();
            let mut is_news = false;
            for (index, deed) in &closed {
                let Some(lack) = self.lacks(host, deed) else {
                    // The queue of ON CLUSTER may know it now, and forgets it in a week.
                    let is_known =
                        self.known(host, live).is_some_and(|k| deed.seq <= k.through && !k.but.contains(&deed.seq));
                    is_news |= deed.unchecked.contains(label) && !is_known;
                    continue;
                };
                let on_it = |(_, expect): &(&Item, &Expect)| expect.deeds.contains(index);
                let mut touched = items.iter().filter(on_it).map(|(item, _)| item);
                if doubtful.contains(index) {
                    unseen.push(deed.seq);
                }
                let of_work = self.is_unseen(host, live, deed, &lack) || doubtful.contains(index);
                if of_work || touched.any(|item| is_off(item) || item.parent().is_some_and(|p| is_off(&p))) {
                    but.push(deed.seq);
                } else {
                    is_news = true;
                }
            }
            let empty: BTreeSet<String> =
                gaps.iter().filter(|gap| gap.what == What::Rows).map(|gap| gap.object.clone()).collect();
            let empty: Vec<Name> =
                items.keys().filter(|item| empty.contains(&item.to_string())).map(|item| item.name.clone()).collect();
            let known = self.known(host, live);
            let knew = |of: fn(&CaughtUp) -> &[u64]| known.map(of).unwrap_or_default();
            if is_news
                || unseen != knew(|known| &known.unseen)
                || empty != known.map(|known| known.empty.as_slice()).unwrap_or_default()
            {
                examined.caught_up.push(CaughtUp { host: label.clone(), born: live.born, through, but, unseen, empty });
            }
        }
    }

    /// Objects next to those of the migrations.
    pub(super) fn unmanaged(&self, items: &BTreeMap<Item, Expect>, examined: &mut Examined) {
        let ours = |item: &Item| {
            item.parent().is_some_and(|p| items.get(&p).is_some_and(|e| e.present))
                && !self.book.items.contains_key(item)
                && !is_aside(item)
        };
        let live: Vec<(usize, &Live)> = self.live().collect();
        let all: BTreeSet<&Item> =
            live.iter().flat_map(|(_, live)| live.items.keys()).filter(|item| ours(item)).collect();
        for item in all {
            let have: Vec<(usize, &Vec<Object>)> =
                live.iter().filter_map(|(host, live)| Some((*host, live.items.get(item)?))).collect();
            let mut odd: Vec<(usize, String)> = Vec::new();
            if have.len() * 2 >= live.len() {
                let without = live.iter().filter(|(host, _)| have.iter().all(|(other, _)| other != host));
                odd.extend(without.map(|(host, _)| (*host, "is missing on".to_owned())));
            } else {
                odd.extend(have.iter().map(|(host, _)| (*host, "is not on every host, but on".to_owned())));
            }
            let alike = |objects: &Vec<Object>| have.iter().filter(|(_, other)| same(objects, other)).count();
            let most = have.iter().map(|(_, objects)| alike(objects)).max().unwrap_or(0);
            let differ = have.iter().filter(|(_, objects)| {
                alike(objects) < most || alike(objects) * 2 <= have.len() && alike(objects) < have.len()
            });
            odd.extend(differ.map(|(host, _)| (*host, "is not defined the same everywhere. It differs on".to_owned())));
            if !odd.is_empty() {
                examined.suspects.insert(item.clone());
            }
            for (host, text) in odd {
                let label = &self.views[host].label;
                let is_new = self.views[host].seen.as_ref().is_ok_and(|live| {
                    live.born.is_none() || self.book.deeds.first().is_some_and(|d| live.born > Some(d.at + SKEW))
                });
                let cause = self.by_hand(host, item, &Expect::default()).unwrap_or_else(|| {
                    if is_new && self.cluster.is_some() { self.newness(host) } else { Cause::Unknown }
                });
                examined.gaps.push(Gap {
                    host: label.clone(),
                    object: item.to_string(),
                    what: What::Unmanaged,
                    message: format!("{item} {text} {label}: {cause}"),
                    cause,
                    remedy: Remedy::Person {
                        advice: "No migration made it, so keephouse leaves it alone. If every host should have it, \
                                 write a migration for it"
                            .into(),
                    },
                });
            }
        }
    }
}
