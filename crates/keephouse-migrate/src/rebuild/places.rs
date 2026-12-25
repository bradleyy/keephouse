//! Which table is which. Names do not say: somebody may have let the tables change places, or an EXCHANGE arrived after the
//! program that sent it had died. The UUIDs of the tables go with them.

use super::look::Seen;
use super::notes::{Note, State};
use super::shape::{self, Names};
use super::{End, Work};
use crate::action::Name;
use crate::cluster::{Look, Sight};
use crate::cost::{ident_of, size};
use crate::report::Problem;
use crate::route::label;

/// A table that a host has, under one of the names of a rebuild or with the UUID of one of its tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Found {
    pub uuid: String,
    pub name: Name,
    pub engine_full: String,
}

/// What has the name of the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Which {
    /// The one that the rebuild began with.
    Old,
    /// The one that it made.
    New,
    Another,
    Nothing,
}

/// What one host has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Place {
    pub table: Which,
    /// The name of the old table now. `None` when it is gone.
    pub old: Option<Name>,
}

/// What all hosts have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stand {
    /// The old table still has its name.
    Before,
    /// The new one has it, and the old one has a name that the rebuild gives.
    Changed,
    /// Neither has it.
    Another,
}

impl Place {
    fn new(found: &[Found], names: &Names, state: &State) -> Self {
        let old = found.iter().find(|table| state.is_old(&table.uuid)).map(|table| table.name.clone());
        let table = match found.iter().find(|table| table.name == names.table) {
            None => Which::Nothing,
            Some(table) if state.is_old(&table.uuid) => Which::Old,
            Some(table) if state.is_new(&table.uuid) => Which::New,
            // A program that dies right after it has created the new table does not note its UUID.
            Some(_) if state.created.is_none() && old.as_ref().is_some_and(|old| is_ours(old, names)) => Which::New,
            Some(_) => Which::Another,
        };
        Self { table, old }
    }
}

fn is_ours(name: &Name, names: &Names) -> bool {
    [&names.shadow, &names.old].contains(&name)
}

fn look(names: &Names, uuids: &[&str]) -> Look {
    Look::default()
        .param("d", names.table.database.as_deref().unwrap_or_default())
        .param("t", &names.table.name)
        .param("s", &names.shadow.name)
        .param("o", &names.old.name)
        .param("uuids", uuids.join(" "))
        .select(
            "SELECT 'found', toString(uuid), toJSONString((database, name, engine_full)) FROM system.tables \
             WHERE (database = {d:String} AND name IN ({t:String}, {s:String}, {o:String})) \
             OR has(splitByChar(' ', {uuids:String}), toString(uuid))",
        )
}

pub(super) fn read(sight: &Sight) -> keephouse_core::Result<Vec<Found>> {
    let found = sight.json::<(String, String, String)>("found")?.into_iter();
    let one = |(uuid, (database, name, engine_full))| Found {
        uuid,
        name: Name { database: Some(database), name },
        engine_full,
    };
    Ok(found.map(one).collect())
}

/// What the places on all hosts mean together. Fails when a person has to put something right first.
fn stand(names: &Names, hosts: &[String], places: &[Place]) -> Result<Stand, Problem> {
    let Names { table, shadow, .. } = names;
    let (new, other): (Vec<_>, Vec<_>) = hosts.iter().zip(places).partition(|(_, place)| place.table == Which::New);
    if new.is_empty() {
        let before = other.iter().all(|(_, place)| place.table == Which::Old);
        return Ok(if before { Stand::Before } else { Stand::Another });
    }
    let named =
        |hosts: &[(&String, &Place)]| hosts.iter().map(|(host, _)| host.as_str()).collect::<Vec<_>>().join(", ");
    for (host, place) in &new {
        match &place.old {
            Some(old) if is_ours(old, names) => {}
            Some(old) => {
                let reason =
                    format!("{table} is the new table on {host} already, and the old one is called {old} there");
                return Err(Problem::new("changed-places", reason).with_fix(format!(
                    "Rows that were not copied yet are only in {old}. Run RENAME TABLE {} TO {} on that host, then run \
                     this again. It copies them",
                    ident_of(old),
                    ident_of(shadow)
                )));
            }
            None => {
                let reason = format!(
                    "{table} is the new table on {host} already, and the old one is gone from there. Nobody can tell \
                     whether all its rows were copied"
                );
                return Err(Problem::new("changed-places", reason).with_fix(format!(
                    "Compare {table} with a backup, and settle the step with `kh migrate settle`. For some minutes after a \
                     DROP, UNDROP TABLE brings a table back: see system.dropped_tables"
                )));
            }
        }
    }
    if other.is_empty() {
        return Ok(Stand::Changed);
    }
    let reason = format!(
        "{table} is the new table on {} already, but not on {}. Nothing was dropped: rows that came since are in the one \
         or the other",
        named(&new),
        named(&other)
    );
    let fix = if other.iter().all(|(_, place)| place.table == Which::Old) {
        format!(
            "Run EXCHANGE TABLES {} AND {} on {}, then run this again. It copies what is missing",
            ident_of(table),
            ident_of(shadow),
            named(&other)
        )
    } else {
        format!("Give the tables on {} the names that they have on {}, then run this again", named(&other), named(&new))
    };
    Err(Problem::new("changed-places", reason).with_fix(fix))
}

impl Work<'_, '_> {
    /// The tables of this rebuild on each host, whatever their names are now.
    async fn found(&self, names: &Names) -> Result<Vec<Vec<Found>>, End> {
        let begun = self.state.begun.iter().flat_map(|begun| begun.uuids.values());
        let uuids = begun.chain(self.state.created.iter().flat_map(|created| created.uuids.values()));
        let sights = self.answers(&look(names, &uuids.map(String::as_str).collect::<Vec<_>>())).await?;
        Ok(sights.iter().map(read).collect::<keephouse_core::Result<_>>()?)
    }

    /// What each host has. Hosts that are left behind have nothing.
    pub(super) async fn places(&self) -> Result<Vec<Place>, End> {
        let found = self.found(&self.names).await?;
        Ok(found.iter().map(|found| Place::new(found, &self.names, &self.state)).collect())
    }

    pub(super) async fn stand(&self) -> Result<Stand, End> {
        let hosts: Vec<String> = self.hosts().iter().map(label).collect();
        Ok(stand(&self.names, &hosts, &self.places().await?)?)
    }

    /// Look whether the tables have changed places without a word in the ledger, and go on from there if so.
    pub(super) async fn notice(&mut self) -> Result<(), End> {
        if self.stand().await? != Stand::Changed {
            return Ok(());
        }
        let Names { table, shadow, old } = &self.names;
        if let Some((shard, partitions)) = &self.state.emptying {
            let partitions: Vec<&str> = partitions.iter().map(String::as_str).collect();
            let reason = format!(
                "the tables have changed places while the new one was being emptied, to be filled again. In these partitions \
                 of {table}, some rows of shard {shard} may be missing, and rows that came since are only there: {}",
                partitions.join(", ")
            );
            return Err(Problem::new("changed-places", reason)
                .with_fix(format!(
                    "{shadow} (or {old}) is the old table and has every row from before. Insert the rows that came since \
                     into it, let the tables change places again with EXCHANGE TABLES on every host, and run this again"
                ))
                .into());
        }
        self.cx.warn(format!(
            "{table} and {shadow} have changed places already, and this program did not see it. Going on from there: rows \
             that only the old table has are copied now"
        ));
        self.note(Note::Swapping).await
    }

    /// Whether a table is not the one that this rebuild knows by the name. Around the exchange nobody can tell.
    pub(super) fn is_out_of_place(&self, name: &Name, uuid: &str) -> bool {
        let (is_old, is_new) = (self.state.is_old(uuid), self.state.is_new(uuid));
        let Names { table, shadow, old } = &self.names;
        match (self.state.swapping, self.aside) {
            // Another table under the name is found by its definition too, and there the copy starts again.
            (false, _) => (name == table && is_new) || (name == shadow && self.state.created.is_some() && !is_new),
            (true, true) => (name == table && is_old) || (name == old && !is_old),
            (true, false) => false,
        }
    }

    /// Rows of the new table that did not come from the old one.
    fn strange_rows(&self, host: usize, seen: &Seen) -> u64 {
        let shard = self.hosts()[host].shard;
        let chunks = self.state.chunks.iter().chain(&self.state.open).filter(|chunk| chunk.shard == shard);
        let copied: u64 = chunks.map(|chunk| chunk.rows).sum();
        // The rows of these are not in the ledger any more, and may be there still.
        let emptying = self.state.emptying.as_ref().filter(|(of, _)| *of == shard).map(|(_, partitions)| partitions);
        let parts =
            seen.parts.iter().filter(|part| emptying.is_none_or(|emptying| !emptying.contains(&part.partition)));
        parts.map(|part| part.rows).sum::<u64>().saturating_sub(copied)
    }

    /// Make sure that the new table has nothing that is not in the old one too, so that parts of it or all of it can go.
    pub(super) fn has_only_copies(&self, shadow: &Name, host: usize, seen: &Seen) -> Result<(), Problem> {
        let more = self.strange_rows(host, seen);
        if more == 0 {
            return Ok(());
        }
        let (table, at) = (&self.names.table, label(&self.hosts()[host]));
        let reason =
            format!("{shadow} has {more} rows on {at} that were not copied from {table}, so somebody wrote to it");
        Err(Problem::new("rows-differ", reason).with_fix(format!(
            "They may be nowhere else. Insert into {table} what it lacks, drop {shadow} on every host, and run this again"
        )))
    }

    /// The new table on each host, if all of it can go. Fails when it may have something that is nowhere else.
    pub(super) async fn may_drop(&self, shadow: &Name) -> Result<Vec<Option<Seen>>, End> {
        let places = self.places().await?;
        let tables = self.raw(shadow).await?;
        for (host, seen) in tables.iter().enumerate() {
            let Some(seen) = seen else { continue };
            let at = label(&self.hosts()[host]);
            if !self.state.is_new(&seen.uuid) && (self.state.created.is_some() || seen.rows() > 0) {
                let reason = format!("{shadow} on {at} is not the table that this rebuild made");
                return Err(Problem::new("already-there", reason)
                    .with_fix("Look whether anybody needs it. If not, drop it on every host and run this again")
                    .into());
            }
            let shard = self.hosts()[host].shard;
            let mut of_shard = self.hosts().iter().zip(&places).filter(|(host, _)| host.shard == shard);
            if seen.rows() > 0 && of_shard.all(|(_, place)| place.old.is_none()) {
                let reason = format!(
                    "{} is not the table that this rebuild began with, and that one is gone. {shadow} has a copy of {} rows \
                     of it on {at} ({}), maybe the only one",
                    self.names.table,
                    seen.rows(),
                    size(seen.bytes())
                );
                return Err(Problem::new("table-changed", reason)
                    .with_fix(format!(
                        "Insert into {} what it lacks. Drop {shadow} on every host, then run this again",
                        self.names.table
                    ))
                    .into());
            }
            self.has_only_copies(shadow, host, seen)?;
        }
        Ok(tables)
    }

    /// Drop the new table. SYNC, or its path in Keeper and its space on the disk stay taken for some minutes.
    pub(super) async fn drop_new(&self, shadow: &Name) -> Result<(), End> {
        // Right before, because the last look may be long ago.
        let tables = self.may_drop(shadow).await?;
        for (host, _) in tables.iter().enumerate().filter(|(_, seen)| seen.is_some()) {
            let drop = format!("DROP TABLE IF EXISTS {} SYNC SETTINGS max_table_size_to_drop = 0", ident_of(shadow));
            self.must(host, &drop).await?;
        }
        Ok(())
    }

    /// Let both tables merge and take inserts as they should, whatever their names are now.
    pub(super) async fn set_free(&mut self) -> Result<(), End> {
        let old = &self.begun()?.limits;
        let new = self.state.created.as_ref().map(|created| &created.limits);
        let limits =
            |uuid: &str| if self.state.is_old(uuid) { Some(old) } else { new.filter(|_| self.state.is_new(uuid)) };
        // In a database of the engine Replicated, what one host does comes to the others too.
        for tries in 0..3 {
            let mut held = false;
            for (host, tables) in self.found(&self.names).await?.into_iter().enumerate() {
                for table in tables {
                    let Some(before) = limits(&table.uuid) else { continue };
                    if tries == 0 {
                        self.must(host, &format!("SYSTEM START MERGES {}", ident_of(&table.name))).await?;
                    }
                    for sql in shape::unlimit(&table.name, &shape::limits(&table.engine_full), before) {
                        self.must(host, &sql).await?;
                        held = true;
                    }
                }
            }
            if !held {
                self.held = false;
                return Ok(());
            }
        }
        Err(Problem::new("outcome-unknown", format!("{} does not get its settings back", self.names.table))
            .with_fix("Look whether somebody changes them. Then run this again")
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rebuild::notes::{Begun, Created};
    use crate::rebuild::shape::Limits;

    fn name(name: &str) -> Name {
        Name { database: Some("shop".into()), name: name.into() }
    }

    fn names() -> Names {
        Names::new("01234567", 1, &name("t"))
    }

    /// A rebuild of the table `old`. With `noted`, the ledger knows that the new one is `new`.
    fn state(noted: bool) -> State {
        let on = |uuid: &str| [("ch1".to_owned(), uuid.to_owned())].into();
        let begun = Begun {
            attempt: 1,
            table: Some(name("t")),
            fingerprint: "01234567".into(),
            round: 1,
            uuids: on("old"),
            digest: String::new(),
            limits: Limits::new(),
        };
        let mut state = State::default();
        state.take(Note::begun(begun));
        if noted {
            state.take(Note::Created(Created { uuids: on("new"), limits: Limits::new() }));
        }
        state
    }

    fn place(found: &[(&str, &str)], noted: bool) -> Place {
        let found: Vec<Found> = found
            .iter()
            .map(|(at, uuid)| Found { uuid: (*uuid).into(), name: name(at), engine_full: String::new() })
            .collect();
        Place::new(&found, &names(), &state(noted))
    }

    const SHADOW: &str = "t__rebuild_01234567";
    const ASIDE: &str = "t__before_01234567";

    #[test]
    fn a_table_is_what_its_uuid_says() {
        for (found, noted, table, old) in [
            ([("t", "old"), (SHADOW, "new")].as_slice(), true, Which::Old, Some("t")),
            (&[("t", "new"), (SHADOW, "old")], true, Which::New, Some(SHADOW)),
            (&[("t", "new"), (ASIDE, "old")], true, Which::New, Some(ASIDE)),
            // The program died before it could note the UUID of the new one.
            (&[("t", "new"), (SHADOW, "old")], false, Which::New, Some(SHADOW)),
            (&[("t", "new"), ("else", "old")], true, Which::New, Some("else")),
            (&[("t", "third"), (SHADOW, "old")], true, Which::Another, Some(SHADOW)),
            (&[("t", "third"), ("else", "old")], false, Which::Another, Some("else")),
            (&[("t", "third"), (SHADOW, "new")], true, Which::Another, None),
            (&[(SHADOW, "old")], true, Which::Nothing, Some(SHADOW)),
        ] {
            assert_eq!(place(found, noted), Place { table, old: old.map(name) }, "{found:?}");
        }
    }

    #[test]
    fn hosts_that_disagree_need_a_person() {
        let hosts = ["ch1".to_owned(), "ch2".to_owned()];
        let of = |both: [&[(&str, &str)]; 2]| {
            stand(&names(), &hosts, &both.map(|found| place(found, true))).map_err(|problem| {
                assert_eq!(problem.rule, "changed-places");
                format!("{}. {}", problem.message, problem.fix.unwrap())
            })
        };
        let before: &[_] = &[("t", "old"), (SHADOW, "new")];
        let swapped: &[_] = &[("t", "new"), (SHADOW, "old")];
        assert_eq!(of([before, before]), Ok(Stand::Before));
        assert_eq!(of([swapped, &[("t", "new"), (ASIDE, "old")]]), Ok(Stand::Changed));
        assert_eq!(of([before, &[("t", "third")]]), Ok(Stand::Another));

        let statement =
            |first: &str, word: &str, second: &str| format!("TABLES `shop`.`{first}` {word} `shop`.`{second}`");
        let half = of([swapped, before]).unwrap_err();
        assert!(half.contains(&format!("EXCHANGE {} on ch2", statement("t", "AND", SHADOW))), "{half}");
        let moved = of([swapped, &[("t", "new"), ("else", "old")]]).unwrap_err();
        assert!(moved.contains(&format!("RENAME TABLE `shop`.`else` TO `shop`.`{SHADOW}`")), "{moved}");
        assert!(of([swapped, &[("t", "new")]]).unwrap_err().contains("UNDROP"));
        // There is no one statement for this.
        assert!(of([swapped, &[("t", "third")]]).unwrap_err().contains("the names that they have on ch1"));
    }
}
