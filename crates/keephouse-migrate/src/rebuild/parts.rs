//! Which parts of a table are copied already. ClickHouse gives every insert into a partition the next
//! block number, and a merge keeps the range of numbers that it is made of. So the names of the parts
//! say whether a part holds rows that were not copied, whatever was merged meanwhile.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

/// Names in one chunk, so that a record of it stays small.
const MOST_PARTS: usize = 500;

/// A part of the old table on one host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Part {
    pub name: String,
    pub partition: String,
    pub rows: u64,
    pub bytes: u64,
    /// Has rows that a lightweight DELETE hides.
    pub masked: bool,
    /// Nobody wrote to its partition for an hour.
    pub quiet: bool,
}

/// A part whose rows were read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Copied {
    pub name: String,
    pub partition: String,
    pub rows: u64,
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub masked: bool,
}

/// Some parts of the old table, copied together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Chunk {
    pub shard: u32,
    /// The table that held the rows on their way.
    pub staging: String,
    pub parts: Vec<Copied>,
    /// Rows that were written.
    pub rows: u64,
    /// By partition of the new table.
    pub into: BTreeMap<String, Landing>,
    /// When all of this was known, by the clock of the host that has the rows, in milliseconds.
    pub at: i64,
    /// By partition, the highest block that these rows got in the new table, if they came after the
    /// exchange.
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub late: BTreeMap<String, i64>,
}

/// What one partition of the new table gets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Landing {
    /// The parts keep their UUIDs when they are attached.
    pub uuids: Vec<String>,
    /// The highest block number that the partition had before. What is attached gets a higher one.
    pub after: i64,
}

/// A part of the new table, active or not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Landed {
    pub uuid: String,
    pub partition: String,
    pub blocks: Blocks,
    pub active: bool,
}

/// The block numbers in a part, how often it was merged, and the last mutation that changed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Blocks {
    pub min: i64,
    pub max: i64,
    pub level: i64,
    pub mutation: i64,
}

impl Blocks {
    /// From a name: partition, first and last block, level, and mutation if there was one.
    pub fn read(partition: &str, name: &str) -> Option<Self> {
        let numbers = name.strip_prefix(partition)?.strip_prefix('_')?;
        let numbers: Vec<i64> = numbers.split('_').map(|n| n.parse().ok()).collect::<Option<_>>()?;
        match numbers[..] {
            [min, max, level] => Some(Self { min, max, level, mutation: 0 }),
            [min, max, level, mutation] => Some(Self { min, max, level, mutation }),
            _ => None,
        }
    }
}

impl From<&Part> for Copied {
    fn from(part: &Part) -> Self {
        Self { name: part.name.clone(), partition: part.partition.clone(), rows: part.rows, masked: part.masked }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Fit {
    Copied,
    New,
    /// It has copied rows, and others or changed ones.
    Changed,
}

/// What is left to do for the active parts of one host.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Diff {
    pub new: Vec<Part>,
    /// Chunks whose rows are not what the old table has now, by their place in the list.
    pub stale: BTreeSet<usize>,
    /// The parts that show it: those that have other rows now, and those that are gone.
    pub changed: BTreeSet<String>,
}

/// `exact` for a table whose merges keep every row. `changes` has the block numbers that changes of
/// rows took, by partition, or for all partitions without a name.
pub(crate) fn diff(active: &[Part], chunks: &[Chunk], exact: bool, changes: &[BTreeMap<String, i64>]) -> Diff {
    let mut copied: BTreeMap<&str, Vec<(Blocks, &Copied, usize)>> = BTreeMap::new();
    let mut found = Diff::default();
    for (index, chunk) in chunks.iter().enumerate() {
        for part in &chunk.parts {
            match Blocks::read(&part.partition, &part.name) {
                Some(blocks) => copied.entry(&part.partition).or_default().push((blocks, part, index)),
                None => {
                    found.stale.insert(index);
                }
            }
        }
    }
    let mut met: BTreeSet<&str> = BTreeSet::new();
    for part in active {
        let Some(blocks) = Blocks::read(&part.partition, &part.name) else {
            found.new.push(part.clone());
            continue;
        };
        let all = copied.get(part.partition.as_str()).map(Vec::as_slice).unwrap_or_default();
        let mut inside: Vec<_> =
            all.iter().filter(|(range, ..)| range.min <= blocks.max && range.max >= blocks.min).collect();
        inside.sort_by_key(|(range, ..)| range.min);
        met.extend(inside.iter().map(|(_, part, _)| part.name.as_str()));
        // No row ever had the number of a change.
        let mut taken: BTreeSet<i64> =
            changes.iter().filter_map(|c| c.get(&part.partition).or_else(|| c.get(""))).copied().collect();
        taken.extend(inside.iter().map(|(range, ..)| range.mutation).chain([blocks.mutation]));
        match fit(part, blocks, &inside, exact, &taken) {
            Fit::Copied => {}
            Fit::New => found.new.push(part.clone()),
            Fit::Changed => {
                found.stale.extend(inside.iter().map(|(.., index)| *index));
                found.changed.insert(part.name.clone());
            }
        }
    }
    // Somebody dropped the rest.
    for (_, part, index) in copied.values().flatten() {
        if part.rows > 0 && !met.contains(part.name.as_str()) {
            found.stale.insert(*index);
            found.changed.insert(part.name.clone());
        }
    }
    found
}

fn fit(part: &Part, blocks: Blocks, inside: &[&(Blocks, &Copied, usize)], exact: bool, taken: &BTreeSet<i64>) -> Fit {
    if inside.is_empty() {
        return Fit::New;
    }
    // A mutation changes the blocks before its number.
    let changed = |range: &Blocks| range.mutation != blocks.mutation && range.min <= blocks.mutation;
    if inside.iter().any(|(range, ..)| changed(range)) {
        return Fit::Changed;
    }
    // A host that is behind may still have the parts that a copied one was made of.
    if let [(range, ..)] = inside
        && range.min <= blocks.min
        && range.max >= blocks.max
        && (range.min, range.max) != (blocks.min, blocks.max)
    {
        return Fit::Copied;
    }
    let rows: u64 = inside.iter().map(|(_, part, _)| part.rows).sum();
    if exact && !inside.iter().any(|(_, part, _)| part.masked) {
        return if part.rows == rows { Fit::Copied } else { Fit::Changed };
    }
    let mut next = blocks.min;
    for (range, ..) in inside {
        if (next..range.min).any(|block| !taken.contains(&block)) {
            return Fit::Changed;
        }
        next = next.max(range.max + 1);
    }
    while next <= blocks.max && taken.contains(&next) {
        next += 1;
    }
    // DROP PARTITION leaves an empty part in the place of the others.
    if next > blocks.max && (part.rows > 0 || rows == 0) { Fit::Copied } else { Fit::Changed }
}

/// The chunks that must be copied again when these are stale, and the partitions of the new table to
/// empty for that. A partition is emptied as a whole, so every other chunk with rows in it goes too.
pub(crate) fn closure(chunks: &[Chunk], stale: &BTreeSet<usize>) -> (BTreeSet<usize>, BTreeSet<String>) {
    let mut lost = stale.clone();
    loop {
        let emptied: BTreeSet<String> = lost.iter().flat_map(|index| chunks[*index].into.keys().cloned()).collect();
        let more: BTreeSet<usize> = (0..chunks.len())
            .filter(|index| lost.contains(index) || chunks[*index].into.keys().any(|p| emptied.contains(p)))
            .collect();
        if more == lost {
            return (lost, emptied);
        }
        lost = more;
    }
}

/// Parts to copy next. With a `limit`, merges leave parts above it alone. Smaller ones may be merged
/// with rows that arrive meanwhile, so they wait.
pub(crate) fn next(new: &[Part], merging: &BTreeSet<String>, limit: Option<u64>, chunk_bytes: u64) -> Vec<Part> {
    let mut ready: Vec<&Part> = new
        .iter()
        .filter(|part| limit.is_none_or(|limit| part.bytes >= limit || part.quiet) && !merging.contains(&part.name))
        .collect();
    ready.sort_by(|a, b| (&a.partition, &a.name).cmp(&(&b.partition, &b.name)));
    let mut bytes = 0;
    let mut taken = Vec::new();
    for part in ready {
        if !taken.is_empty() && (bytes + part.bytes > chunk_bytes || taken.len() == MOST_PARTS) {
            break;
        }
        bytes += part.bytes;
        taken.push(part.clone());
    }
    taken
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Arrival {
    Yes,
    No,
    /// They may have been merged with others since.
    Unclear,
}

/// Whether the parts for one partition are in the new table.
pub(crate) fn arrival(partition: &str, landing: &Landing, there: &[Landed]) -> Arrival {
    let here = || there.iter().filter(|part| part.partition == partition);
    let seen = landing.uuids.iter().filter(|uuid| here().any(|part| part.uuid == **uuid)).count();
    // A part that somebody attached or inserted has one block, and nobody wrote it again yet. A merge
    // may also write a part alone, and then it has another UUID.
    let as_it_came = |part: &Landed| {
        let Blocks { min, max, level, mutation } = part.blocks;
        max <= landing.after || (min == max && level == 0 && mutation == 0)
    };
    if seen == landing.uuids.len() {
        Arrival::Yes
    } else if seen == 0 && here().filter(|part| part.active).all(as_it_came) {
        Arrival::No
    } else {
        Arrival::Unclear
    }
}

/// What the query log of a host says about an ATTACH, whose rows were copied into a staging table
/// before that.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Trail {
    /// The log still has the copy.
    pub copied: bool,
    /// The server has run since the copy. When it dies, the last entries of its log are lost.
    pub whole: bool,
    /// How each attempt ended or began, as the log calls it.
    pub attempts: BTreeSet<String>,
}

impl Trail {
    pub fn arrival(&self) -> Arrival {
        if self.attempts.contains("QueryFinish") {
            Arrival::Yes
        } else if self.attempts.is_empty() && self.copied && self.whole {
            Arrival::No
        } else {
            Arrival::Unclear
        }
    }
}

/// By partition, the highest block that these rows got. Where the parts were merged since, no row in
/// the partition has a higher one than this.
pub(crate) fn places(into: &BTreeMap<String, Landing>, there: &[Landed]) -> BTreeMap<String, i64> {
    let highest = |partition: &String, landing: &Landing| {
        let blocks = |own: bool| {
            let here = there.iter().filter(move |part| part.partition == *partition);
            here.filter(move |part| !own || landing.uuids.contains(&part.uuid)).map(|part| part.blocks.max).max()
        };
        let seen = there.iter().filter(|p| p.partition == *partition && landing.uuids.contains(&p.uuid)).count();
        blocks(seen == landing.uuids.len())
    };
    into.iter().filter_map(|(partition, landing)| Some((partition.clone(), highest(partition, landing)?))).collect()
}

/// Partitions of the new table that somebody emptied before the last rows arrived there. All of a
/// partition goes at once, so there it has rows that came late, and none from before.
pub(crate) fn emptied(chunks: &[Chunk], there: &[Part]) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let early = |partition: &String| chunks.iter().any(|c| c.late.is_empty() && c.into.contains_key(partition));
    for chunk in chunks {
        for partition in chunk.late.keys().filter(|partition| early(partition)) {
            let Some(landing) = chunk.into.get(partition) else { continue };
            let parts = there.iter().filter(|part| part.partition == *partition && part.rows > 0);
            let mut first = parts.filter_map(|part| Some(Blocks::read(partition, &part.name)?.min));
            let lowest = first.next().map(|one| first.fold(one, i64::min));
            if lowest.is_some_and(|lowest| lowest > landing.after) {
                found.insert(partition.clone());
            }
        }
    }
    found
}

/// Whether rows came too late for a change of the new table. `change` has the block up to which a
/// partition got it, or one for all partitions without a name.
pub(crate) fn missed(late: &BTreeMap<String, i64>, change: &BTreeMap<String, i64>) -> bool {
    late.iter().any(|(partition, block)| {
        let end = change.get(partition).or_else(|| change.get(""));
        end.is_none_or(|end| block > end)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(name: &str, rows: u64) -> Part {
        let partition = name.split('_').next().unwrap().to_owned();
        Part { name: name.into(), partition, rows, bytes: rows, masked: false, quiet: false }
    }

    fn chunk(parts: &[(&str, u64)], into: &[&str]) -> Chunk {
        Chunk {
            shard: 1,
            staging: "s".into(),
            parts: parts.iter().map(|(name, rows)| Copied::from(&part(name, *rows))).collect(),
            rows: 0,
            into: into.iter().map(|p| ((*p).to_owned(), Landing { uuids: vec![], after: 0 })).collect(),
            at: 0,
            late: BTreeMap::new(),
        }
    }

    #[test]
    fn names_say_which_blocks_a_part_has() {
        let blocks = |min, max, level, mutation| Some(Blocks { min, max, level, mutation });
        assert_eq!(Blocks::read("all", "all_0_7_2"), blocks(0, 7, 2, 0));
        assert_eq!(Blocks::read("-5_a", "-5_a_3_3_0_9"), blocks(3, 3, 0, 9));
        for name in ["all_1_1", "all_1_1_0_1_1", "al_1_1_0", "all_x_1_0"] {
            assert_eq!(Blocks::read("all", name), None, "{name}");
        }
    }

    #[test]
    fn merged_parts_are_new_copied_or_changed() {
        let copied = [chunk(&[("all_0_0_0", 10), ("all_1_1_0", 5)], &["a"]), chunk(&[("all_3_3_0", 7)], &["b"])];
        let look = |active: &[(&str, u64)], exact: bool| {
            let active: Vec<Part> = active.iter().map(|(name, rows)| part(name, *rows)).collect();
            let found = diff(&active, &copied, exact, &[]);
            let new: Vec<String> = found.new.into_iter().map(|p| p.name).collect();
            assert_eq!(found.stale.is_empty(), found.changed.is_empty());
            (new.join(","), found.stale.into_iter().collect::<Vec<_>>())
        };
        for (what, active, new, stale) in [
            ("nothing happened", [("all_0_0_0", 10), ("all_1_1_0", 5), ("all_3_3_0", 7)].as_slice(), "", [].as_slice()),
            ("a new insert", &[("all_0_1_1", 15), ("all_3_3_0", 7), ("all_4_4_0", 1)], "all_4_4_0", &[]),
            ("merged with a new insert", &[("all_0_1_1", 15), ("all_3_4_1", 8)], "", &[1]),
            ("block 2 was new", &[("all_0_3_1", 23)], "", &[0, 1]),
            ("a mutation", &[("all_0_1_1_2", 15), ("all_3_3_0", 7)], "", &[0]),
            ("merged after a mutation of all", &[("all_0_3_1_4", 22)], "", &[0, 1]),
            ("the partition was dropped", &[("all_3_3_0", 7)], "", &[0]),
            ("and is still there, empty", &[("all_0_1_999", 0), ("all_3_3_0", 7)], "", &[0]),
            ("one part of two was dropped", &[("all_0_1_2", 10), ("all_3_3_0", 7)], "", &[0]),
        ] {
            assert_eq!(look(active, true), (new.into(), stale.to_vec()), "{what}");
        }
        let changed =
            |active: &[Part]| diff(active, &copied, true, &[]).changed.into_iter().collect::<Vec<_>>().join(",");
        assert_eq!(changed(&[part("all_0_1_1", 15), part("all_3_4_1", 8)]), "all_3_4_1");
        assert_eq!(changed(&[part("all_3_3_0", 7)]), "all_0_0_0,all_1_1_0");
        // There never was a block 2. The rows say so, unless merges drop rows.
        assert_eq!(look(&[("all_0_3_1", 22)], true), (String::new(), vec![]));
        assert_eq!(look(&[("all_0_3_1", 22)], false), (String::new(), vec![0, 1]));
        assert_eq!(look(&[("all_0_1_1", 9), ("all_3_3_0", 7)], false), (String::new(), vec![]));
        assert_eq!(look(&[("all_0_1_1", 0), ("all_3_3_0", 7)], false), (String::new(), vec![0]));
    }

    #[test]
    fn a_mutation_leaves_later_blocks_alone() {
        let copied = [chunk(&[("all_0_0_0_5", 10), ("all_6_6_0", 5)], &["a"])];
        assert_eq!(diff(&[part("all_0_6_1_5", 15)], &copied, true, &[]), Diff::default());
        assert_eq!(diff(&[part("all_0_6_1_7", 15)], &copied, true, &[]).stale, [0].into());
    }

    /// Where merges drop rows, only the block numbers say that nothing is missing.
    #[test]
    fn the_number_of_a_change_is_no_lost_part() {
        let copied = [chunk(&[("all_0_0_0_1", 10), ("all_4_4_0", 5)], &["a"])];
        let change = |partition: &str, block| BTreeMap::from([(partition.to_owned(), block)]);
        let stale = |changes: &[BTreeMap<String, i64>]| {
            !diff(&[part("all_0_4_1_1", 12)], &copied, false, changes).stale.is_empty()
        };
        assert!(stale(&[change("all", 2)]));
        assert!(stale(&[change("all", 2), change("other", 3)]));
        assert!(!stale(&[change("all", 2), change("", 3)]));

        let copied = [chunk(&[("all_0_0_0", 10)], &["a"])];
        let merged = |changes: &[BTreeMap<String, i64>]| diff(&[part("all_0_2_1", 9)], &copied, false, changes).stale;
        assert_eq!(merged(&[change("", 1)]), [0].into());
        assert!(merged(&[change("", 1), change("", 2)]).is_empty());
    }

    #[test]
    fn a_host_behind_the_others_has_nothing_new() {
        let copied = [chunk(&[("all_0_3_1", 10)], &["a"])];
        assert_eq!(diff(&[part("all_0_1_1", 6), part("all_2_3_1", 4)], &copied, true, &[]), Diff::default());
    }

    #[test]
    fn emptying_a_partition_takes_all_chunks_with_rows_in_it() {
        let chunks = [chunk(&[], &["a"]), chunk(&[], &["a", "b"]), chunk(&[], &["b", "c"]), chunk(&[], &["d"])];
        let all = |names: &[&str]| names.iter().map(ToString::to_string).collect::<BTreeSet<_>>();
        assert_eq!(closure(&chunks, &[0].into()), ([0, 1, 2].into(), all(&["a", "b", "c"])));
        assert_eq!(closure(&chunks, &[3].into()), ([3].into(), all(&["d"])));
    }

    #[test]
    fn small_parts_wait_until_merges_stop() {
        let quiet = Part { quiet: true, ..part("b_0_0_0", 1) };
        let new = [part("a_0_0_0", 5), part("a_1_1_0", 10), quiet, part("c_0_0_0", 10), part("d_0_0_0", 30)];
        let take = |limit, chunk| {
            let merging = ["c_0_0_0".to_owned()].into();
            next(&new, &merging, limit, chunk).into_iter().map(|p| p.name).collect::<Vec<_>>().join(" ")
        };
        assert_eq!(take(Some(10), 1000), "a_1_1_0 b_0_0_0 d_0_0_0");
        assert_eq!(take(Some(10), 20), "a_1_1_0 b_0_0_0");
        assert_eq!(take(None, 1000), "a_0_0_0 a_1_1_0 b_0_0_0 d_0_0_0");
        // One part is taken however large it is.
        assert_eq!(take(Some(30), 0), "b_0_0_0");
        let many: Vec<Part> = (0..600).map(|n| part(&format!("a_{n}_{n}_0"), 1)).collect();
        assert_eq!(next(&many, &BTreeSet::new(), None, u64::MAX).len(), MOST_PARTS);
    }

    #[test]
    fn arrival_is_clear_only_while_nothing_was_merged() {
        let landing = Landing { uuids: vec!["x".into(), "y".into()], after: 4 };
        let part = |uuid: &str, name: &str, active| Landed {
            uuid: uuid.into(),
            partition: "p".into(),
            blocks: Blocks::read("p", name).unwrap(),
            active,
        };
        let there = |uuid: &str, min, max, mutation: i64, active| {
            let level = i64::from(max > min);
            part(uuid, &format!("p_{min}_{max}_{level}_{mutation}"), active)
        };
        for (parts, expected) in [
            (vec![], Arrival::No),
            (vec![there("o", 0, 4, 0, true), there("n", 5, 5, 0, true)], Arrival::No),
            // Old parts may be written again as often as they like.
            (vec![part("o", "p_4_4_3", true), there("n", 5, 5, 0, true)], Arrival::No),
            // This may be one of them, merged alone because something in it had expired.
            (vec![part("m", "p_5_5_1", true)], Arrival::Unclear),
            (vec![part("m", "p_5_5_1", false), there("n", 7, 7, 0, true)], Arrival::No),
            (vec![there("x", 5, 5, 0, true), there("y", 6, 6, 0, true)], Arrival::Yes),
            (vec![there("x", 5, 5, 0, false), there("y", 6, 6, 0, false), there("m", 5, 6, 0, true)], Arrival::Yes),
            (vec![there("x", 5, 5, 0, true)], Arrival::Unclear),
            (vec![there("m", 3, 6, 0, true)], Arrival::Unclear),
            (vec![there("m", 5, 5, 7, true)], Arrival::Unclear),
        ] {
            assert_eq!(arrival("p", &landing, &parts), expected, "{parts:?}");
        }
        let elsewhere = Landed { partition: "q".into(), ..there("m", 3, 6, 0, true) };
        assert_eq!(arrival("p", &landing, &[elsewhere]), Arrival::No);

        let into = [("p".to_owned(), landing)].into();
        let parts = [there("x", 5, 5, 0, false), there("y", 7, 7, 0, true), there("m", 8, 8, 0, true)];
        assert_eq!(places(&into, &parts), [("p".to_owned(), 7)].into());
        // One of them is gone, so it may be in any of the others.
        assert_eq!(places(&into, &parts[1..]), [("p".to_owned(), 8)].into());
        assert_eq!(places(&into, &[]), BTreeMap::new());
    }

    #[test]
    fn a_log_tells_only_what_it_can_know() {
        let trail = |copied, whole, attempts: &[&str]| {
            let attempts = attempts.iter().map(ToString::to_string).collect();
            Trail { copied, whole, attempts }.arrival()
        };
        assert_eq!(trail(false, false, &["QueryStart", "QueryFinish"]), Arrival::Yes);
        assert_eq!(trail(true, true, &["ExceptionBeforeStart", "QueryFinish"]), Arrival::Yes);
        assert_eq!(trail(true, true, &[]), Arrival::No);
        // Somebody emptied the log, or it lost its last entries.
        assert_eq!(trail(false, true, &[]), Arrival::Unclear);
        assert_eq!(trail(true, false, &[]), Arrival::Unclear);
        // It may have attached some of them.
        assert_eq!(trail(true, true, &["QueryStart"]), Arrival::Unclear);
        assert_eq!(trail(true, true, &["ExceptionWhileProcessing"]), Arrival::Unclear);
    }

    #[test]
    fn a_partition_that_was_emptied_has_only_late_rows() {
        let late = |partition: &str, after, block| {
            let mut late = chunk(&[], &[partition]);
            late.into.get_mut(partition).unwrap().after = after;
            late.late = [(partition.to_owned(), block)].into();
            late
        };
        let chunks = [chunk(&[], &["a", "b"]), late("a", 3, 4), late("new", -1, 0)];
        let look = |parts: &[(&str, u64)]| {
            let parts: Vec<Part> = parts.iter().map(|(name, rows)| part(name, *rows)).collect();
            emptied(&chunks, &parts).into_iter().collect::<Vec<_>>().join(" ")
        };
        assert_eq!(look(&[("a_2_2_0", 9), ("a_4_4_0", 1), ("b_1_1_0", 9), ("new_0_0_0", 1)]), "");
        assert_eq!(look(&[("a_2_5_1", 9)]), "");
        assert_eq!(look(&[("a_0_3_999", 0), ("a_4_4_0", 1), ("a_5_5_0", 1)]), "a");
        // Now the late rows are gone too, as they should be.
        assert_eq!(look(&[("a_0_4_999", 0), ("b_1_1_0", 9)]), "");
    }

    #[test]
    fn rows_that_arrive_after_a_change_have_missed_it() {
        let blocks = |all: &[(&str, i64)]| all.iter().map(|(p, n)| ((*p).to_owned(), *n)).collect::<BTreeMap<_, _>>();
        let late = blocks(&[("a", 4), ("b", 1)]);
        for (change, expected) in [
            ([("", 5)].as_slice(), false),
            (&[("", 3)], true),
            (&[("a", 5), ("b", 2)], false),
            (&[("a", 3), ("b", 2)], true),
            // The partition was not there yet.
            (&[("a", 5)], true),
        ] {
            assert_eq!(missed(&late, &blocks(change)), expected, "{change:?}");
        }
        assert!(!missed(&BTreeMap::new(), &blocks(&[])));
    }
}
