//! What stops a server from starting on a newer version, or a table from loading. From the sections
//! "Backward Incompatible Change" of the ClickHouse changelog, 26.4 to 26.12.
//!
//! Changes that only make some queries fail or answer differently are not here: nobody can find those
//! by looking at a server. What a trial start finds is not here either, unless it needs more words.

use futures_util::future::try_join_all;
use keephouse_bootstrap::{RENAMED_JOIN, Version};
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Query;
use keephouse_core::{Refusal, Result};
use serde::Deserialize;

use super::line;
use super::survey::Survey;

/// The LTS lines of every year, such as 26.3 and 26.8.
const LTS: [u32; 2] = [3, 8];

/// The first LTS line that a step from `old` to `new` would jump over. ClickHouse tests upgrades from
/// one LTS line to the next, and servers more than that apart must not share a cluster.
pub(super) fn jumped_over(old: (u32, u32), new: (u32, u32)) -> Option<(u32, u32)> {
    let lines = (old.0..=new.0).flat_map(|year| LTS.map(|month| (year, month)));
    lines.into_iter().find(|lts| old < *lts && *lts < new)
}

struct Blocker {
    /// The release line that came with the change.
    since: (u32, u32),
    /// What was found, for a sentence that starts with the name of the node and a list.
    what: &'static str,
    fix: &'static str,
    /// Selects the names of what is in the way as `blocker`.
    sql: &'static str,
}

const BLOCKERS: [Blocker; 12] = [
    Blocker {
        since: (26, 8),
        what: "dictionaries with the source LIBRARY, which was removed",
        fix: "Drop them or give them another source",
        sql: "SELECT concat(database, '.', name) AS blocker FROM system.tables \
              WHERE engine = 'Dictionary' AND match(create_table_query, '(?i)SOURCE\\\\s*\\\\(\\\\s*LIBRARY')",
    },
    Blocker {
        since: (26, 9),
        what: "settings profiles, users or roles that switch the analyzer off, which is refused now",
        fix: "Remove `enable_analyzer` and `allow_experimental_analyzer` from them",
        sql: "SELECT coalesce(profile_name, user_name, role_name, '?') AS blocker FROM system.settings_profile_elements \
              WHERE setting_name IN ('enable_analyzer', 'allow_experimental_analyzer') AND value IN ('0', 'false')",
    },
    Blocker {
        since: (26, 9),
        what: "window views, which were removed. A server that has one does not start",
        fix: "Drop them",
        sql: "SELECT concat(database, '.', name) AS blocker FROM system.tables WHERE engine = 'WindowView'",
    },
    Blocker {
        since: (26, 9),
        what: "tables that use catboostEvaluate, which was removed. They do not load any more",
        fix: "Rewrite or drop them",
        sql: "SELECT concat(database, '.', name) AS blocker FROM system.tables \
              WHERE create_table_query ILIKE '%catboostEvaluate%'",
    },
    Blocker {
        since: (26, 9),
        what: "users or roles with the grant SYSTEM RELOAD MODEL, which was removed. They cannot be read any more",
        fix: "Revoke it from them",
        sql: "SELECT DISTINCT coalesce(user_name, role_name, '?') AS blocker FROM system.grants \
              WHERE access_type = 'SYSTEM RELOAD MODEL'",
    },
    Blocker {
        since: (26, 9),
        what: "tables with runningConcurrency in a key. They do not load any more",
        fix: "Create them again without it",
        sql: "SELECT concat(database, '.', name) AS blocker FROM system.tables \
              WHERE concat(sorting_key, ' ', partition_key) ILIKE '%runningConcurrency%'",
    },
    Blocker {
        since: (26, 10),
        what: "databases of the engine Remote or Cluster without a remote database. A server that has one does not start",
        fix: "Drop them",
        sql: "SELECT name AS blocker FROM system.databases \
              WHERE engine IN ('Remote', 'RemoteSecure', 'Cluster') AND match(engine_full, '\\'\\'')",
    },
    Blocker {
        since: (26, 10),
        what: "columns with the codec ZXC. The new version cannot read what the old one wrote",
        fix: "Change them to another codec, and rewrite the parts with OPTIMIZE TABLE ... FINAL",
        sql: "SELECT DISTINCT concat(database, '.', table) AS blocker FROM system.columns \
              WHERE compression_codec ILIKE '%ZXC%'",
    },
    Blocker {
        since: (26, 11),
        what: "settings profiles, users or roles with max_distributed_connections = 0, which is refused now",
        fix: "Set it to 1",
        sql: "SELECT coalesce(profile_name, user_name, role_name, '?') AS blocker FROM system.settings_profile_elements \
              WHERE setting_name = 'max_distributed_connections' AND value = '0'",
    },
    Blocker {
        since: (26, 12),
        what: "tables with a disk definition that takes values from the configuration, the environment or Keeper. They \
               do not load any more",
        fix: "Write the values into the definition, or use a disk from the server's configuration",
        sql: "SELECT concat(database, '.', name) AS blocker FROM system.tables \
              WHERE match(create_table_query, 'disk\\\\s*\\\\(.*(from_env|from_zk|include\\\\s*=)')",
    },
    Blocker {
        since: RENAMED_JOIN,
        what: "settings profiles, users or roles with the join algorithm `ie_join`. The new version sends it under a name \
               that older servers do not know",
        fix: "Take it out of `join_algorithm` there until every server is upgraded",
        sql: "SELECT coalesce(profile_name, user_name, role_name, '?') AS blocker FROM system.settings_profile_elements \
              WHERE setting_name = 'join_algorithm' AND value ILIKE '%ie_join%'",
    },
    Blocker {
        since: (26, 12),
        what: "KeeperMap tables whose path starts with `//`. They stop working",
        fix: "Create them again with a normal path",
        sql: "SELECT concat(database, '.', name) AS blocker FROM system.tables \
              WHERE engine = 'KeeperMap' AND match(create_table_query, 'KeeperMap\\\\(\\\\s*\\'//')",
    },
];

/// Everything on these servers that the version cannot live with.
pub(super) async fn blockers(cx: &OpCx, surveys: &[Survey], old: (u32, u32), new: Version) -> Result<Vec<Refusal>> {
    let on_the_way = |since: (u32, u32)| old < since && since <= line(new);
    let mut refusals = Vec::new();
    for survey in surveys {
        let name = &survey.node.name;
        let mut refuse = |since, found: bool, what: String, fix: &str| {
            if found && on_the_way(since) {
                refusals.push(Refusal::new("changelog-blocker", format!("{name} has {what}")).with_fix(fix));
            }
        };
        refuse(
            (26, 6),
            survey.fact("no-avx2").is_some(),
            format!("a processor without AVX2, which ClickHouse {new} needs"),
            "Move the node to a newer machine type, or install the `amd64compat` build by hand",
        );
        let deduplication = survey.fact("deduplication");
        refuse(
            (26, 7),
            deduplication.is_some_and(|value| value != "new_unified_hash"),
            format!(
                "insert_deduplication_version = {} in its configuration, and does not start with that",
                deduplication.unwrap_or_default()
            ),
            "Set it to `compatible_double_hashes` on the old version, restart, wait an hour, then remove it",
        );
        refuse(
            (26, 8),
            survey.fact("metrika").is_some(),
            "a file /etc/metrika.xml that its configuration does not name. It is not read any more, so macros and \
             cluster lists in it would be missing"
                .into(),
            "Add <include_from>/etc/metrika.xml</include_from> to the server's configuration",
        );
        refuse(
            (26, 11),
            survey.fact("preload").is_some(),
            "libraries in /etc/ld.so.preload, and does not start with that".into(),
            "Remove them from that file",
        );
    }
    let running: Vec<_> = surveys.iter().filter(|survey| survey.running.is_some()).collect();
    for blocker in BLOCKERS.iter().filter(|blocker| on_the_way(blocker.since)) {
        #[derive(Deserialize)]
        struct Found {
            blocker: String,
        }
        let query = Query::new(blocker.sql);
        let answers = try_join_all(running.iter().map(|survey| cx.sql.query(&survey.node, &query))).await?;
        for (survey, rows) in running.iter().zip(answers) {
            let mut found: Vec<_> = rows.decode::<Found>()?.into_iter().map(|found| found.blocker).collect();
            if !found.is_empty() {
                let more = found.len().saturating_sub(5);
                found.truncate(5);
                let more = if more > 0 { format!(" and {more} more") } else { String::new() };
                let reason = format!("{} has {} ({}{more})", survey.node.name, blocker.what, found.join(", "));
                refusals.push(Refusal::new("changelog-blocker", reason).with_fix(blocker.fix));
            }
        }
    }
    Ok(refusals)
}
