//! Where the data is, and how much room is left.

use std::collections::BTreeMap;
use std::sync::Arc;

use keephouse_core::check::{Finding, Looked, Severity};
use keephouse_core::{Result, Role};
use serde::Deserialize;

use super::facts::{At, FIND_SERVER, Facts, NO_DISK, Place, Tables, ago, finding, many, percent, size};
use super::parts::with_limits;
use crate::Gaps;

pub(super) async fn data_disk(at: At<'_>) -> Result<Looked> {
    // A server that is down because its disk is missing must still be looked at.
    let (places, silent) = at.places().await?;
    let paths: Vec<_> = places.iter().map(|place| place.path.as_str()).collect();
    let facts = at.facts("see which disks hold the data", &[FIND_SERVER, DATA_DISKS].concat(), &paths).await?;
    let mut gaps = Gaps::default();
    if let Some(silent) = silent {
        gaps.add(&at.node.name, silent);
    }
    // Several directories on one disk have the same trouble, which is told once.
    let mut told = BTreeMap::new();
    let mut findings = Vec::new();
    for (place, facts) in places.iter().zip(facts.parts("place")) {
        let Some(device) = facts.text("device") else {
            // After an error XFS does not even say that the directory is there.
            match judge_health(&at, &place.path, &facts) {
                Some(finding) => findings.push(finding),
                None => gaps.add(&at.node.name, format!("{} does not exist", place.path)),
            }
            continue;
        };
        let Some([target, source, ..]) = facts.all("mount").next() else {
            let reason = "cannot see where the data disk is mounted; the script needs the command findmnt";
            gaps.add(&at.node.name, reason);
            continue;
        };
        if place.is_default && facts.text("held").is_none() && facts.text("pid").is_some() {
            let reason = "cannot see which files the server has open, so not whether it writes below a mount";
            gaps.add(&at.node.name, reason);
        }
        for finding in judge_place(&at, place, target, source, &facts) {
            let first = told.entry((device.to_owned(), finding.message.clone())).or_insert(&place.path);
            if *first == &place.path {
                findings.push(finding);
            }
        }
    }
    Ok(gaps.finish(findings))
}

/// The arguments are the data directories. Symbolic links to them are followed, and the number of the
/// device is what counts: with a bind mount the path looks right while the files are on the root disk.
const DATA_DISKS: &str = r#"
printf 'root\t%s\n' "$(stat -Lc %d /)"
printf 'pid\t%s\n' "$pid"
if [ -d /run/systemd/system ]; then
  printf 'systemd\tyes\n'
  # systemd knows best what it waits for: RequiresMountsFor does nothing for a mount it has no unit for, and
  # does not follow a symbolic link. The checks for a mount point do.
  printf 'requires\t%s\n' "$(systemctl show clickhouse-server -p Requires -p BindsTo --value | tr '\n' ' ')"
  systemctl cat clickhouse-server 2>/dev/null |
    sed -nE 's/^(Assert|Condition)PathIsMountPoint=(.*)$/\2/p; s/^ExecStartPre=.*mountpoint -q (.*)$/\1/p' |
    while read -r mount; do printf 'needs_mount\t%s\n' "$(readlink -f "$mount")"; done
fi
for path in "$@"; do
  printf 'place\t%s\n' "$path"
  real=$(readlink -f "$path")
  path=${real:-$path}
  # After an error the kernel stops all access and may still show the disk as mounted read-write. Any file
  # will do; one that a merge has just removed gives another error.
  file=$(find "$path" -type f -print -quit 2>/dev/null)
  printf 'unreadable\t%s\n' "$({ ls "$path"; head -c 1 "${file:-$path/uuid}"; } 2>&1 >/dev/null | grep -am 1 'Input/output error$')"
  [ -d "$path" ] || continue
  printf 'device\t%s\n' "$(stat -Lc %d "$path")"
  read -r target source number < <(findmnt -nro TARGET,SOURCE,MAJ:MIN --target "$path" | tail -n 1)
  [ -n "$target" ] || continue
  printf 'mount\t%s\t%s\n' "$target" "$source"
  printf 'mount_unit\t%s\n' "$(systemd-escape -p --suffix=mount "$target" 2>/dev/null)"
  printf 'options\t%s\n' "$(findmnt -nro OPTIONS --target "$path" | tail -n 1)"
  findmnt -snro TARGET,SOURCE,OPTIONS 2>/dev/null | while read -r target source options; do
    case "$path/" in "$target"/*) printf 'fstab\t%s\t%s\t%s\n' "$target" "$source" "$options" ;; esac
  done
  ext4=/sys/fs/ext4/$(basename "$(readlink -f "/sys/dev/block/$number")")
  errors=$(cat "$ext4/errors_count" 2>/dev/null)
  [ "${errors:-0}" -gt 0 ] && printf 'errors\t%s\t%s\n' "$errors" "$(($(date +%s) - $(cat "$ext4/last_error_time")))"
  # The server keeps this file of its default disk open for as long as it runs.
  open=$([ -n "$pid" ] && find "/proc/$pid/fd" -lname "$path/status" 2>/dev/null | head -n 1)
  [ -n "$open" ] && printf 'held\t%s\n' "$(stat -Lc %d "$open")"
done"#;

fn judge_place(at: &At, place: &Place, target: &str, source: &str, facts: &Facts) -> Vec<Finding> {
    let on = format!("{} is on {source}, mounted at {target}", place.path);
    let mut findings: Vec<_> = judge_health(at, &on, facts).into_iter().collect();
    let device = facts.text("device");
    if device == facts.text("root") {
        findings.extend(on_root(at, place, on, facts));
        return findings;
    }
    if facts.text("held").is_some_and(|held| Some(held) != device) {
        findings.push(at.finding(
            Severity::Critical,
            "the data disk was mounted over the directory a running server uses: it still writes to the disk below, \
             and new tables go to the disk on top",
            vec![on.clone(), "the server's open files are on another device".into()],
            "Do not restart anything yet. Copy what lies below the mount to a safe place (a bind mount of / shows \
             it), then stop the server, compare both directories, and start it on the right one",
        ));
    }
    if facts.text("systemd").is_some() && !starts_only_with_its_disk(target, facts) {
        let mut evidence = vec![on];
        evidence.push(match entry(target, facts) {
            Some(entry) => format!("/etc/fstab mounts it with `{}`, so a boot goes on without it", entry[2]),
            None => "nothing tells systemd that clickhouse-server needs this mount".into(),
        });
        findings.push(at.finding(
            Severity::Warning,
            "if the data disk is missing or late at the next boot, ClickHouse starts without its data and writes to \
             the root disk",
            evidence,
            format!(
                "Create /etc/systemd/system/clickhouse-server.service.d/data-disk.conf with the lines [Unit], \
                 RequiresMountsFor={target}, [Service] and ExecStartPre=/usr/bin/mountpoint -q {target}, then run \
                 systemctl daemon-reload"
            ),
        ));
    }
    findings
}

/// Whether the file system still works. ClickHouse itself notices only when it next needs a file.
fn judge_health(at: &At, on: &str, facts: &Facts) -> Option<Finding> {
    let mut evidence = vec![on.to_owned()];
    let recorded = facts.all("errors").next().and_then(|values| {
        let [count, secs_ago] = values else { return None };
        Some(format!(
            "ext4 has recorded {}, the last {} ago",
            many(count.parse().ok()?, "error"),
            ago(secs_ago.parse().ok()?)
        ))
    });
    let has_errors = recorded.is_some();
    evidence.extend(recorded);
    let fix = "Look at dmesg for errors of this disk. If it is failing, replace the node; if not, stop ClickHouse, unmount \
               the disk, run fsck (xfs_repair for XFS), and mount it again";
    let read_only =
        facts.text("options").is_some_and(|all| all.split(',').any(|option| ["ro", "emergency_ro"].contains(&option)));
    if let Some(error) = facts.text("unreadable") {
        evidence.push(error.to_owned());
        let message = "the data disk answers with errors: inserts and merges fail, and soon queries will";
        return Some(at.finding(Severity::Critical, message, evidence, fix));
    }
    if read_only {
        let message = "the data disk is read-only: inserts and merges fail";
        return Some(at.finding(Severity::Critical, message, evidence, fix));
    }
    // The count stays until fsck has run, so the disk may have worked for months since.
    has_errors.then(|| at.finding(Severity::Warning, "the file system of the data disk is damaged", evidence, fix))
}

fn on_root(at: &At, place: &Place, on: String, facts: &Facts) -> Option<Finding> {
    let mut evidence = vec![on, "this is the root disk of the machine".into()];
    let meant = facts.all("fstab").find(|entry| entry.first().is_some_and(|target| target != "/"));
    evidence.extend(meant.map(|entry| format!("/etc/fstab has {} for {}, but it is not mounted", entry[1], entry[0])));
    let disks = at.node.data_disks.as_deref().unwrap_or_default();
    let ids: Vec<_> = disks.iter().map(|disk| disk.id.as_str()).collect();
    // It says nothing about a further disk of ClickHouse, which may well be meant to be here.
    let has_disk = place.is_default && !ids.is_empty();
    if has_disk {
        evidence.push(format!("the machine has a data disk: {}", ids.join(", ")));
    }
    if meant.is_some() || has_disk {
        return Some(at.finding(
            Severity::Critical,
            "the data disk is not in use: ClickHouse writes to the root disk instead",
            evidence,
            "Do not insert anything more. Find out why the disk is not mounted (lsblk, dmesg, systemctl --failed), stop \
             ClickHouse, move away what it wrote to the root disk, mount the data disk, and start it again",
        ));
    }
    place.has_tables.then(|| {
        at.finding(
            Severity::Warning,
            "ClickHouse keeps its data on the root disk, so logs can fill it up and a new machine starts without the data",
            evidence,
            "Move the data to a disk of its own: add a node with a data disk to this shard, then remove this one",
        )
    })
}

/// The line of `/etc/fstab` for exactly this mount.
fn entry<'a>(target: &str, facts: &'a Facts) -> Option<&'a [String]> {
    facts.all("fstab").find(|entry| entry.len() == 3 && entry[0] == target)
}

/// Whether a boot without the data disk leaves ClickHouse stopped. All of this was tried with a missing disk.
fn starts_only_with_its_disk(target: &str, facts: &Facts) -> bool {
    let words = |key| facts.all(key).filter_map(|values| values.first()).flat_map(|line| line.split_whitespace());
    let unit = facts.text("mount_unit");
    // Without `nofail`, a disk that is missing stops the whole boot.
    let boot_needs_it = entry(target, facts)
        .is_some_and(|entry| !entry[2].split(',').any(|option| ["nofail", "noauto"].contains(&option)));
    facts.all("needs_mount").any(|mount| mount == [target])
        || words("requires").any(|required| Some(required) == unit)
        || boot_needs_it
}

#[derive(Debug, Clone, Deserialize)]
struct Disk {
    name: String,
    path: String,
    total: u64,
    free: u64,
    is_broken: bool,
    /// A storage policy moves data from this disk to a later volume when less than this share is free.
    moves_on_at: f64,
}

/// Parts that ClickHouse would merge into one, had it the room.
#[derive(Debug, Clone, Deserialize)]
struct Blocked {
    subject: String,
    partition: String,
    parts: u64,
    needs: u64,
    has: u64,
    tables: u64,
}

/// ClickHouse merges at most this much at once by default, and wants twice as much free.
const ENOUGH_TO_MERGE: u64 = 2 * (150 << 30);

pub(super) async fn space(at: At<'_>) -> Result<Looked> {
    let disks: Vec<Disk> = at
        .rows(
            "SELECT d.name AS name, any(d.path) AS path, any(d.total_space) AS total, any(d.free_space) AS free,
                toBool(any(d.is_broken)) AS is_broken,
                toFloat64(maxIf(v.move_factor, v.volume_priority < v.last_priority)) AS moves_on_at
            FROM system.disks AS d LEFT JOIN (
                SELECT arrayJoin(disks) AS disk, move_factor, volume_priority,
                    max(volume_priority) OVER (PARTITION BY policy_name) AS last_priority
                FROM system.storage_policies
            ) AS v ON v.disk = d.name
            WHERE d.is_remote = 0 AND (d.total_space > 0 OR d.is_broken) GROUP BY name ORDER BY name",
        )
        .await?;
    if disks.is_empty() {
        return at.unclear(NO_DISK);
    }
    let mut findings: Vec<_> = disks.iter().filter_map(|disk| judge_space(&at, disk)).collect();
    let (tables, blocked) = match no_room_to_merge(&at).await {
        Ok(answer) => answer,
        Err(error) => {
            let mut gaps = Gaps::default();
            gaps.add(&at.node.name, error);
            return Ok(gaps.finish(findings));
        }
    };
    let mut stuck: Vec<_> = blocked.iter().map(|blocked| judge_blocked(&at, blocked)).collect();
    at.note_more(&mut stuck, blocked.len(), blocked.first().map_or(0, |blocked| blocked.tables));
    findings.append(&mut stuck);
    Ok(at.seen(&tables, findings))
}

async fn no_room_to_merge(at: &At<'_>) -> Result<(Arc<Tables>, Vec<Blocked>)> {
    let tables = at.tables().await?;
    // Many parts of like size that belong together, not a few big old ones, which ClickHouse leaves alone
    // anyway. That a merge needs twice the size of its parts is the rule of ClickHouse's own selection.
    let blocked: Vec<Blocked> = at
        .rows(format!(
            "SELECT concat(p.database, '.', p.table) AS subject, p.partition_id AS partition, p.n AS parts,
                2 * least(p.bytes, t.max_bytes_to_merge_at_max_space_in_pool) AS needs,
                toUInt64(greatest(toInt64(room.free) - toInt64(t.min_unreserved_disk_space_for_merge), 0)) AS has,
                uniqExact(subject) OVER () AS tables
            FROM (
                SELECT database, table, partition_id, count() AS n, sum(bytes_on_disk) AS bytes, max(bytes_on_disk) AS largest
                FROM system.parts WHERE active AND {readable}
                GROUP BY database, table, partition_id HAVING bytes >= 5 * largest
            ) AS p
            INNER JOIN {limits} AS t ON t.database = p.database AND t.name = p.table
            INNER JOIN (
                SELECT s.policy_name AS policy, max(d.unreserved_space) AS free
                FROM (SELECT policy_name, arrayJoin(disks) AS disk FROM system.storage_policies) AS s
                INNER JOIN system.disks AS d ON d.name = s.disk GROUP BY policy
            ) AS room ON room.policy = t.storage_policy
            WHERE needs > has AND p.largest < t.max_bytes_to_merge_at_max_space_in_pool
            ORDER BY needs DESC LIMIT 1 BY subject LIMIT 10",
            readable = tables.readable,
            limits = with_limits(
                &tables.readable,
                &["max_bytes_to_merge_at_max_space_in_pool", "min_unreserved_disk_space_for_merge"]
            ),
        ))
        .await?;
    Ok((tables, blocked))
}

fn judge_space(at: &At, disk: &Disk) -> Option<Finding> {
    let evidence = vec![format!("{} free of {} at {}", size(disk.free), size(disk.total), disk.path)];
    if disk.is_broken {
        return Some(finding(
            Severity::Critical,
            at.about(&format!("disk {}", disk.name)),
            "ClickHouse has given up a disk after errors",
            evidence,
            "Look at dmesg and the server log. Replace the disk or the node",
        ));
    }
    let free = percent(disk.free, disk.total);
    let severity = if disk.moves_on_at > 0.0 {
        // Such a disk is meant to stay nearly full. Half of the mark means that moving does not keep up.
        #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "a share of 100")]
        let mark = (disk.moves_on_at * 100.0) as u64;
        (free * 2 < mark).then_some(Severity::Warning)
    } else {
        match (free, disk.free >= ENOUGH_TO_MERGE) {
            (0..10, false) => Some(Severity::Critical),
            (0..10, true) | (10..20, false) => Some(Severity::Warning),
            _ => None,
        }
    }?;
    Some(finding(
        severity,
        at.about(&format!("disk {}", disk.name)),
        "the data disk is nearly full; at the end inserts fail and merges stop",
        evidence,
        "Grow the disk, or drop old partitions. Look in system.detached_parts and system.tables for what takes most",
    ))
}

fn judge_blocked(at: &At, blocked: &Blocked) -> Finding {
    finding(
        Severity::Warning,
        at.about(&blocked.subject),
        "a partition cannot be merged into one part, because the disk lacks the room",
        vec![
            format!("partition {}: {}", blocked.partition, many(blocked.parts, "part")),
            format!("merging them needs {} free, and there is {}", size(blocked.needs), size(blocked.has)),
        ],
        "Grow the disk, or drop old partitions",
    )
}

/// The arguments are the directories with data.
const OS_DISK: &str = r#"
for path in / /var/log /var/log/clickhouse-server /var/lib/clickhouse-keeper /var/lib/clickhouse "$@"; do
  [ -d "$path" ] || continue
  printf 'disk\t%s\t%s\t%s\t%s\n' "$(stat -Lc %d "$path")" "$path" \
    "$(df -B1 --output=size,avail "$path" | tail -n 1 | awk '{ print $1 "\t" $2 }')" \
    "$(df --output=itotal,iavail "$path" | tail -n 1 | awk '{ print $1 "\t" $2 }')"
done
for path in /var/log/clickhouse-server /var/log/clickhouse-keeper /var/log/journal /var/lib/systemd/coredump /var/crash; do
  [ -d "$path" ] && printf 'holds\t%s\t%s\t%s\n' "$(stat -Lc %d "$path")" "$(du -sxB1 "$path" | cut -f 1)" "$path"
done"#;

pub(super) async fn os(at: At<'_>) -> Result<Looked> {
    let mut gaps = Gaps::default();
    let mut data = Vec::new();
    if at.node.has_role(Role::Server) {
        match at.places().await {
            Ok((places, silent)) => {
                data = places.into_iter().map(|place| place.path).collect();
                silent.into_iter().for_each(|error| gaps.add(&at.node.name, error));
            }
            Err(error) => gaps.add(&at.node.name, error),
        }
    }
    let paths: Vec<_> = data.iter().map(String::as_str).collect();
    let facts = at.facts("see how full the disks of the machine are", OS_DISK, &paths).await?;
    match judge_os_disks(&at, &facts, &paths) {
        Some(findings) => Ok(gaps.finish(findings)),
        None => at.unclear("df did not say how full the disks are"),
    }
}

/// `None` when a number is missing.
fn judge_os_disks(at: &At, facts: &Facts, data: &[&str]) -> Option<Vec<Finding>> {
    // One line per disk: the first path that is on it names it.
    let mut disks: BTreeMap<&str, (&str, [u64; 4])> = BTreeMap::new();
    for line in facts.all("disk") {
        let [device, path, numbers @ ..] = line else { return None };
        let numbers: Vec<u64> = numbers.iter().filter_map(|n| n.parse().ok()).collect();
        disks.entry(device).or_insert((path, numbers.try_into().ok()?));
    }
    let same = |a: &str, b: &str| a.trim_end_matches('/') == b.trim_end_matches('/');
    if disks.is_empty() {
        return None;
    }
    let mut findings = Vec::new();
    for (device, (path, [total, free, inodes, free_inodes])) in disks {
        let subject = at.about(&format!("the disk of {path}"));
        // node/disk-space looks at the data disks, which have other limits.
        if !data.iter().any(|data| same(data, path)) && free < 10 << 30 && percent(free, total) < 10 {
            let severity = if percent(free, total) < 3 { Severity::Critical } else { Severity::Warning };
            let mut holds: Vec<(u64, &str)> = facts
                .all("holds")
                .filter(|values| values.first().is_some_and(|d| d == device))
                .filter_map(|values| Some((values.get(1)?.parse().ok()?, values.get(2)?.as_str())))
                .collect();
            holds.sort_unstable_by(|a, b| b.cmp(a));
            let mut evidence = vec![format!("{} free of {}", size(free), size(total))];
            evidence.extend(holds.iter().take(3).map(|(bytes, path)| format!("{path} holds {}", size(*bytes))));
            findings.push(finding(
                severity,
                subject.clone(),
                "the disk of the system, its logs or Keeper is nearly full; once it is full, they stop working",
                evidence,
                "Delete old logs and core files, or grow the disk",
            ));
        }
        // File systems that make inodes as they need them say 0.
        if inodes > 0 && percent(free_inodes, inodes) < 10 {
            let severity = if percent(free_inodes, inodes) < 2 { Severity::Critical } else { Severity::Warning };
            findings.push(finding(
                severity,
                subject,
                "the disk is running out of inodes: soon no file can be created, however much space is free",
                vec![format!("{free_inodes} free of {inodes}")],
                "Find the directory with the most files. When it is ClickHouse's, there are too many small parts",
            ));
        }
    }
    Some(findings)
}

#[cfg(test)]
mod tests {
    use super::super::facts::Desk;
    use super::*;

    const GIB: u64 = 1 << 30;

    #[test]
    fn free_space_is_judged_by_share_and_by_what_merges_need() {
        let desk = Desk::default();
        let judge = |total: u64, free: u64, moves_on_at| {
            let (total, free) = (total * GIB, free * GIB);
            let disk = Disk { name: "d".into(), path: "/d/".into(), total, free, is_broken: false, moves_on_at };
            judge_space(&desk.at(), &disk).map(|finding| finding.severity)
        };
        assert_eq!(judge(1000, 200, 0.0), None);
        assert_eq!(judge(1000, 199, 0.0), Some(Severity::Warning));
        assert_eq!(judge(1000, 99, 0.0), Some(Severity::Critical));
        // A large disk with room for the largest merge.
        assert_eq!(judge(4000, 400, 0.0), None);
        assert_eq!(judge(4000, 399, 0.0), Some(Severity::Warning));
        // ClickHouse itself moves data away from this one when less than 10 % is free.
        assert_eq!(judge(1000, 60, 0.1), None);
        assert_eq!(judge(1000, 40, 0.1), Some(Severity::Warning));
        let broken =
            Disk { name: "d".into(), path: "/d/".into(), total: 0, free: 0, is_broken: true, moves_on_at: 0.0 };
        assert_eq!(judge_space(&desk.at(), &broken).map(|finding| finding.severity), Some(Severity::Critical));
    }

    #[test]
    fn each_way_to_wait_for_the_disk_counts() {
        let waits = |text: &str| {
            let facts = Facts::parse(&format!("mount_unit\tvar-lib-clickhouse.mount\n{text}"));
            starts_only_with_its_disk("/var/lib/clickhouse", &facts)
        };
        assert!(!waits(""));
        assert!(waits("needs_mount\t/mnt/other\nneeds_mount\t/var/lib/clickhouse"));
        assert!(!waits("needs_mount\t/mnt/other"));
        assert!(waits("requires\tsystem.slice var-lib-clickhouse.mount sysinit.target"));
        assert!(!waits("requires\tsystem.slice sysinit.target"));
        let fstab = |options: &str| waits(&format!("fstab\t/var/lib/clickhouse\tLABEL=ch\t{options}"));
        assert!(fstab("defaults") && !fstab("defaults,nofail") && !fstab("noauto"));
        assert!(!starts_only_with_its_disk("/data", &Facts::parse("requires\tsystem.slice")));
    }

    #[test]
    fn a_disk_that_failed_is_told_from_one_that_once_had_an_error() {
        let desk = Desk::default();
        let judge = |text: &str| judge_health(&desk.at(), "on", &Facts::parse(text)).map(|finding| finding.severity);
        assert_eq!(judge("options\trw,relatime,errors=remount-ro\nunreadable\t"), None);
        assert_eq!(judge("options\tro,relatime"), Some(Severity::Critical));
        // What kernels from 6.15 on show after an error.
        assert_eq!(judge("options\trw,relatime,errors=remount-ro,emergency_ro"), Some(Severity::Critical));
        assert_eq!(judge("options\trw\nunreadable\thead: x: Input/output error"), Some(Severity::Critical));
        assert_eq!(judge("options\trw\nerrors\t1\t86400"), Some(Severity::Warning));
    }

    #[test]
    fn a_second_disk_of_clickhouse_may_be_on_the_root_disk_only_when_it_was_meant_to() {
        let desk = Desk::default();
        let at = desk.at();
        let node = keephouse_core::Node {
            data_disks: Some(vec![keephouse_core::DataDisk {
                id: "vol-1".into(),
                kind: keephouse_core::DiskKind::Network,
                dies_with_node: false,
                created_at: None,
                from_snapshot: None,
            }]),
            ..at.node.clone()
        };
        let judge = |is_default, has_tables, text: &str| {
            let place = Place { path: "/mnt/x/".into(), is_default, has_tables };
            on_root(&At { node: &node, ..at }, &place, String::new(), &Facts::parse(text)).map(|f| f.severity)
        };
        let fstab = "fstab\t/mnt/x\tLABEL=x\tnofail";
        assert_eq!(
            (judge(true, true, ""), judge(false, true, "")),
            (Some(Severity::Critical), Some(Severity::Warning))
        );
        assert_eq!((judge(false, false, ""), judge(false, false, fstab)), (None, Some(Severity::Critical)));
        assert_eq!(judge(false, true, "fstab\t/\tLABEL=root\tdefaults"), Some(Severity::Warning));
    }

    #[test]
    fn a_disk_with_two_paths_is_reported_once_and_a_missing_number_is_no_answer() {
        let desk = Desk::default();
        let judge = |text: &str| judge_os_disks(&desk.at(), &Facts::parse(text), &["/var/lib/clickhouse/"]);
        let root = "disk\t1\t/\t100000000000\t5000000000\t1000\t900\n\
            disk\t1\t/var/log\t100000000000\t5000000000\t1000\t900\nholds\t1\t70000000000\t/var/crash\n\
            holds\t2\t80000000000\t/var/log/journal";
        let findings = judge(root).unwrap();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].evidence, ["4.7 GiB free of 93.1 GiB", "/var/crash holds 65.2 GiB"]);
        // A tenth of a huge disk is plenty, and node/disk-space judges the data disk.
        assert_eq!(judge("disk\t1\t/\t1000000000000\t50000000000\t0\t0"), Some(vec![]));
        let data = "disk\t1\t/var/lib/clickhouse\t100000000000\t1000000000\t0\t0";
        assert_eq!(judge(data), Some(vec![]));
        // On a machine with Keeper only, nothing else looks at it.
        assert_eq!(judge_os_disks(&desk.at(), &Facts::parse(data), &[]).map(|findings| findings.len()), Some(1));
        assert_eq!(judge("disk\t1\t/\t100000000000\t\t0\t0"), None);
        assert_eq!(judge(""), None);
    }
}
