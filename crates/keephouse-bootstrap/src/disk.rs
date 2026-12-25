use jiff::Timestamp;
use keephouse_core::{DataDisk, DiskKind, Error, NodeId, Refusal, Result};

use crate::file::NodeFile;
use crate::quote::plain;

/// The disk a new server keeps its data on.
///
/// The node formats a disk only when it is this machine's new disk **and** it is blank by every sign:
/// no partition, no signature known to `blkid` or `wipefs`, and only zeros at the start, the end and
/// some 260 places between. Reading cannot prove that a large disk is empty, so blank alone is never
/// enough. A machine that has had a data disk gets no new one: ClickHouse would start as the same replica
/// without its data, and answer `/ping`. When a format was cut off, by a reboot for example, the node
/// remembers that it had found the disk blank, and formats it again.
///
/// | on the disk | new disk | any other disk |
/// |---|---|---|
/// | blank | format | refuse |
/// | this node's data (its marker) | mount | mount |
/// | ClickHouse data without a marker | refuse | mount |
/// | an empty filesystem | mount | refuse |
/// | another node's data, an empty marker, or other files | refuse | refuse |
/// | anything else, or unreadable | refuse | refuse |
///
/// AWS says that a new network disk reads as zeros or as pseudorandom data. In the second case the node
/// refuses a disk that is really new; launch again, or erase that disk by hand.
///
/// A new disk needs 20 GiB or more, because ClickHouse here refuses to write when less than 10 GiB are free.
///
/// After a refusal ClickHouse does not start, and the reason is in [`crate::DISK_REPORT`]. A local disk that
/// was erased by stopping the machine is refused as well: the node has to be replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Disk {
    /// A network disk that the launch creates. Its id is known only afterwards, so the node waits
    /// until it gets the [`format_permit`] for it. The launch has to give it the tag
    /// [`DISK`](keephouse_core::tags::DISK) `data`, or the provider does not say which disk it is.
    New,
    /// A network disk that already holds this node's data, moved from another machine. Never formatted.
    ///
    /// On a machine that keephouse did not set up, `clickhouse` often has another user id than 9000. The new
    /// node then gives all files of that user to its own `clickhouse`, once, before the server starts. That
    /// takes some seconds for each million files. To go back to the old machine, do the same there.
    Existing { id: String },
    /// Disks that are part of the machine. Several are joined to one RAID 0. They are new until the machine
    /// has mounted them once, and never again.
    Local { count: u8 },
}

/// Permission for one machine to format one network disk, for [`Disk::New`]. The node uses it once and
/// deletes it.
///
/// The provider has to show that the launch of this machine created the disk, and created it empty: this is
/// the proof the node relies on. `began` is when the operation that launched the machine began, also when
/// this is a later run of it. Writing the same permit again after a crash is safe, because the node still
/// refuses a disk that is not blank. A node that has had a data disk ignores it: when that disk is lost,
/// replace the node.
///
/// # Errors
/// [`Error::Refused`] with the rule `not-a-new-disk` when the disk is older than the operation or came from
/// a snapshot, and when the provider does not say. [`Error::Config`] for a local disk, which needs no permit,
/// and for ids that are not plain.
pub fn format_permit(machine: &NodeId, disk: &DataDisk, began: Timestamp) -> Result<NodeFile> {
    if disk.kind == DiskKind::Local {
        return Err(Error::Config(format!("disk {} is part of machine {machine} and needs no permit", disk.id)));
    }
    let doubt = match (disk.created_at, disk.from_snapshot) {
        (None, _) => "the provider does not say when it was made".to_owned(),
        (Some(made), _) if made <= began => {
            format!("it was made at {made}, and by the clock of this computer the operation began only at {began}")
        }
        (_, None) => "the provider does not say whether it was made from a snapshot".to_owned(),
        (_, Some(true)) => "it was made from a snapshot".to_owned(),
        (_, Some(false)) => {
            let machine = plain("machine id", machine.as_str(), "-")?;
            let disk = plain("disk id", &disk.id, "-")?;
            let text = format!("machine={machine}\ndisk={disk}\n");
            return Ok(NodeFile::private("/var/lib/keephouse/format-permit", text));
        }
    };
    let reason = format!("disk {} of machine {machine} may not be new, so it is not formatted: {doubt}", disk.id);
    Err(Refusal::new("not-a-new-disk", reason)
        .with_fix(
            "Look at what is on the disk, and at the clock of this computer. If nobody needs the disk, give up this \
             machine and launch another one",
        )
        .into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BEGAN: &str = "2026-12-24T10:00:00Z";

    fn at(time: &str) -> Timestamp {
        time.parse().unwrap()
    }

    fn new_disk(id: &str) -> DataDisk {
        DataDisk {
            id: id.into(),
            kind: DiskKind::Network,
            dies_with_node: false,
            created_at: Some(at("2026-12-24T10:00:01Z")),
            from_snapshot: Some(false),
        }
    }

    fn permit(machine: &str, disk: &DataDisk) -> Result<NodeFile> {
        format_permit(&NodeId::new(machine), disk, at(BEGAN))
    }

    #[test]
    fn a_permit_names_one_machine_and_one_disk() {
        assert_eq!(permit("i-0a", &new_disk("vol-0b")).unwrap().contents, "machine=i-0a\ndisk=vol-0b\n");
    }

    #[test]
    fn a_disk_that_may_not_be_new_gets_no_permit() {
        let new = new_disk("vol-0b");
        for (disk, why) in [
            (DataDisk { created_at: None, ..new.clone() }, "does not say when"),
            (DataDisk { created_at: Some(at("2026-12-24T09:59:59Z")), ..new.clone() }, "made at 2026-12-24T09:59:59Z"),
            (DataDisk { created_at: Some(at(BEGAN)), ..new.clone() }, "began only at 2026-12-24T10:00:00Z"),
            (DataDisk { from_snapshot: None, ..new.clone() }, "does not say whether"),
            (DataDisk { from_snapshot: Some(true), ..new }, "from a snapshot"),
        ] {
            let Err(Error::Refused(refusals)) = permit("i-0a", &disk) else { panic!("{disk:?} got a permit") };
            assert_eq!((refusals.len(), refusals[0].rule.as_str()), (1, "not-a-new-disk"));
            assert!(refusals[0].reason.contains(why), "{}", refusals[0]);
        }
    }

    #[test]
    fn a_permit_cannot_carry_a_second_line() {
        assert!(permit("i-0a", &new_disk("vol-0b\ndisk=vol-0c")).is_err());
        assert!(permit("i-0a\nx", &new_disk("vol-0b")).is_err());
        let local = DataDisk { kind: DiskKind::Local, ..new_disk("nvme1n1") };
        assert!(permit("i-0a", &local).unwrap_err().to_string().contains("needs no permit"));
    }
}
