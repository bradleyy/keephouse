//! Reading what Keeper prints. Anything unexpected is an error, never a guess.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::keeper::{Member, MemberRole, MemberStatus, Versioned};

/// The lines of `/keeper/config`: `server.<id>=<host>:<port>;<participant|learner>;<priority>`.
pub fn members(text: &str) -> Result<Vec<Member>, String> {
    let members: Vec<Member> = text
        .lines()
        .map(|line| member(line).ok_or_else(|| format!("the member list has the line `{line}`")))
        .collect::<Result<_, _>>()?;
    let ids: BTreeSet<u32> = members.iter().map(|m| m.id).collect();
    if members.is_empty() || ids.len() != members.len() {
        return Err(format!("the member list makes no sense: `{}`", text.trim().replace('\n', " ")));
    }
    Ok(members)
}

fn member(line: &str) -> Option<Member> {
    let (id, rest) = line.strip_prefix("server.")?.split_once('=')?;
    let mut parts = rest.split(';');
    let (host, port) = parts.next()?.rsplit_once(':')?;
    let votes = match parts.next()? {
        "participant" => true,
        "learner" => false,
        _ => return None,
    };
    let _priority: i32 = parts.next()?.parse().ok()?;
    if host.is_empty() || parts.next().is_some() {
        return None;
    }
    Some(Member { id: id.parse().ok()?, host: host.into(), raft_port: port.parse().ok()?, votes })
}

/// How Keeper takes a new member.
pub fn member_spec(member: &Member) -> String {
    let kind = if member.votes { "participant" } else { "learner" };
    format!("server.{}={}:{};{kind}", member.id, member.host, member.raft_port)
}

fn table(text: &str, separator: char) -> BTreeMap<&str, &str> {
    text.lines().filter_map(|line| line.split_once(separator)).collect()
}

/// What `mntr`, `conf`, `srvr` and `stat` say while there is no leader. `envi`, `lgif` and `ruok` answer as ever.
pub const NOT_SERVING: &str = "This instance is not currently serving requests";

/// Put a status together from the answers to these four words.
pub fn status(mntr: &str, conf: &str, envi: &str, lgif: &str, reconfiguration: &str) -> Result<MemberStatus, String> {
    let state = table(mntr, '\t');
    let role = match state.get("zk_server_state").copied() {
        _ if mntr.trim() == NOT_SERVING => MemberRole::Waiting,
        Some("leader") => MemberRole::Leader,
        Some("follower") => MemberRole::Follower,
        Some("observer") => MemberRole::Observer,
        // A learner that its own configuration lists as one says this too. Only a leader counts followers.
        Some("standalone") if !state.contains_key("zk_followers") => MemberRole::Observer,
        Some("standalone") => MemberRole::Alone,
        other => return Err(format!("`mntr` gives the role {}", other.unwrap_or("nowhere"))),
    };
    // v26.8.74.6-lts-df796c77eb56
    let version = table(envi, '=').remove("clickhouse.keeper.version");
    let version = version.and_then(|v| v.strip_prefix('v')?.split('-').next()).filter(|v| !v.is_empty());
    let last_committed = table(lgif, '\t').remove("last_committed_log_idx").and_then(|index| index.parse().ok());
    Ok(MemberStatus {
        server_id: table(conf, '=').remove("server_id").and_then(|id| id.parse().ok()),
        role,
        last_committed: last_committed.ok_or("`lgif` gives no last_committed_log_idx")?,
        version: version.ok_or("`envi` gives no version")?.into(),
        reconfiguration_enabled: match reconfiguration {
            "true" | "yes" | "on" | "1" => Some(true),
            "false" | "no" | "off" | "0" => Some(false),
            _ => None,
        },
    })
}

/// Take apart the output of `get_stat; get; get_stat`. The data can hold any text, also lines that
/// look like a stat, so its place comes from its length and from the stat being the same on both
/// sides. `None` means the key changed in between.
pub fn versioned(text: &str) -> Option<Versioned> {
    let field = |name: &str| text.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(" = "));
    let length: usize = field("dataLength")?.parse().ok()?;
    let version: i64 = field("version")?.parse().ok()?;
    let around = text.len().checked_sub(length)?.checked_sub(1)?;
    let (before, rest) = text.split_at_checked(around / 2)?;
    let (data, after) = rest.split_at_checked(length)?;
    (after.strip_prefix('\n')? == before).then(|| Versioned { data: data.into(), version })
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIST: &str = "server.4=k4.ch.internal:9234;participant;1\nserver.12=10.0.0.7:9234;learner;0\n";

    #[test]
    fn the_member_list_is_read_in_full() {
        let member = |id, host: &str, votes| Member { id, host: host.into(), raft_port: 9234, votes };
        assert_eq!(members(LIST), Ok(vec![member(4, "k4.ch.internal", true), member(12, "10.0.0.7", false)]));
        assert_eq!(member_spec(&member(4, "k4", true)), "server.4=k4:9234;participant");
        assert_eq!(member_spec(&member(5, "k5", false)), "server.5=k5:9234;learner");
    }

    #[test]
    fn a_member_list_that_is_not_understood_is_an_error() {
        for bad in [
            "",
            "\n",
            "server.4=k4:9234;participant",
            "server.4=k4:9234;voter;1",
            "server.4=k4;participant;1",
            "server.4=:9234;participant;1",
            "server.x=k4:9234;participant;1",
            "server.4=k4:99999;participant;1",
            "server.4=k4:9234;participant;1;more",
            "server.4=k4:9234;participant;1\nserver.4=k5:9234;participant;1",
            "server.4=k4:9234;participant;1\nnode exists",
        ] {
            assert!(members(bad).is_err(), "{bad:?}");
        }
    }

    const MNTR: &str = "zk_version\tv26.12.5.12-stable-ed34b36b\nzk_avg_latency\t0\nzk_server_state\tfollower\n";
    const ENVI: &str = "Environment:\nclickhouse.keeper.version=v26.12.5.12-stable-ed34b36b\nhost.name=k4\n";
    const LGIF: &str = "first_log_idx\t1\nlast_log_idx\t9\nlast_committed_log_idx\t7\nleader_committed_log_idx\t9\n";
    const CONF: &str = "server_id=3\ntcp_port=9181\n";

    #[test]
    fn a_status_needs_every_part() {
        let read = status(MNTR, CONF, ENVI, LGIF, "true").unwrap();
        assert_eq!((read.role, read.last_committed, read.version.as_str()), (MemberRole::Follower, 7, "26.12.5.12"));
        assert_eq!((read.server_id, read.reconfiguration_enabled), (Some(3), Some(true)));
        assert_eq!(status(MNTR, CONF, ENVI, LGIF, "unknown").unwrap().reconfiguration_enabled, None);
        assert_eq!(status(MNTR, "tcp_port=9181\n", ENVI, LGIF, "true").unwrap().server_id, None);
        assert!(status(&MNTR.replace("follower", "resting"), CONF, ENVI, LGIF, "true").is_err());
        assert!(status("", CONF, ENVI, LGIF, "true").is_err());
        assert!(status(MNTR, CONF, "host.name=k4\n", LGIF, "true").is_err());
        assert!(status(MNTR, CONF, ENVI, "last_committed_log_idx\t\n", "true").is_err());
        let alone = MNTR.replace("follower", "standalone");
        let role = |mntr: &str| status(mntr, CONF, ENVI, LGIF, "true").unwrap().role;
        assert_eq!(role(&alone), MemberRole::Observer);
        assert_eq!(role(&format!("{alone}zk_followers\t0\n")), MemberRole::Alone);
    }

    #[test]
    fn a_keeper_without_a_leader_waits() {
        let read = status(NOT_SERVING, NOT_SERVING, ENVI, LGIF, "true").unwrap();
        assert_eq!((read.role, read.server_id, read.last_committed), (MemberRole::Waiting, None, 7));
        assert_eq!(read.version, "26.12.5.12");
    }

    fn stat(version: u32, length: usize) -> String {
        format!(
            "cZxid = 9\nmZxid = 1{version}\nversion = {version}\ncversion = 0\ndataLength = {length}\nnumChildren = 0\n"
        )
    }

    #[test]
    fn data_that_looks_like_a_stat_is_still_data() {
        for data in ["", "plain", "\n", "x\n\n", "日本", "version = 9\ndataLength = 1\n", &stat(3, 4)] {
            let text = format!("{0}{data}\n{0}", stat(3, data.len()));
            assert_eq!(versioned(&text), Some(Versioned { data: data.into(), version: 3 }), "{data:?}");
        }
    }

    #[test]
    fn a_key_that_changes_while_it_is_read_is_noticed() {
        assert_eq!(versioned(&format!("{}new\n{}", stat(3, 3), stat(4, 3))), None);
        assert_eq!(versioned(&format!("{}longer\n{}", stat(3, 3), stat(4, 6))), None);
        assert_eq!(versioned(&format!("{}new\n", stat(3, 3))), None);
        assert_eq!(versioned(""), None);
    }
}
