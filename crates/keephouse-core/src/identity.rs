//! What the tags of a machine say it is. A tag that is missing or odd is an error, never a guess:
//! a wrong guess here points an operation at the wrong replica.
//!
//! A provider that knows a value from elsewhere, such as the host name of a container, puts it among the tags first.

use std::collections::{BTreeMap, BTreeSet};

use crate::{ClusterName, Phase, Role, tags};

pub type Tags = BTreeMap<String, String>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub cluster: ClusterName,
    pub roles: BTreeSet<Role>,
    pub shard: Option<String>,
    pub replica: Option<String>,
    pub keeper_id: Option<u32>,
    pub host: String,
    pub phase: Phase,
    pub operation: Option<String>,
}

impl Identity {
    /// # Errors
    /// Every problem, not just the first, in words that name the tag.
    pub fn read(tags: &Tags) -> Result<Self, Vec<String>> {
        let mut problems = Vec::new();
        let roles = note(&mut problems, need(tags, tags::ROLES).and_then(roles)).unwrap_or_default();
        let mut only_with = |role: Role, key: &str| {
            if roles.is_empty() {
                return None; // The roles are the problem, and are reported already.
            }
            let value = if roles.contains(&role) {
                need(tags, key).map(Some)
            } else if tags.contains_key(key) {
                Err(format!("tag {key} is set, but {} does not say so", tags::ROLES))
            } else {
                Ok(None)
            };
            note(&mut problems, value).flatten()
        };
        let shard = only_with(Role::Server, tags::SHARD).map(str::to_owned);
        let replica = only_with(Role::Server, tags::REPLICA).map(str::to_owned);
        let keeper_id = only_with(Role::Keeper, tags::KEEPER_ID);
        let keeper_id = note(&mut problems, keeper_id.map(number).transpose()).flatten();
        let host = note(&mut problems, need(tags, tags::HOST).and_then(host_name)).unwrap_or_default();
        let cluster = note(&mut problems, need(tags, tags::CLUSTER)).unwrap_or_default();
        let phase = note(&mut problems, phase(tags)).unwrap_or_default();
        if !problems.is_empty() {
            return Err(problems);
        }
        // Clearing a tag leaves it empty where a provider cannot delete one.
        let operation = tags.get(tags::OP_ID).filter(|id| !id.is_empty()).cloned();
        let (cluster, host) = (ClusterName::new(cluster), host.to_owned());
        Ok(Self { cluster, roles, shard, replica, keeper_id, host, phase, operation })
    }
}

fn note<T>(problems: &mut Vec<String>, value: Result<T, String>) -> Option<T> {
    value.map_err(|problem| problems.push(problem)).ok()
}

fn need<'a>(tags: &'a Tags, key: &str) -> Result<&'a str, String> {
    match tags.get(key).map(String::as_str) {
        None => Err(format!("tag {key} is missing")),
        Some(value) if value.is_empty() || value.trim() != value || value.contains(char::is_control) => {
            Err(format!("tag {key} is {value:?}: it is empty or has stray spaces"))
        }
        Some(value) => Ok(value),
    }
}

/// `server`, `keeper`, or both joined with `+`.
fn roles(value: &str) -> Result<BTreeSet<Role>, String> {
    let odd = || format!("tag {} is {value:?}: use server, keeper or server+keeper", tags::ROLES);
    let mut roles = BTreeSet::new();
    for word in value.split('+') {
        let role = match word {
            "server" => Role::Server,
            "keeper" => Role::Keeper,
            _ => return Err(odd()),
        };
        if !roles.insert(role) {
            return Err(odd());
        }
    }
    Ok(roles)
}

fn number(value: &str) -> Result<u32, String> {
    let number = value.parse::<u32>().ok().filter(|n| n.to_string() == value);
    number.ok_or_else(|| format!("tag {} is {value:?}: it must be a plain number", tags::KEEPER_ID))
}

fn host_name(value: &str) -> Result<&str, String> {
    let fine = value.chars().all(|c| c.is_ascii_alphanumeric() || "-._".contains(c));
    fine.then_some(value).ok_or_else(|| format!("tag {} is {value:?}: that is not a host name", tags::HOST))
}

fn phase(tags: &Tags) -> Result<Phase, String> {
    match tags.get(tags::OP_PHASE).map(String::as_str) {
        None | Some("" | "active") => Ok(Phase::Active),
        Some("joining") => Ok(Phase::Joining),
        Some("retiring") => Ok(Phase::Retiring),
        Some(odd) => Err(format!("tag {} is {odd:?}: use joining, active or retiring", tags::OP_PHASE)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tags(list: &[(&str, &str)]) -> Tags {
        let base = [
            (tags::CLUSTER, "prod"),
            (tags::ROLES, "server+keeper"),
            (tags::SHARD, "1"),
            (tags::REPLICA, "a"),
            (tags::KEEPER_ID, "2"),
            (tags::HOST, "ch-1a.prod.internal"),
        ];
        base.iter().chain(list).map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
    }

    fn problems(tags: &Tags) -> Vec<String> {
        Identity::read(tags).expect_err("the tags should be refused")
    }

    #[test]
    fn complete_tags_are_read_as_they_are() {
        let read = Identity::read(&tags(&[(tags::OP_PHASE, "retiring"), (tags::OP_ID, "op-7")])).unwrap();
        assert_eq!(read.roles, BTreeSet::from([Role::Server, Role::Keeper]));
        assert_eq!((read.shard.as_deref(), read.replica.as_deref(), read.keeper_id), (Some("1"), Some("a"), Some(2)));
        assert_eq!((read.phase, read.operation.as_deref()), (Phase::Retiring, Some("op-7")));
        assert_eq!(Identity::read(&tags(&[])).unwrap().phase, Phase::Active);
        let cleared = Identity::read(&tags(&[(tags::OP_PHASE, ""), (tags::OP_ID, "")])).unwrap();
        assert_eq!((cleared.phase, cleared.operation), (Phase::Active, None));
    }

    #[test]
    fn a_missing_tag_is_named() {
        for key in [tags::CLUSTER, tags::ROLES, tags::SHARD, tags::REPLICA, tags::KEEPER_ID, tags::HOST] {
            let mut tags = tags(&[]);
            tags.remove(key);
            assert_eq!(problems(&tags), [format!("tag {key} is missing")]);
        }
        assert_eq!(problems(&tags(&[(tags::HOST, " "), (tags::SHARD, "")])).len(), 2, "all problems at once");
    }

    #[test]
    fn an_odd_tag_is_an_error() {
        for (key, value) in [
            (tags::ROLES, "Server"),
            (tags::ROLES, "server+server"),
            (tags::ROLES, "server,keeper"),
            (tags::ROLES, "server+"),
            (tags::KEEPER_ID, "+2"),
            (tags::KEEPER_ID, "02"),
            (tags::KEEPER_ID, "two"),
            (tags::SHARD, "1 "),
            (tags::HOST, "ch 1"),
            (tags::HOST, "ch-1;reboot"),
            (tags::OP_PHASE, "Joining"),
        ] {
            let found = problems(&tags(&[(key, value)]));
            assert!(found.len() == 1 && found[0].contains(key), "{key}={value}: {found:?}");
        }
    }

    #[test]
    fn a_tag_that_contradicts_the_roles_is_an_error() {
        assert_eq!(problems(&tags(&[(tags::ROLES, "keeper")])).len(), 2, "shard and replica on a Keeper-only node");
        assert!(problems(&tags(&[(tags::ROLES, "server")]))[0].contains(tags::KEEPER_ID));
    }
}
