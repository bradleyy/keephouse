//! Decides which statements bring the schema of one node up to that of another.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use keephouse_core::sql::ident;
use keephouse_core::{Error, Refusal, Result};
use serde::{Deserialize, Serialize};

use crate::definition::{self, Right};
use crate::diff::hidden_value_differs;
use crate::inventory::{Inventory, Key, Kind, Object, Secrets, Stored, is_supported};

/// The end of the name under which an old Distributed table waits until its rows are sent.
pub(crate) const SET_ASIDE: &str = ".keephouse";

/// Engines whose tables keep nothing on the node, so a new definition can take their place at once.
/// Most [`CONSUMERS`] are not here, for the reasons in [`why_not_replaced`].
const KEEPS_NOTHING: [&str; 7] = ["Kafka", "Merge", "MongoDB", "MySQL", "Null", "PostgreSQL", "Redis"];

/// Engines that start to take messages away from others as soon as a view reads from them.
const CONSUMERS: [&str; 7] = ["AzureQueue", "FileLog", "Kafka", "NATS", "Pulsar", "RabbitMQ", "S3Queue"];

/// What replacing such a table would do to its messages.
fn why_not_replaced(engine: &str) -> &'static str {
    match engine {
        "RabbitMQ" => {
            "dropping the old table deletes its queue with the messages in it, unless somebody else reads from it right \
             then"
        }
        "NATS" => "NATS forgets the messages that arrive while the tables change places",
        "AzureQueue" | "FileLog" | "Kafka" | "S3Queue" => "a new table could read again what the old one has read",
        _ => "that could lose messages or read them twice",
    }
}

/// The statements that bring one node up to another, in order.
///
/// It creates what is missing and replaces what differs and holds no rows. What only the target has
/// is reported and never dropped. Statements are shown with `[HIDDEN]` for secrets.
///
/// A table that reads from a queue, such as RabbitMQ or NATS, is created where it is missing. One that
/// is there and differs is not replaced: it is in `left`, with the reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub source: String,
    pub target: String,
    pub steps: Vec<Step>,
    /// What no statement can put right without risk.
    pub left: Vec<Left>,
    /// What the target has and the source does not, and what does nothing by itself, such as a table.
    pub extra: Vec<Left>,
    /// Tables a Replicated database still has to bring. Only the database can create them.
    #[serde(skip)]
    pub(crate) awaited: BTreeSet<Key>,
    /// `None` for everything.
    #[serde(skip)]
    chosen: Option<BTreeSet<Key>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    #[serde(flatten)]
    pub key: Key,
    pub statements: Vec<String>,
    /// The definition is read again just before it is sent, this time with its secrets.
    pub sends_secret: bool,
    #[serde(skip)]
    pub(crate) how: How,
    /// The user or role this gives a right to, or takes one from.
    #[serde(skip)]
    pub(crate) grantee: Option<Key>,
}

/// Something in which the target still differs from the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Left {
    #[serde(flatten)]
    pub key: Key,
    pub reason: String,
    pub fix: Option<String>,
}

/// How a definition of the source becomes statements for the target.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum How {
    /// Send the statements of the step as they are.
    #[default]
    AsShown,
    Create,
    CreateIn(String),
    Alter,
    Replace,
    /// The old definition decides which keys go.
    AlterCollection(String),
    ModifyQuery,
    /// Put a new Distributed table in the place of the old one, and drop that once its rows are sent.
    SetAside,
    /// The same, after a run that ended when the new one was only created.
    ExchangeAside,
    /// The end of the same. The key is the old table.
    DropAside,
}

impl How {
    pub(crate) fn statements(&self, key: &Key, text: &str) -> Vec<String> {
        let database = key.database.as_deref().unwrap_or_default();
        match self {
            Self::AsShown => vec![text.to_owned()],
            Self::Create => vec![definition::without_first_append(&definition::with_replica_macro(text))],
            Self::CreateIn(storage) => vec![definition::in_storage(text, storage)],
            Self::Alter => vec![definition::altered(text)],
            Self::Replace => vec![definition::or_replace(text)],
            Self::AlterCollection(old) => vec![definition::altered_collection(text, old)],
            Self::ModifyQuery => {
                let name = table_name(database, &key.name);
                vec![format!("ALTER TABLE {name} MODIFY QUERY {}", definition::query(text))]
            }
            Self::SetAside | Self::ExchangeAside => {
                let aside = format!("{}{SET_ASIDE}", key.name);
                let (table, old) = (table_name(database, &key.name), table_name(database, &aside));
                let mut all = Vec::new();
                if *self == Self::SetAside {
                    all.push(definition::renamed(text, database, &aside));
                }
                all.push(format!("EXCHANGE TABLES {table} AND {old}"));
                all.extend(send_and_drop(&old));
                all
            }
            Self::DropAside => send_and_drop(&table_name(database, &key.name)).into(),
        }
    }

    /// The table the last statement drops.
    pub(crate) fn dropped(&self, key: &Key) -> Option<Key> {
        let name = match self {
            Self::SetAside | Self::ExchangeAside => format!("{}{SET_ASIDE}", key.name),
            Self::DropAside => key.name.clone(),
            _ => return None,
        };
        Some(Key { name, ..key.clone() })
    }
}

/// An `INSERT` that began before the tables changed places still writes to the old one. A detach
/// with `SYNC` waits until nobody uses the table, so after it no more rows come in.
fn send_and_drop(table: &str) -> [String; 4] {
    [
        format!("DETACH TABLE {table} SYNC"),
        format!("ATTACH TABLE {table}"),
        format!("SYSTEM FLUSH DISTRIBUTED {table}"),
        format!("DROP TABLE {table}"),
    ]
}

/// An old Distributed table that [`How::SetAside`] made room for, or the new one before that.
fn is_set_aside(object: &Object) -> bool {
    object.key.kind == Kind::Table
        && object.engine.as_deref() == Some("Distributed")
        && object.key.name.ends_with(SET_ASIDE)
}

fn table_name(database: &str, name: &str) -> String {
    format!("{}.{}", ident(database), ident(name))
}

/// When a step runs, compared with the others.
///
/// Users come with their policies and limits before their grants, and a role has all of its rights
/// and revokes before anybody gets it. Only a user or role that is new to the target can have more
/// than the source allows, between a `GRANT` and the `REVOKE` that limits it. Views come before the
/// queues they read from, because a queue hands out messages as soon as its first view exists, and the
/// other views would miss them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Rank {
    Resource,
    Workload,
    Function,
    NamedCollection,
    Role,
    Profile,
    RoleSettings,
    /// Of a role with the name of a user. Once that user exists, `TO name` means the user.
    GrantToRole,
    User,
    ProfileSettings,
    RowPolicy,
    Quota,
    Grant,
    Membership,
    Database,
    Rename,
    Table,
    Dictionary,
    /// Its defaults ask a dictionary or a Join table.
    DependentTable,
    /// Waits until the tables of a Replicated database are there. They may need those above.
    ReplicatedDatabase,
    /// Reads from and writes to other tables only.
    Proxy,
    View,
    MaterializedView,
    /// Runs its query at once.
    RefreshableView,
    Consumer,
    Handler,
}

fn rank(object: &Object) -> Rank {
    let engine = object.engine.as_deref().unwrap_or_default();
    match object.key.kind {
        Kind::Resource => Rank::Resource,
        Kind::Workload => Rank::Workload,
        Kind::Function => Rank::Function,
        Kind::NamedCollection => Rank::NamedCollection,
        Kind::Role => Rank::RoleSettings,
        Kind::SettingsProfile => Rank::ProfileSettings,
        Kind::User => Rank::User,
        Kind::RowPolicy => Rank::RowPolicy,
        Kind::Quota => Rank::Quota,
        Kind::Grant => Rank::Grant,
        Kind::Database => Rank::Database,
        Kind::Table | Kind::InnerTable if CONSUMERS.contains(&engine) => Rank::Consumer,
        Kind::Table | Kind::InnerTable if ["Buffer", "Distributed", "Merge"].contains(&engine) => Rank::Proxy,
        Kind::Table | Kind::InnerTable if object.table.as_ref().is_some_and(|t| t.loads_after_others) => {
            Rank::DependentTable
        }
        Kind::Table | Kind::InnerTable => Rank::Table,
        Kind::Dictionary => Rank::Dictionary,
        Kind::View => Rank::View,
        Kind::MaterializedView if definition::is_refreshable(&object.definition) => Rank::RefreshableView,
        Kind::MaterializedView => Rank::MaterializedView,
        Kind::Handler => Rank::Handler,
    }
}

impl Plan {
    /// # Errors
    /// Every reason not to copy at all: the nodes are not replicas of one shard, a version is too
    /// old, or a definition has a secret that cannot be sent.
    pub fn new(source: &Inventory, target: &Inventory, secrets: Secrets) -> Result<Self> {
        Self::make(source, target, secrets, None)
    }

    /// The plan for `chosen` objects alone. Whatever else differs is not mentioned.
    ///
    /// A user or role brings its grants, and a grant stands for its user or role. A view brings its inner
    /// table. Nothing else brings what it needs: without its database, a table is
    /// [left](crate::Report::left).
    ///
    /// # Errors
    /// As for [`Plan::new`], though only the secrets of chosen objects count.
    pub fn only(source: &Inventory, target: &Inventory, secrets: Secrets, chosen: &BTreeSet<Key>) -> Result<Self> {
        Self::make(source, target, secrets, Some(chosen))
    }

    pub(crate) fn make(
        source: &Inventory,
        target: &Inventory,
        secrets: Secrets,
        chosen: Option<&BTreeSet<Key>>,
    ) -> Result<Self> {
        let mut refusals = mismatches(source, target);
        let grantee = |key: &Key| source.get(key).or_else(|| target.get(key))?.grantee.clone();
        let mut planner = Planner {
            source,
            target,
            chosen: chosen.map(|keys| keys.iter().map(|key| grantee(key).unwrap_or_else(|| key.clone())).collect()),
            steps: Vec::new(),
            left: Vec::new(),
            extra: Vec::new(),
            awaited: BTreeSet::new(),
            moving: BTreeSet::new(),
        };
        planner.run();
        let Planner { mut steps, mut left, extra, awaited, chosen, .. } = planner;
        steps.sort_by_key(|(rank, _)| *rank);
        left.sort_by(|a, b| a.key.cmp(&b.key));
        let steps: Vec<Step> = steps.into_iter().map(|(_, step)| step).collect();
        refusals.extend(unsendable(&steps, source, secrets));
        if !refusals.is_empty() {
            return Err(Error::Refused(refusals));
        }
        Ok(Self { source: source.node.clone(), target: target.node.clone(), steps, left, extra, awaited, chosen })
    }

    pub(crate) fn wants(&self, key: &Key) -> bool {
        is_chosen(self.chosen.as_ref(), key)
    }
}

/// What an earlier run set aside belongs to its table, and an inner table to its view.
fn is_chosen(chosen: Option<&BTreeSet<Key>>, key: &Key) -> bool {
    let Some(chosen) = chosen else { return true };
    let whole = Key {
        kind: if key.kind == Kind::InnerTable { Kind::MaterializedView } else { key.kind },
        name: key.name.strip_suffix(SET_ASIDE).unwrap_or(&key.name).to_owned(),
        ..key.clone()
    };
    chosen.contains(key) || chosen.contains(&whole)
}

fn mismatches(source: &Inventory, target: &Inventory) -> Vec<Refusal> {
    let mut no = Vec::new();
    for node in [source, target] {
        if !is_supported(&node.version) {
            let reason = format!("{} runs ClickHouse {}, and copying needs 26.3 or newer", node.node, node.version);
            no.push(Refusal::new("old-server", reason).with_fix("Upgrade it first"));
        }
    }
    if source.shard != target.shard {
        let shard = |node: &Inventory| node.shard.clone().unwrap_or_else(|| "none".into());
        let reason = format!(
            "the `shard` macro of {} is {}, and that of {} is {}",
            source.node,
            shard(source),
            target.node,
            shard(target)
        );
        no.push(
            Refusal::new("other-shard", reason)
                .with_fix("Copy from a replica of the same shard, or correct the macro on the target"),
        );
    }
    if source.replica.is_some() && source.replica == target.replica {
        let reason = format!(
            "{} and {} both call themselves replica {}",
            source.node,
            target.node,
            source.replica.as_deref().unwrap_or_default()
        );
        no.push(Refusal::new("same-replica-name", reason).with_fix("Give each node its own `replica` macro"));
    }
    no
}

fn unsendable(steps: &[Step], source: &Inventory, secrets: Secrets) -> Option<Refusal> {
    let objects: BTreeSet<String> = steps.iter().filter(|s| s.sends_secret).map(|s| s.key.to_string()).collect();
    if objects.is_empty() {
        return None;
    }
    let list = objects.into_iter().collect::<Vec<_>>().join(", ");
    let by_hand = "or create these on the target yourself and run the command again";
    let (rule, reason, fix) = match (secrets, &source.secrets_withheld) {
        (Secrets::Avoid, _) => (
            "secret-in-transit",
            format!("these contain passwords, and this run does not read or send any: {list}"),
            format!("Allow it for a connection that keeps no record of them, {by_hand}"),
        ),
        (Secrets::Send, Some(why)) => (
            "secret-hidden",
            format!("the passwords in these cannot be read, because {why}: {list}"),
            format!("Do that, {by_hand}"),
        ),
        (Secrets::Send, None) => return None,
    };
    Some(Refusal::new(rule, reason).with_fix(fix))
}

struct Planner<'a> {
    source: &'a Inventory,
    target: &'a Inventory,
    /// `None` for everything.
    chosen: Option<BTreeSet<Key>>,
    steps: Vec<(Rank, Step)>,
    left: Vec<Left>,
    extra: Vec<Left>,
    awaited: BTreeSet<Key>,
    /// Names that get another object in this pass. The next one compares what is there then.
    moving: BTreeSet<Key>,
}

impl<'a> Planner<'a> {
    fn run(&mut self) {
        let source = self.source;
        self.renames();
        for object in &source.objects {
            let is_from_database = object.key.kind >= Kind::Table
                && object.key.database.as_ref().is_some_and(|d| source.is_replicated_database(d));
            // Handled together: a Replicated database brings its own tables, and the lines of one
            // grantee depend on each other.
            if is_from_database
                || object.key.kind == Kind::Grant
                || is_set_aside(object)
                || self.is_moving(&object.key)
                || !self.wants(&object.key)
            {
                continue;
            }
            match self.target.get(&object.key) {
                None => self.missing(object),
                Some(existing) => self.existing(object, existing),
            }
        }
        self.replicated_databases();
        self.grants();
        self.set_aside();
        self.extras();
        self.unknown();
    }

    fn wants(&self, key: &Key) -> bool {
        is_chosen(self.chosen.as_ref(), key)
    }

    /// Chosen objects that the source does not have, unless the target has them and that is reported.
    fn unknown(&mut self) {
        let is_known = |key: &&Key| {
            self.source.get(key).is_some() || self.left.iter().chain(&self.extra).any(|left| left.key == **key)
        };
        let unknown: Vec<Key> = self.chosen.iter().flatten().filter(|key| !is_known(key)).cloned().collect();
        for key in unknown {
            self.leave(&key, format!("{} does not have it", self.source.node), "Choose something that is there");
        }
    }

    fn step(&mut self, rank: Rank, object: &Object, how: How) {
        self.steps.push((
            rank,
            Step {
                key: object.key.clone(),
                statements: how.statements(&object.key, &object.definition),
                sends_secret: object.hides_secret,
                how,
                grantee: None,
            },
        ));
    }

    fn leave(&mut self, key: &Key, reason: impl Into<String>, fix: impl Into<String>) {
        self.left.push(Left { key: key.clone(), reason: reason.into(), fix: Some(fix.into()) });
    }

    /// Tables the target has under another name. A copy has the UUID of its original.
    fn renames(&mut self) {
        let (source, target) = (self.source, self.target);
        let by_uuid: HashMap<&str, &Object> =
            target.objects.iter().filter_map(|object| Some((object.uuid.as_deref()?, object))).collect();
        for object in &source.objects {
            let Some(old) = object.uuid.as_deref().and_then(|id| by_uuid.get(id)) else { continue };
            let (new, old) = (&object.key, &old.key);
            let in_replicated = new.database.as_ref().is_some_and(|d| source.is_replicated_database(d))
                || old.database.as_ref().is_some_and(|d| target.is_replicated_database(d));
            // An inner table goes with its view, and a table put aside keeps the old UUID.
            if new == old
                || new.kind != old.kind
                || new.kind == Kind::InnerTable
                || old.name.ends_with(SET_ASIDE)
                || in_replicated
                || !(self.wants(new) || self.wants(old))
                || self.is_moving(new)
                || self.is_moving(old)
            {
                continue;
            }
            let name = |key: &Key| match &key.database {
                Some(database) => table_name(database, &key.name),
                None => ident(&key.name),
            };
            let (from, to) = (name(old), name(new));
            let (one, many) = match new.kind {
                Kind::Database => ("DATABASE", ""),
                Kind::Dictionary => ("DICTIONARY", "DICTIONARIES"),
                _ => ("TABLE", "TABLES"),
            };
            let statement = if target.get(new).is_none() && self.occupant(new).is_none() {
                format!("RENAME {one} {from} TO {to}")
            } else if target.get(new).is_some() && new.kind != Kind::Database {
                format!("EXCHANGE {many} {from} AND {to}")
            } else {
                continue;
            };
            let rank = if new.kind == Kind::Database { Rank::Database } else { Rank::Rename };
            self.as_shown(rank, new, vec![statement]);
            self.moving.extend([new.clone(), old.clone()]);
        }
    }

    fn is_moving(&self, key: &Key) -> bool {
        let database = key.database.as_ref().filter(|_| key.kind >= Kind::Table);
        self.moving.contains(key) || database.is_some_and(|d| self.moving.contains(&Key::new(Kind::Database, d)))
    }

    /// Something of another kind that has this name on the target: a table where the source has a
    /// view, or one that is detached.
    fn occupant(&self, key: &Key) -> Option<Key> {
        const SHARE_NAMES: [Kind; 4] = [Kind::Table, Kind::Dictionary, Kind::View, Kind::MaterializedView];
        if !SHARE_NAMES.contains(&key.kind) {
            return None;
        }
        let other = SHARE_NAMES
            .map(|kind| Key { kind, ..key.clone() })
            .into_iter()
            .find(|other| *other != *key && self.target.get(other).is_some());
        let is_detached = |d: &&Key| d.database == key.database && d.name == key.name;
        other.or_else(|| self.target.detached.iter().find(is_detached).cloned())
    }

    fn missing(&mut self, object: &Object) {
        let (key, target) = (&object.key, self.target);
        if let Some(other) = self.occupant(key) {
            let name = table_name(key.database.as_deref().unwrap_or_default(), &key.name);
            return match target.get(&other) {
                None => self.leave(
                    key,
                    format!("it is detached on {}", target.node),
                    format!("Run ATTACH TABLE {name} there, and this command again"),
                ),
                // Its name is free in the next pass.
                Some(_) if self.is_moving(&other) => {}
                Some(other) => self.leave(
                    key,
                    format!("{} has a {} with this name", target.node, other.key.kind),
                    format!("If that one is not needed, run {} there, and then this command again", removal(other)),
                ),
            };
        }
        match key.kind {
            Kind::InnerTable => {
                let database = key.database.as_deref().unwrap_or_default();
                let view = Key::within(Kind::MaterializedView, database, &key.name);
                // Otherwise it comes with its view.
                if target.get(&view).is_some() && !self.is_moving(&view) {
                    self.leave(key, "its view exists without it", format!("Drop the view on {}", target.node));
                }
            }
            Kind::Role | Kind::SettingsProfile | Kind::User | Kind::RowPolicy | Kind::Quota => self.new_access(object),
            _ => self.step(rank(object), object, How::Create),
        }
    }

    fn new_access(&mut self, object: &Object) {
        if self.is_for_somebody_unclear(object) {
            return;
        }
        let in_keeper = object.stored == Stored::InKeeper;
        let storage = self.target.access_storages.iter().find(|(_, keeper)| *keeper == in_keeper);
        let how = match storage {
            Some((name, _)) => How::CreateIn(name.clone()),
            None if in_keeper => {
                let (source, target) = (&self.source.node, &self.target.node);
                return self.leave(
                    &object.key,
                    format!("{source} keeps it in Keeper, and {target} has no such storage"),
                    format!("Add <replicated> to user_directories on {target}, as on {source}"),
                );
            }
            None => How::Create,
        };
        let bare = definition::bare(&object.definition);
        let rank_of_bare = match object.key.kind {
            Kind::Role => Rank::Role,
            Kind::SettingsProfile => Rank::Profile,
            _ => return self.step(rank(object), object, how),
        };
        self.as_shown(rank_of_bare, &object.key, how.statements(&object.key, &bare));
        if bare != object.definition {
            self.step(rank(object), object, How::Alter);
        }
    }

    /// Leave a policy, quota or profile for `name` when a user and a role are both called that.
    /// ClickHouse prints the same for either, and takes it for the user.
    fn is_for_somebody_unclear(&mut self, object: &Object) -> bool {
        if ![Kind::RowPolicy, Kind::Quota, Kind::SettingsProfile].contains(&object.key.kind) {
            return false;
        }
        let everybody = || self.source.grantees.iter().chain(&self.target.grantees);
        let name = everybody().filter(|key| key.kind == Kind::User).map(|key| &key.name).find(|name| {
            everybody().any(|key| key.kind == Kind::Role && key.name == **name)
                && definition::applies_to(&object.definition, name)
        });
        let Some(name) = name.cloned() else { return false };
        self.leave(
            &object.key,
            format!(
                "it applies to {name}, and there are a user and a role of that name. ClickHouse does not say which"
            ),
            rename_role(&name),
        );
        true
    }

    fn existing(&mut self, object: &Object, old: &Object) {
        let place = |object: &Object| object.table.as_ref()?.replica.clone().map(|id| (id.keeper, id.path));
        if let (Some((_, here)), Some((_, there))) = (place(object), place(old))
            && place(object) != place(old)
        {
            let (source, target) = (&self.source.node, &self.target.node);
            return self.leave(
                &object.key,
                format!(
                    "the two do not share their rows: it is at {here} in Keeper on {source}, and at {there} on {target}"
                ),
                format!(
                    "Move any rows it alone has off {target}, run DROP TABLE … SYNC there, and then this command again"
                ),
            );
        }
        if object.normalized != old.normalized {
            self.different(object, old);
        } else if hidden_value_differs(object, old) {
            self.replace(object, old);
        }
    }

    fn different(&mut self, object: &Object, old: &Object) {
        let target = self.target.node.clone();
        let replicates = |o: &Object| o.table.as_ref().is_some_and(|t| t.replica.is_some());
        if replicates(object) && replicates(old) {
            return self.leave(
                &object.key,
                "its definition differs. Columns come through Keeper, so a change may still be on its way; settings \
                 and comments do not replicate",
                format!("If this stays, run the missing ALTER TABLE on {target}"),
            );
        }
        self.replace(object, old);
    }

    fn replace(&mut self, object: &Object, old: &Object) {
        let engine = object.engine.as_deref().unwrap_or_default();
        let old_engine = old.engine.as_deref().unwrap_or_default();
        let same_engine = engine == old_engine;
        if self.is_for_somebody_unclear(object) {
            return;
        }
        match object.key.kind {
            Kind::Role | Kind::SettingsProfile | Kind::User | Kind::RowPolicy => {
                self.step(rank(object), object, How::Alter);
            }
            Kind::NamedCollection => {
                self.step(rank(object), object, How::AlterCollection(old.definition.clone()));
            }
            Kind::Resource | Kind::Workload | Kind::Function | Kind::View | Kind::Dictionary => {
                self.step(rank(object), object, How::Replace);
            }
            Kind::Quota => {
                // Nothing refers to a quota, and an ALTER cannot take an interval away.
                let text = object.definition.replacen("CREATE QUOTA", "CREATE QUOTA OR REPLACE", 1);
                self.as_shown(Rank::Quota, &object.key, vec![text]);
            }
            Kind::MaterializedView if definition::only_queries_differ(&object.definition, &old.definition) => {
                self.step(rank(object), object, How::ModifyQuery);
            }
            Kind::MaterializedView => {
                self.leave_different(object, "replacing it would miss the rows inserted in between");
            }
            Kind::Table if same_engine && engine == "Distributed" => self.replace_distributed(object),
            Kind::Table
                if same_engine && KEEPS_NOTHING.contains(&engine) && !old.definition.contains("kafka_keeper_path") =>
            {
                self.step(rank(object), object, How::Replace);
            }
            Kind::Table if CONSUMERS.contains(&old_engine) => self.leave(
                &object.key,
                format!("its definition differs, and it is not copied, because {}", why_not_replaced(old_engine)),
                format!(
                    "If that does no harm, run {} on {}, and then this command again, which creates it",
                    removal(old),
                    self.target.node
                ),
            ),
            Kind::Table => self.leave_different(object, "replacing it could lose rows"),
            Kind::InnerTable => self.leave_different(object, "it holds the rows of its view"),
            Kind::Database => self.leave_different(object, "its tables cannot stay while it is replaced"),
            Kind::Handler | Kind::Grant => self.leave_different(object, "it can only be dropped and created again"),
        }
    }

    /// An earlier run may have ended anywhere between the statements that do this.
    fn replace_distributed(&mut self, object: &Object) {
        let database = object.key.database.as_deref().unwrap_or_default();
        let aside = Key::within(Kind::Table, database, format!("{}{SET_ASIDE}", object.key.name));
        match self.target.get(&aside) {
            None if !self.target.detached.contains(&aside) => self.step(rank(object), object, How::SetAside),
            Some(other) if !is_set_aside(other) => {
                self.leave_different(object, &format!("the name {} is taken, which this needs", aside.table()));
            }
            Some(new) if is_same_under_another_name(object, new) => {
                self.step(rank(object), object, How::ExchangeAside);
                self.moving.insert(aside);
            }
            // Its rows are sent first, and the next pass starts anew.
            _ => {}
        }
    }

    /// Distributed tables an earlier run could not finish with.
    fn set_aside(&mut self) {
        let target = self.target;
        for object in target.objects.iter().filter(|object| is_set_aside(object)) {
            if !self.is_moving(&object.key) && self.wants(&object.key) {
                self.step(Rank::Proxy, object, How::DropAside);
            }
        }
        for key in target.detached.iter().filter(|key| key.name.ends_with(SET_ASIDE)) {
            if !self.wants(key) {
                continue;
            }
            let name = table_name(key.database.as_deref().unwrap_or_default(), &key.name);
            self.as_shown(Rank::Proxy, key, vec![format!("ATTACH TABLE {name}")]);
        }
    }

    fn as_shown(&mut self, rank: Rank, key: &Key, statements: Vec<String>) {
        let step = Step { key: key.clone(), statements, sends_secret: false, how: How::AsShown, grantee: None };
        self.steps.push((rank, step));
    }

    fn leave_different(&mut self, object: &Object, why: &str) {
        self.leave(
            &object.key,
            format!("its definition differs, and {why}"),
            format!("Change it on {} by hand", self.target.node),
        );
    }

    fn replicated_databases(&mut self) {
        let (source, target) = (self.source, self.target);
        let databases = source.objects.iter().filter(|o| source.is_replicated_database(&o.key.name));
        for database in databases.filter(|o| o.key.kind == Kind::Database) {
            let name = &database.key.name;
            let is_inside =
                |object: &&Object| object.key.kind >= Kind::Table && object.key.database.as_ref() == Some(name);
            let differs =
                |object: &&Object| target.get(&object.key).is_none_or(|other| other.normalized != object.normalized);
            let missing = source.objects.iter().filter(is_inside).filter(differs);
            let dropped = target.objects.iter().filter(is_inside).filter(|object| source.get(&object.key).is_none());
            let awaited = missing.chain(dropped).map(|object| &object.key);
            let awaited: Vec<Key> =
                awaited.filter(|key| self.wants(&database.key) || self.wants(key)).cloned().collect();
            // If the target has something else under this name, that is reported and must go first.
            let can_join = target.get(&database.key).is_none_or(|other| other.normalized == database.normalized);
            if can_join && !awaited.is_empty() {
                self.awaited.extend(awaited);
                let statement = format!("SYSTEM SYNC DATABASE REPLICA {}", ident(name));
                self.as_shown(Rank::ReplicatedDatabase, &database.key, vec![statement]);
            }
        }
    }

    fn grants(&mut self) {
        let lines = |node: &'a Inventory, who: &Key| -> Vec<&'a Object> {
            let mut lines: Vec<&Object> = node.objects.iter().filter(|o| o.grantee.as_ref() == Some(who)).collect();
            lines.sort_by_key(|line| line.line);
            lines
        };
        let everybody = self.source.objects.iter().chain(&self.target.objects);
        let everybody: BTreeSet<&Key> = everybody.filter_map(|object| object.grantee.as_ref()).collect();
        // A user or role that only the target has is reported as such.
        for who in everybody.into_iter().filter(|who| self.source.get(who).is_some()) {
            if !self.wants(who) {
                continue;
            }
            self.rights_of(who, &lines(self.source, who), &lines(self.target, who));
        }
    }

    /// Send only the rights that are missing. A `GRANT` that is sent again undoes every `REVOKE`
    /// for a part of it, and somebody may be using the rights of `who` right now.
    fn rights_of(&mut self, who: &Key, wanted_lines: &[&'a Object], lines: &[&'a Object]) {
        let rights = |lines: &[&'a Object]| -> Vec<(Right, &'a Object)> {
            lines.iter().flat_map(|line| definition::rights(&line.definition).into_iter().map(|r| (r, *line))).collect()
        };
        let (wanted, present) = (rights(wanted_lines), rights(lines));
        let lacks = |list: &[(Right, &Object)], right: &Right| !list.iter().any(|(other, _)| other.gives(right));
        let missing: Vec<&(Right, &Object)> = wanted.iter().filter(|(right, _)| lacks(&present, right)).collect();
        let extra: Vec<&(Right, &Object)> = present.iter().filter(|(right, _)| lacks(&wanted, right)).collect();
        if missing.is_empty() && extra.is_empty() {
            return;
        }
        let user = Key::new(Kind::User, &who.name);
        let is_shadowed = |node: &Inventory| who.kind == Kind::Role && node.grantees.contains(&user);
        if is_shadowed(self.target) {
            let reason = format!(
                "its rights differ, and {} has a user of the same name. A GRANT or REVOKE would change the user instead",
                self.target.node
            );
            return self.leave(who, reason, rename_role(&who.name));
        }
        let before_user = is_shadowed(self.source);
        let rank = |right: &Right| match right.place {
            _ if before_user => Rank::GrantToRole,
            Some(_) => Rank::Grant,
            None => Rank::Membership,
        };
        // A group of consecutive rights of one line becomes one step.
        let mut send: Vec<(Rank, &Key, Vec<String>)> = Vec::new();
        let mut held: Option<&Key> = None;
        for line in wanted_lines {
            let of_line = missing.iter().filter(|(_, of)| of.key == line.key).map(|(right, _)| right);
            let (hold, now): (Vec<&Right>, Vec<&Right>) =
                of_line.partition(|right| !present.is_empty() && self.lifts_a_revoke(right, &wanted));
            if !hold.is_empty() {
                held = held.or(Some(&line.key));
            }
            let Some(first) = now.first() else { continue };
            let is_whole = now.len() == definition::rights(&line.definition).len();
            let statements = if is_whole {
                vec![line.definition.clone()]
            } else {
                now.iter().map(|right| right.statement(&line.definition)).collect()
            };
            send.push((rank(first), &line.key, statements));
        }
        // The server takes a right for part of a new one, and it is then no longer extra. So look at
        // what is extra only when nothing is missing.
        let mut unwanted: BTreeMap<&Key, Vec<String>> = BTreeMap::new();
        for (right, line) in extra.iter().filter(|_| missing.is_empty()) {
            let allowed = self.nearest(right, &wanted).filter(|near| !near.revoked);
            match allowed {
                Some(near) if right.revoked => {
                    let grant = Right { revoked: false, option: near.option, ..right.clone() };
                    if self.lifts_a_revoke(&grant, &wanted) {
                        held = held.or(Some(&line.key));
                    } else {
                        send.push((rank(right), &line.key, vec![grant.statement(&line.definition)]));
                    }
                }
                _ if right.revoked => self.leave(
                    &line.key,
                    format!("{} does not have it", self.source.node),
                    format!("Compare the rights of {} on both nodes", who.name),
                ),
                // The source gives it for a wider place.
                Some(_) if !right.option => {}
                _ => {
                    // The source may still give the right itself, and not that to pass it on.
                    let revoke = Right { revoked: true, option: allowed.is_some(), ..right.clone() };
                    unwanted.entry(&line.key).or_default().push(revoke.statement(&line.definition));
                }
            }
        }
        for (key, statements) in unwanted {
            self.leave(
                key,
                format!("{} does not have all of it, and it still works on {}", self.source.node, self.target.node),
                format!("If it is not wanted, run {} there", statements.join("; ")),
            );
        }
        for (rank, key, statements) in send {
            self.as_shown(rank, key, statements);
            if let Some((_, step)) = self.steps.last_mut() {
                step.grantee = Some(who.clone());
            }
        }
        if let Some(key) = held {
            let all: Vec<&str> = wanted_lines.iter().map(|line| line.definition.as_str()).collect();
            self.leave(
                key,
                format!(
                    "a statement for it would lift a REVOKE for a moment, and {} may be working on {}",
                    who.name, self.target.node
                ),
                format!("Take the node out of traffic, run there {}; and then this command again", all.join("; ")),
            );
        }
    }

    /// Whether this `GRANT` takes in something that `wanted` revokes.
    fn lifts_a_revoke(&self, grant: &Right, wanted: &[(Right, &Object)]) -> bool {
        !grant.revoked
            && grant.place.is_some()
            && wanted.iter().any(|(right, _)| {
                right.revoked
                    && grant.reaches(right)
                    && (self.includes(&grant.what, &right.what) || self.includes(&right.what, &grant.what))
            })
    }

    /// The right among `wanted` that decides about `right`.
    fn nearest<'b>(&self, right: &Right, wanted: &'b [(Right, &Object)]) -> Option<&'b Right> {
        let decides = |other: &&Right| {
            // Taking away only the right to pass it on says nothing about the right itself.
            let is_about_it = right.option || !(other.revoked && other.option);
            is_about_it
                && right.place.is_some() == other.place.is_some()
                && self.includes(&other.what, &right.what)
                && other.reaches(right)
        };
        let near = wanted.iter().map(|(right, _)| right).filter(decides).max_by_key(|right| right.exactness())?;
        // Of a right that cannot be passed on, that part is missing.
        (near.revoked || near.option || !(right.revoked && right.option)).then_some(near)
    }

    /// Whether a privilege is the other one, or a group with it.
    fn includes(&self, group: &str, privilege: &str) -> bool {
        let parent = |name: &str| {
            let groups = [&self.source.privilege_groups, &self.target.privilege_groups];
            groups.into_iter().find_map(|groups| groups.get(name)).map(String::as_str)
        };
        // No group is deeper than this. The end is only there in case two should name each other.
        std::iter::successors(Some(privilege), |name| parent(name)).take(10).any(|name| name == group)
    }

    /// What only the target has. What acts by itself or lets somebody in must not go unnoticed;
    /// tables, functions and the like just stay.
    fn extras(&mut self) {
        let (source, target) = (self.source, self.target);
        for object in &target.objects {
            let key = &object.key;
            let is_named_already = key.kind == Kind::Grant
                || key.kind == Kind::InnerTable
                || source.get(key).is_some()
                || is_set_aside(object)
                || self.is_moving(key)
                || self.awaited.contains(key)
                || !self.wants(key);
            // Its database is reported, or the object of the source that has its name.
            let is_part = key.kind >= Kind::Table
                && key.database.as_ref().is_some_and(|d| {
                    source.get(&Key::new(Kind::Database, d)).is_none()
                        || source.objects.iter().any(|o| {
                            o.key.kind >= Kind::Table
                                && o.key.kind != Kind::InnerTable
                                && (&o.key.database, &o.key.name) == (&key.database, &key.name)
                        })
                });
            if is_named_already || is_part {
                continue;
            }
            let rows = object.table.as_ref().filter(|table| table.has_own_data).and_then(|table| table.rows);
            let rows = rows.filter(|rows| *rows > 0).map_or(String::new(), |rows| format!(", and it has {rows} rows"));
            let extra = Left {
                key: key.clone(),
                reason: format!("{} does not have it{rows}", source.node),
                fix: Some(format!("If it is not needed, run {} on {}", removal(object), target.node)),
            };
            let acts = [
                Kind::Role,
                Kind::SettingsProfile,
                Kind::User,
                Kind::RowPolicy,
                Kind::Quota,
                Kind::MaterializedView,
                Kind::Handler,
            ];
            if acts.contains(&key.kind) { self.left.push(extra) } else { self.extra.push(extra) }
        }
    }
}

fn is_same_under_another_name(a: &Object, b: &Object) -> bool {
    let plain = |object: &Object| definition::comparable(&definition::renamed(&object.definition, "x", "x"));
    plain(a) == plain(b)
}

fn rename_role(name: &str) -> String {
    format!(
        "Give one of the two another name on every node, for example with ALTER ROLE {} RENAME TO …, and run this \
         command again",
        ident(name)
    )
}

/// The statement that drops an object. Only ever shown, never sent.
fn removal(object: &Object) -> String {
    let key = &object.key;
    let name = match (&key.database, key.kind) {
        (Some(database), Kind::RowPolicy) => {
            let name = definition::created_name(&object.definition).unwrap_or_default();
            let table = definition::policy_place(&object.definition).map_or(String::new(), |(_, table)| table);
            let table = if table == "*" { table } else { ident(&table) };
            format!("{} ON {}.{table}", ident(&name), ident(database))
        }
        (Some(database), _) => table_name(database, &key.name),
        (None, _) => ident(&key.name),
    };
    match key.kind {
        Kind::MaterializedView => format!("DROP VIEW {name} SYNC"),
        Kind::Table | Kind::Database => format!("DROP {} {name} SYNC", key.kind.to_string().to_uppercase()),
        kind => format!("DROP {} {name}", kind.to_string().to_uppercase()),
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.steps.is_empty() && self.left.is_empty() {
            writeln!(f, "Nothing is left to copy from {} to {}.", self.source, self.target)?;
        }
        for (i, statement) in self.steps.iter().flat_map(|step| &step.statements).enumerate() {
            writeln!(f, "{:3}. {statement}", i + 1)?;
        }
        write_left(f, "Left", &self.left)?;
        write_left(f, "Extra", &self.extra)
    }
}

pub(crate) fn write_left(f: &mut fmt::Formatter<'_>, what: &str, left: &[Left]) -> fmt::Result {
    left.iter().try_for_each(|left| {
        write!(f, "{what}: {}: {}", left.key, left.reason)?;
        match &left.fix {
            Some(fix) => writeln!(f, ". {fix}"),
            None => writeln!(f),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inventory::fixtures::{digest, grant, node, object, table};

    fn statements(source: Vec<Object>, target: Vec<Object>) -> Vec<String> {
        let plan = Plan::new(&node("a", source), &node("b", target), Secrets::Send).unwrap();
        assert_eq!(plan.left, [], "{plan}");
        plan.steps.into_iter().flat_map(|step| step.statements).collect()
    }

    fn left(source: Object, target: Object) -> String {
        let plan = Plan::new(&node("a", vec![source]), &node("b", vec![target]), Secrets::Send).unwrap();
        assert!(plan.steps.is_empty(), "{plan}");
        plan.to_string()
    }

    fn named(kind: Kind, text: &str) -> Object {
        object(Key::new(kind, text.split(' ').next_back().unwrap()), text)
    }

    fn view(kind: Kind, name: &str, text: &str) -> Object {
        object(Key::within(kind, "db", name), text)
    }

    #[test]
    fn things_are_created_before_what_needs_them() {
        let source = vec![
            table("a_queue", "(`a` UInt8) ENGINE = Kafka(nc)", None),
            table("b_distributed", "(`a` UInt8) ENGINE = Distributed(main, db, t)", None),
            Object {
                table: Some(crate::Table { has_own_data: true, rows: None, replica: None, loads_after_others: true }),
                ..table("c_dictget", "(`a` UInt8) ENGINE = MergeTree ORDER BY a", None)
            },
            view(
                Kind::MaterializedView,
                "d_refreshed",
                "CREATE MATERIALIZED VIEW db.d_refreshed REFRESH EVERY 1 HOUR TO db.t (`a` UInt8) AS SELECT 1",
            ),
            view(
                Kind::MaterializedView,
                "e_reader",
                "CREATE MATERIALIZED VIEW db.e_reader TO db.t (`a` UInt8) AS SELECT a FROM db.a_queue",
            ),
            view(Kind::View, "f_view", "CREATE VIEW db.f_view AS SELECT 1"),
            view(Kind::Dictionary, "g_dictionary", "CREATE DICTIONARY db.g_dictionary (`a` UInt8) PRIMARY KEY a"),
            table("t", "(`a` UInt8) ENGINE = MergeTree ORDER BY a", None),
            grant(Kind::User, "GRANT r TO u"),
            object(Key::new(Kind::User, "u"), "CREATE USER u IDENTIFIED WITH no_password DEFAULT ROLE r"),
            object(Key::new(Kind::Role, "r"), "CREATE ROLE r SETTINGS PROFILE `p`"),
            object(Key::new(Kind::SettingsProfile, "p"), "CREATE SETTINGS PROFILE `p` TO r"),
            object(Key::within(Kind::RowPolicy, "db", "x ON t"), "CREATE ROW POLICY x ON db.t FOR SELECT USING 1 TO r"),
            named(Kind::Function, "CREATE FUNCTION f"),
        ];
        let found = statements(source, vec![]);
        let words = |text: &String| text.split(' ').take(4).collect::<Vec<_>>().join(" ");
        let found: Vec<String> = found.iter().map(words).collect();
        assert_eq!(
            found,
            [
                "CREATE FUNCTION f",
                "CREATE ROLE r IN",
                "CREATE SETTINGS PROFILE `p`",
                "ALTER ROLE r SETTINGS",
                "CREATE USER u IN",
                "ALTER SETTINGS PROFILE `p`",
                "CREATE ROW POLICY x",
                "GRANT r TO u",
                "CREATE TABLE db.t (`a`",
                "CREATE DICTIONARY db.g_dictionary (`a`",
                "CREATE TABLE db.c_dictget (`a`",
                "CREATE TABLE db.b_distributed (`a`",
                "CREATE VIEW db.f_view AS",
                "CREATE MATERIALIZED VIEW db.e_reader",
                "CREATE MATERIALIZED VIEW db.d_refreshed",
                "CREATE TABLE db.a_queue (`a`",
            ]
        );
    }

    #[test]
    fn a_new_replica_uses_its_own_name() {
        let named = "(`a` UInt8) ENGINE = ReplicatedMergeTree('/t', 'a') ORDER BY a";
        assert_eq!(
            statements(vec![table("t", named, Some("/t"))], vec![]),
            ["CREATE TABLE db.t (`a` UInt8) ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY a"]
        );
    }

    #[test]
    fn what_holds_no_rows_is_replaced() {
        let null = |ty: &str| table("t", &format!("(`a` {ty}) ENGINE = Null"), None);
        assert_eq!(
            statements(vec![null("UInt8")], vec![null("UInt16")]),
            ["CREATE OR REPLACE TABLE db.t (`a` UInt8) ENGINE = Null"]
        );
        // Unsent rows of the old table must reach the others first.
        let distributed = |ty: &str| table("t", &format!("(`a` {ty}) ENGINE = Distributed(main, db, x)"), None);
        assert_eq!(
            statements(vec![distributed("UInt8")], vec![distributed("UInt16")]),
            [
                "CREATE TABLE `db`.`t.keephouse` (`a` UInt8) ENGINE = Distributed(main, db, x)",
                "EXCHANGE TABLES `db`.`t` AND `db`.`t.keephouse`",
                // Ends when the last INSERT into the old table does.
                "DETACH TABLE `db`.`t.keephouse` SYNC",
                "ATTACH TABLE `db`.`t.keephouse`",
                "SYSTEM FLUSH DISTRIBUTED `db`.`t.keephouse`",
                "DROP TABLE `db`.`t.keephouse`",
            ]
        );
        let collection = |text: &str| {
            digest(object(Key::new(Kind::NamedCollection, "nc"), "CREATE NAMED COLLECTION nc AS a = '[HIDDEN]'"), text)
        };
        assert_eq!(statements(vec![collection("x")], vec![collection("x")]), [""; 0]);
        assert_eq!(
            statements(vec![collection("x")], vec![collection("y")]),
            ["ALTER NAMED COLLECTION nc SET a = '[HIDDEN]'"]
        );
    }

    #[test]
    fn what_may_hold_rows_is_left_alone() {
        let merge_tree = |ty: &str| table("t", &format!("(`a` {ty}) ENGINE = MergeTree ORDER BY a"), None);
        assert!(left(merge_tree("UInt8"), merge_tree("UInt16")).contains("could lose rows"));
        let replicated = |ty: &str, path: &str| {
            table("t", &format!("(`a` {ty}) ENGINE = ReplicatedMergeTree('/t', 'r') ORDER BY a"), Some(path))
        };
        assert!(left(replicated("UInt8", "/1"), replicated("UInt8", "/2")).contains("do not share their rows"));
        assert!(left(replicated("UInt8", "/1"), replicated("UInt16", "/1")).contains("may still be on its way"));
        assert!(left(merge_tree("UInt8"), replicated("UInt8", "/1")).contains("could lose rows"));
    }

    /// The operator has to hear of these, and why.
    #[test]
    fn a_table_that_reads_from_a_queue_is_not_replaced() {
        for (engine, why) in [
            ("Kafka SETTINGS kafka_keeper_path = '/k'", "could read again what the old one has read"),
            ("S3Queue('x')", "could read again what the old one has read"),
            ("RabbitMQ SETTINGS rabbitmq_queue_base = 'q'", "deletes its queue with the messages in it"),
            ("NATS SETTINGS nats_subjects = 's'", "forgets the messages that arrive while"),
            ("Pulsar SETTINGS pulsar_topic = 't'", "could lose messages or read them twice"),
        ] {
            let queue = |ty: &str| table("t", &format!("(`a` {ty}) ENGINE = {engine}"), None);
            for wanted in [queue("UInt8"), table("t", "(`a` UInt8) ENGINE = Null", None)] {
                let text = left(wanted, queue("UInt16"));
                assert!(text.contains("table db.t: its definition differs, and it is not copied, because"), "{text}");
                assert!(text.contains(why) && text.contains("DROP TABLE `db`.`t` SYNC on b"), "{text}");
            }
            // One that is missing takes nothing away from another.
            assert_eq!(statements(vec![queue("UInt8")], vec![]).len(), 1);
        }
    }

    /// The other things that differ are neither touched nor mentioned.
    #[test]
    fn only_what_was_chosen_is_copied() {
        let distributed =
            |name: &str, ty: &str| table(name, &format!("(`a` {ty}) ENGINE = Distributed(main, db, x)"), None);
        let null = |name: &str| table(name, "(`a` UInt8) ENGINE = Null", None);
        let local = |ty: &str| table("local", &format!("(`a` {ty}) ENGINE = MergeTree ORDER BY a"), None);
        let user = |name: &str| object(Key::new(Kind::User, name), &format!("CREATE USER {name}"));
        let with_id = |object: Object| Object { uuid: Some("id".into()), ..object };
        let inner = |ty: &str| object(Key::within(Kind::InnerTable, "db", "v"), &format!("CREATE TABLE x (a {ty})"));
        let secret = "CREATE NAMED COLLECTION nc AS a = '[HIDDEN]'";
        let source = node(
            "a",
            vec![
                null("t"),
                null("u"),
                local("UInt8"),
                distributed("d", "UInt8"),
                with_id(null("new_name")),
                object(Key::new(Kind::NamedCollection, "nc"), secret),
                user("one"),
                user("two"),
                grant(Kind::User, "GRANT SELECT ON *.* TO one"),
                grant(Kind::User, "GRANT SELECT ON *.* TO two"),
                inner("UInt8"),
            ],
        );
        let mut target = node(
            "b",
            vec![
                local("UInt16"),
                distributed("d.keephouse", "UInt16"),
                with_id(null("old_name")),
                null("extra"),
                user("three"),
                inner("UInt16"),
            ],
        );
        target.detached.push(Key::within(Kind::Table, "db", "other.keephouse"));
        // Without a choice, the password would refuse all of it.
        assert!(Plan::new(&source, &target, Secrets::Avoid).is_err());
        let table = |name: &str| Key::within(Kind::Table, "db", name);
        let grant = Key::new(Kind::Grant, "GRANT SELECT ON *.* TO one");
        for (chosen, statements, mentioned) in [
            (vec![], vec![], vec![]),
            (vec![table("t")], vec!["CREATE TABLE db.t (`a` UInt8) ENGINE = Null"], vec![]),
            (
                vec![Key::new(Kind::User, "one")],
                vec!["CREATE USER one IN `local_directory`", "GRANT SELECT ON *.* TO one"],
                vec![],
            ),
            (vec![grant], vec!["CREATE USER one IN `local_directory`", "GRANT SELECT ON *.* TO one"], vec![]),
            (vec![table("new_name")], vec!["RENAME TABLE `db`.`old_name` TO `db`.`new_name`"], vec![]),
            (vec![table("old_name")], vec!["RENAME TABLE `db`.`old_name` TO `db`.`new_name`"], vec!["old_name"]),
            (vec![table("local")], vec![], vec!["local"]),
            (vec![table("extra")], vec![], vec!["extra"]),
            (vec![Key::new(Kind::User, "three")], vec![], vec!["three"]),
            (vec![Key::within(Kind::MaterializedView, "db", "v")], vec![], vec!["v", "v"]),
            // Neither node has it, and that must not look like success.
            (vec![table("typo")], vec![], vec!["typo"]),
        ] {
            let plan = Plan::only(&source, &target, Secrets::Avoid, &chosen.iter().cloned().collect()).unwrap();
            let found: Vec<&String> = plan.steps.iter().flat_map(|step| &step.statements).collect();
            assert_eq!(found, statements, "{chosen:?}");
            let found: Vec<&str> = plan.left.iter().chain(&plan.extra).map(|left| left.key.name.as_str()).collect();
            assert_eq!(found, mentioned, "{chosen:?}: {plan}");
        }
        // What an earlier run left of a table belongs to it.
        let plan = Plan::only(&source, &target, Secrets::Avoid, &[table("d")].into()).unwrap();
        let keys: Vec<&str> = plan.steps.iter().map(|step| step.key.name.as_str()).collect();
        assert_eq!(keys, ["d", "d.keephouse"], "{plan}");
        let refused = Plan::only(&source, &target, Secrets::Avoid, &[Key::new(Kind::NamedCollection, "nc")].into());
        assert!(refused.unwrap_err().to_string().contains("named collection nc"));
    }

    #[test]
    fn a_missing_table_may_only_be_detached() {
        let mut target = node("b", vec![]);
        target.detached.push(Key::within(Kind::Table, "db", "t"));
        let source = node("a", vec![table("t", "(`a` UInt8) ENGINE = Null", None)]);
        let plan = Plan::new(&source, &target, Secrets::Avoid).unwrap();
        assert!(plan.steps.is_empty(), "{plan}");
        assert!(plan.to_string().contains("ATTACH TABLE `db`.`t`"), "{plan}");
    }

    /// A run may be killed after any statement. The next one goes on from there.
    #[test]
    fn a_replacement_that_was_interrupted_is_finished() {
        let distributed =
            |name: &str, ty: &str| table(name, &format!("(`a` {ty}) ENGINE = Distributed(main, db, x)"), None);
        let (new, old) = (|name| distributed(name, "UInt8"), |name| distributed(name, "UInt16"));
        let finish = [
            "DETACH TABLE `db`.`t.keephouse` SYNC",
            "ATTACH TABLE `db`.`t.keephouse`",
            "SYSTEM FLUSH DISTRIBUTED `db`.`t.keephouse`",
            "DROP TABLE `db`.`t.keephouse`",
        ];
        let exchange = "EXCHANGE TABLES `db`.`t` AND `db`.`t.keephouse`";
        // After the CREATE.
        let found = statements(vec![new("t")], vec![old("t"), new("t.keephouse")]);
        assert_eq!(found, [&[exchange], &finish[..]].concat());
        // After the EXCHANGE, or after the ATTACH.
        assert_eq!(statements(vec![new("t")], vec![new("t"), old("t.keephouse")]), finish);
        // The source has changed since. What waits is sent first, and the next pass starts anew.
        let other = distributed("t", "UInt32");
        assert_eq!(statements(vec![other], vec![new("t"), old("t.keephouse")]), finish);
        // The same leftover on the source is not part of its schema.
        assert_eq!(statements(vec![new("t"), old("t.keephouse")], vec![new("t")]), [""; 0]);

        // After the DETACH.
        let mut target = node("b", vec![new("t")]);
        target.detached.push(Key::within(Kind::Table, "db", "t.keephouse"));
        let plan = Plan::new(&node("a", vec![new("t")]), &target, Secrets::Avoid).unwrap();
        assert_eq!(plan.steps[0].statements, ["ATTACH TABLE `db`.`t.keephouse`"]);
        assert_eq!((plan.steps.len(), plan.left.len()), (1, 0), "{plan}");

        // Not one of ours.
        let null = |name| table(name, "(`a` UInt8) ENGINE = Null", None);
        let plan =
            Plan::new(&node("a", vec![new("t")]), &node("b", vec![old("t"), null("t.keephouse")]), Secrets::Avoid);
        let plan = plan.unwrap();
        assert!(plan.steps.is_empty() && plan.to_string().contains("the name db.t.keephouse is taken"), "{plan}");
    }

    fn access(kind: Kind, name: &str) -> Object {
        object(Key::new(kind, name), &format!("CREATE {} {name}", kind.to_string().to_uppercase()))
    }

    fn plan(source: Vec<Object>, target: Vec<Object>) -> Plan {
        Plan::new(&node("a", source), &node("b", target), Secrets::Avoid).unwrap()
    }

    /// What is sent, and what is left with its fix, for a user `u` that both nodes have.
    fn rights(source: &[&str], target: &[&str]) -> (Vec<String>, Vec<String>) {
        let lines = |lines: &[&str]| -> Vec<Object> {
            lines.iter().map(|line| grant(Kind::User, line)).chain([access(Kind::User, "u")]).collect()
        };
        let plan = plan(lines(source), lines(target));
        let left = plan.left.into_iter().map(|left| left.fix.unwrap()).collect();
        (plan.steps.into_iter().flat_map(|step| step.statements).collect(), left)
    }

    #[test]
    fn only_missing_rights_are_sent() {
        let (all, no_db, one) =
            ("GRANT SELECT ON *.* TO u", "REVOKE SELECT ON db.* FROM u", "GRANT SELECT ON db.t TO u");
        for (source, target, sent) in [
            // Somebody new gets all lines in the order of the source.
            (&[all, no_db, one][..], &[][..], &[all, no_db, one][..]),
            // Sending the first line again would lift the second for a moment.
            (&[all, no_db, one], &[all, no_db], &[one]),
            (&[all, no_db], &[all], &[no_db]),
            (&["GRANT SELECT, INSERT ON *.* TO u", no_db], &[all, no_db], &["GRANT INSERT ON *.* TO u"]),
            (
                &["GRANT SELECT(a, b) ON db.t TO u"],
                &["GRANT SELECT(a) ON db.t TO u"],
                &["GRANT SELECT(b) ON db.t TO u"],
            ),
            (&["GRANT r, s TO u"], &["GRANT r TO u"], &["GRANT s TO u"]),
            (&["GRANT r TO u WITH ADMIN OPTION"], &["GRANT r TO u"], &["GRANT r TO u WITH ADMIN OPTION"]),
            // The source has lifted a REVOKE since.
            (&[all], &[all, no_db], &["GRANT SELECT ON db.* TO u"]),
            (
                &["GRANT ALTER ON *.* TO u"],
                &["GRANT ALTER ON *.* TO u", "REVOKE ALTER UPDATE ON db.* FROM u"],
                &["GRANT ALTER UPDATE ON db.* TO u"],
            ),
            // Once this is there, the server drops the narrower right.
            (&[all], &["GRANT SELECT ON db.* TO u"], &[all]),
            (&[all, no_db], &[all, no_db], &[]),
        ] {
            assert_eq!(rights(source, target), (sent.iter().map(ToString::to_string).collect(), vec![]), "{source:?}");
        }
    }

    #[test]
    fn a_right_only_the_target_has_is_reported_with_its_end() {
        let all = "GRANT SELECT ON *.* TO u";
        for (source, target, fix) in [
            (&[][..], &["GRANT SELECT ON db.t TO u"][..], "run REVOKE SELECT ON db.t FROM u there"),
            (
                &["GRANT SELECT ON db.* TO u WITH GRANT OPTION"],
                &["GRANT SELECT, INSERT, ALTER ON db.* TO u WITH GRANT OPTION"],
                "run REVOKE INSERT ON db.* FROM u; REVOKE ALTER ON db.* FROM u there",
            ),
            (&[all], &["GRANT SELECT, INSERT ON *.* TO u"], "run REVOKE INSERT ON *.* FROM u there"),
            (
                &[all],
                &["GRANT SELECT ON *.* TO u WITH GRANT OPTION"],
                "run REVOKE GRANT OPTION FOR SELECT ON *.* FROM u there",
            ),
            (&[], &["GRANT r TO u"], "run REVOKE r FROM u there"),
            (&["GRANT r TO u"], &["GRANT r TO u WITH ADMIN OPTION"], "run REVOKE ADMIN OPTION FOR r FROM u there"),
        ] {
            let (sent, left) = rights(source, target);
            assert_eq!(sent, [""; 0], "{target:?}");
            assert!(left.len() == 1 && left[0].contains(fix), "{left:?}");
        }
    }

    #[test]
    fn a_revoke_is_never_lifted_while_somebody_may_be_working() {
        let (db, no_t) = ("GRANT SELECT ON db.* TO u", "REVOKE SELECT ON db.t FROM u");
        let all = "GRANT SELECT ON *.* TO u";
        let (sent, left) = rights(&[all, no_t], &[db, no_t]);
        assert_eq!(sent, [""; 0]);
        assert!(left[0].contains(&format!("out of traffic, run there {all}; {no_t}; and then")), "{left:?}");
        // The group takes in what is revoked.
        let (sent, left) = rights(
            &["GRANT ALTER ON *.* TO u", "REVOKE ALTER UPDATE ON db.* FROM u"],
            &["GRANT ALTER UPDATE ON *.* TO u", "REVOKE ALTER UPDATE ON db.* FROM u"],
        );
        assert!(sent.is_empty() && left.len() == 1, "{sent:?} {left:?}");
        // Another privilege does not.
        let insert = "GRANT INSERT ON *.* TO u";
        assert_eq!(rights(&[db, insert, no_t], &[db, no_t]).0, [insert]);
    }

    #[test]
    fn a_role_has_all_of_its_rights_before_anybody_gets_it() {
        let source = vec![
            access(Kind::User, "u"),
            access(Kind::Role, "a"),
            access(Kind::Role, "r"),
            // `SHOW ACCESS` prints users first, and then roles by name.
            grant(Kind::User, "GRANT a TO u"),
            grant(Kind::Role, "GRANT r TO a"),
            grant(Kind::Role, "GRANT SELECT ON *.* TO r"),
            grant(Kind::Role, "REVOKE SELECT ON db.* FROM r"),
        ];
        let plan = plan(source, vec![access(Kind::User, "u"), access(Kind::Role, "a")]);
        let sent: Vec<&str> = plan.steps.iter().skip(1).map(|step| step.statements[0].as_str()).collect();
        assert_eq!(sent, ["GRANT SELECT ON *.* TO r", "REVOKE SELECT ON db.* FROM r", "GRANT r TO a", "GRANT a TO u"]);
    }

    /// `TO admin` means the user, once there is one.
    #[test]
    fn a_role_with_the_name_of_a_user_keeps_its_rights() {
        let of_role = Object {
            key: Key::new(Kind::Grant, "GRANT SELECT ON *.* TO admin (the role)"),
            ..grant(Kind::Role, "GRANT SELECT ON *.* TO admin")
        };
        let of_user = grant(Kind::User, "GRANT INSERT ON *.* TO admin");
        let source =
            || vec![access(Kind::User, "admin"), access(Kind::Role, "admin"), of_role.clone(), of_user.clone()];
        let words = |plan: &Plan| -> Vec<String> {
            let all = plan.steps.iter().flat_map(|step| &step.statements);
            all.map(|text| text.split(' ').take(2).collect::<Vec<_>>().join(" ")).collect()
        };
        let empty = plan(source(), vec![]);
        assert_eq!(words(&empty), ["CREATE ROLE", "GRANT SELECT", "CREATE USER", "GRANT INSERT"], "{empty}");
        assert!(empty.left.is_empty(), "{empty}");
        // The role is there already, and the user is not.
        let role = plan(source(), vec![access(Kind::Role, "admin")]);
        assert_eq!(words(&role), ["GRANT SELECT", "CREATE USER", "GRANT INSERT"], "{role}");
        // Both are there. Nothing can reach the role.
        let both = plan(source(), vec![access(Kind::User, "admin"), access(Kind::Role, "admin"), of_user.clone()]);
        assert!(both.steps.is_empty(), "{both}");
        assert_eq!(both.left.len(), 1, "{both}");
        assert!(
            both.to_string().contains("role admin: its rights differ, and b has a user of the same name"),
            "{both}"
        );
        assert!(both.to_string().contains("ALTER ROLE `admin` RENAME TO"), "{both}");
        let same = plan(source(), source());
        assert!(same.steps.is_empty() && same.left.is_empty(), "{same}");

        let mut with_policy = source();
        with_policy.push(object(
            Key::within(Kind::RowPolicy, "db", "p ON t"),
            "CREATE ROW POLICY p ON db.t FOR SELECT USING 1 TO admin",
        ));
        let unclear = plan(with_policy, source());
        assert!(unclear.steps.is_empty(), "{unclear}");
        assert!(unclear.to_string().contains("a user and a role of that name"), "{unclear}");
    }

    #[test]
    fn what_only_the_target_has_is_reported() {
        let policy = "CREATE ROW POLICY p ON db.`a b` FOR SELECT USING 1 TO u";
        let view = "CREATE MATERIALIZED VIEW db.mv TO db.t (`a` UInt8) AS SELECT 1 AS a";
        let target = vec![
            access(Kind::User, "gone"),
            grant(Kind::User, "GRANT SELECT ON *.* TO gone"),
            object(Key::within(Kind::RowPolicy, "db", "p ON a b"), policy),
            self::view(Kind::MaterializedView, "mv", view),
            table("t", "(`a` UInt8) ENGINE = MergeTree ORDER BY a", None),
            access(Kind::Function, "f"),
            object(Key::new(Kind::Database, "old"), "CREATE DATABASE old ENGINE = Atomic"),
            object(Key::within(Kind::View, "old", "v"), "CREATE VIEW old.v AS SELECT 1"),
        ];
        let plan = plan(vec![], target);
        assert!(plan.steps.is_empty(), "{plan}");
        insta::assert_snapshot!(plan, @r"
        Left: user gone: a does not have it. If it is not needed, run DROP USER `gone` on b
        Left: row policy db.p ON a b: a does not have it. If it is not needed, run DROP ROW POLICY `p` ON `db`.`a b` on b
        Left: materialized view db.mv: a does not have it. If it is not needed, run DROP VIEW `db`.`mv` SYNC on b
        Extra: function f: a does not have it. If it is not needed, run DROP FUNCTION `f` on b
        Extra: database old: a does not have it. If it is not needed, run DROP DATABASE `old` SYNC on b
        Extra: table db.t: a does not have it, and it has 3 rows. If it is not needed, run DROP TABLE `db`.`t` SYNC on b
        ");
    }

    #[test]
    fn a_table_with_another_name_is_renamed() {
        let with_id = |id: &str, object: Object| Object { uuid: Some(id.into()), ..object };
        let table = |id: &str, name: &str| with_id(id, table(name, "(`a` UInt8) ENGINE = Null", None));
        assert_eq!(
            statements(vec![table("1", "new")], vec![table("1", "old")]),
            ["RENAME TABLE `db`.`old` TO `db`.`new`"]
        );
        // The name is in use by a table that is itself called something else now.
        assert_eq!(
            statements(vec![table("1", "a"), table("2", "b")], vec![table("2", "a"), table("1", "b")]),
            ["EXCHANGE TABLES `db`.`b` AND `db`.`a`"]
        );
        let dictionary = |id: &str, name: &str| {
            with_id(id, view(Kind::Dictionary, name, &format!("CREATE DICTIONARY db.{name} (`a` UInt8) PRIMARY KEY a")))
        };
        assert_eq!(
            statements(vec![dictionary("1", "new")], vec![dictionary("1", "old")]),
            ["RENAME DICTIONARY `db`.`old` TO `db`.`new`"]
        );
        // A whole database, with a table that is not looked at before the next pass.
        let database = |name: &str| {
            with_id("9", object(Key::new(Kind::Database, name), &format!("CREATE DATABASE {name} ENGINE = Atomic")))
        };
        let inside = |name: &str| {
            with_id("1", object(Key::within(Kind::View, name, "v"), &format!("CREATE VIEW {name}.v AS SELECT 1")))
        };
        assert_eq!(
            statements(vec![database("new"), inside("new")], vec![database("old"), inside("old")]),
            ["RENAME DATABASE `old` TO `new`"]
        );
        // The old table that a replacement put aside has the UUID of the original.
        let distributed =
            |id, name| with_id(id, self::table(name, "(`a` UInt8) ENGINE = Distributed(main, db, x)", None));
        let found =
            statements(vec![distributed("1", "t")], vec![distributed("7", "t"), distributed("1", "t.keephouse")]);
        assert!(found.iter().all(|statement| !statement.starts_with("EXCHANGE")), "{found:?}");
    }

    #[test]
    fn a_name_that_something_else_has_is_reported() {
        let source = vec![view(Kind::View, "x", "CREATE VIEW db.x AS SELECT 1")];
        let plan = plan(source, vec![table("x", "(`a` UInt8) ENGINE = MergeTree ORDER BY a", None)]);
        assert!(plan.steps.is_empty() && plan.extra.is_empty(), "{plan}");
        assert_eq!(
            plan.to_string(),
            "Left: view db.x: b has a table with this name. If that one is not needed, run DROP TABLE `db`.`x` SYNC there, \
             and then this command again\n"
        );
    }

    #[test]
    fn a_view_that_lost_its_inner_table_is_reported() {
        let text = "CREATE MATERIALIZED VIEW db.v (`a` UInt8) ENGINE = MergeTree ORDER BY a AS SELECT 1 AS a";
        let inner = view(Kind::InnerTable, "v", "CREATE TABLE db.`.inner.v` (`a` UInt8) ENGINE = MergeTree ORDER BY a");
        let source = || node("a", vec![view(Kind::MaterializedView, "v", text), inner.clone()]);
        let target = node("b", vec![view(Kind::MaterializedView, "v", text)]);
        let plan = Plan::new(&source(), &target, Secrets::Avoid).unwrap();
        assert!(plan.steps.is_empty() && plan.to_string().contains("its view exists without it"), "{plan}");
        // On an empty node the view creates it.
        let plan = Plan::new(&source(), &node("b", vec![]), Secrets::Avoid).unwrap();
        assert!(plan.steps.len() == 1 && plan.left.is_empty(), "{plan}");
    }

    #[test]
    fn tables_a_replicated_database_does_not_bring_are_named() {
        let with = |name: &str, tables: Vec<Object>| {
            let mut node = node(name, tables);
            let database = node.objects.iter_mut().find(|object| object.key.kind == Kind::Database).unwrap();
            database.engine = Some("Replicated".into());
            node
        };
        let source = with("a", vec![table("t", "(`a` UInt8) ENGINE = Null", None)]);
        let target = with("b", vec![]);
        let plan = Plan::new(&source, &target, Secrets::Avoid).unwrap();
        // A CREATE would go to every replica of the database, not only to this one.
        let statements: Vec<&String> = plan.steps.iter().flat_map(|step| &step.statements).collect();
        assert_eq!(statements, ["SYSTEM SYNC DATABASE REPLICA `db`"]);
        for (name, steps) in [("t", 1), ("other", 0)] {
            let chosen = [Key::within(Kind::Table, "db", name)].into();
            let plan = Plan::only(&source, &target, Secrets::Avoid, &chosen).unwrap();
            assert_eq!(plan.steps.len(), steps, "{plan}");
        }
        let left = crate::copy::left_over(&plan.steps[0], None, &plan.awaited, &target, false);
        assert!(left.reason.ends_with("the nodes still differ in table db.t"), "{}", left.reason);

        // Another database with this name does not know the source, so there is nothing to wait for.
        let mut target = with("b", vec![]);
        target.objects[0] = object(Key::new(Kind::Database, "db"), "CREATE DATABASE db ENGINE = Memory");
        let plan = Plan::new(&source, &target, Secrets::Avoid).unwrap();
        assert!(plan.steps.is_empty(), "{plan}");
        assert_eq!(plan.left.iter().map(|left| &left.key).collect::<Vec<_>>(), [&Key::new(Kind::Database, "db")]);
    }

    #[test]
    fn some_pairs_of_nodes_are_refused() {
        let table = || vec![table("t", "(`a` UInt8) ENGINE = Null", None)];
        let refused = |source: Inventory, target: Inventory, secrets| match Plan::new(&source, &target, secrets) {
            Err(Error::Refused(refusals)) => refusals.into_iter().map(|refusal| refusal.rule).collect::<Vec<_>>(),
            other => panic!("{other:?}"),
        };
        let (a, b) = (|| node("a", table()), || node("b", vec![]));
        let other_shard = Inventory { shard: Some("02".into()), ..b() };
        assert_eq!(refused(a(), other_shard, Secrets::Send), ["other-shard"]);
        let old = Inventory { version: "25.8.1.1".into(), replica: Some("a".into()), ..b() };
        assert_eq!(refused(a(), old, Secrets::Send), ["old-server", "same-replica-name"]);

        let user = object(Key::new(Kind::User, "u"), "CREATE USER u IDENTIFIED WITH sha256_password");
        let a = || node("a", vec![user.clone()]);
        assert_eq!(refused(a(), b(), Secrets::Avoid), ["secret-in-transit"]);
        let hidden = Inventory { secrets_withheld: Some("a hides them".into()), ..a() };
        assert_eq!(refused(hidden, b(), Secrets::Send), ["secret-hidden"]);
        // One that is there already is no reason to stop.
        assert!(Plan::new(&a(), &node("b", vec![user.clone()]), Secrets::Avoid).unwrap().steps.is_empty());
    }

    #[test]
    fn a_plan_reads_well() {
        let source = vec![
            table("t", "(`a` UInt8) ENGINE = Null", None),
            table("u", "(`a` UInt8) ENGINE = MergeTree ORDER BY a", None),
        ];
        let target = vec![table("u", "(`b` UInt8) ENGINE = MergeTree ORDER BY b", None)];
        let plan = Plan::new(&node("a", source), &node("b", target), Secrets::Avoid).unwrap();
        insta::assert_snapshot!(plan, @r"
          1. CREATE TABLE db.t (`a` UInt8) ENGINE = Null
        Left: table db.u: its definition differs, and replacing it could lose rows. Change it on b by hand
        ");
        let nothing = Plan::new(&node("a", vec![]), &node("b", vec![]), Secrets::Avoid).unwrap();
        assert_eq!(nothing.to_string(), "Nothing is left to copy from a to b.\n");
    }
}
