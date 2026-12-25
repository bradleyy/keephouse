//! Everything that defines the schema of one node.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use futures_util::future::try_join_all;
use keephouse_core::sql::{Query, Sql, ident, literal};
use keephouse_core::{Error, Node, OLDEST_SUPPORTED, Refusal, Result};
use keephouse_server::system;
use secrecy::SecretString;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::try_join;

use crate::definition;
use crate::ours::Ours;

/// Whether definitions may travel with the passwords in them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Secrets {
    /// Never ask for a secret. Whether two nodes hold the same one then stays unknown.
    Avoid,
    /// Read and send them where they are needed. Every statement with one is a [`Query::secret`], so a
    /// connection that would leave a trace of it refuses.
    Send,
}

/// In the order objects must be created, as far as their kind decides it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Kind {
    Resource,
    Workload,
    Function,
    NamedCollection,
    Role,
    SettingsProfile,
    User,
    RowPolicy,
    Quota,
    /// One line of `GRANT` or `REVOKE`. Its name is the statement.
    Grant,
    Database,
    /// Of any engine, such as Distributed or Kafka.
    Table,
    Dictionary,
    View,
    MaterializedView,
    /// Where a materialized view keeps its rows when it has no `TO` table. It has the name of its
    /// view here: ClickHouse's own name for it contains a UUID.
    InnerTable,
    Handler,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Resource => "resource",
            Self::Workload => "workload",
            Self::Function => "function",
            Self::NamedCollection => "named collection",
            Self::Role => "role",
            Self::SettingsProfile => "settings profile",
            Self::User => "user",
            Self::RowPolicy => "row policy",
            Self::Quota => "quota",
            Self::Grant => "grant",
            Self::Database => "database",
            Self::Table => "table",
            Self::Dictionary => "dictionary",
            Self::View => "view",
            Self::MaterializedView => "materialized view",
            Self::InnerTable => "inner table of",
            Self::Handler => "handler",
        })
    }
}

/// What one object is called.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Key {
    pub kind: Kind,
    /// For tables, views and dictionaries, and for row policies.
    pub database: Option<String>,
    pub name: String,
}

impl Key {
    pub(crate) fn new(kind: Kind, name: impl Into<String>) -> Self {
        Self { kind, database: None, name: name.into() }
    }

    pub(crate) fn within(kind: Kind, database: impl Into<String>, name: impl Into<String>) -> Self {
        Self { kind, database: Some(database.into()), name: name.into() }
    }

    /// `database.name`, for people.
    pub(crate) fn table(&self) -> String {
        format!("{}.{}", self.database.as_deref().unwrap_or_default(), self.name)
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.database {
            _ if self.kind == Kind::Grant => f.write_str(&self.name),
            Some(database) => write!(f, "{} {database}.{}", self.kind, self.name),
            None => write!(f, "{} {}", self.kind, self.name),
        }
    }
}

/// Where a node keeps the definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Stored {
    /// On its own disk. Other nodes hear of a change only when somebody tells them.
    Locally,
    InKeeper,
    /// ClickHouse does not say: it never does for SQL functions.
    Unknown,
}

/// One table in Keeper, and which of its replicas this node is.
///
/// Two nodes share rows only when `keeper` and `path` are the same. Equal replica names say nothing:
/// every shard has an `r1`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReplicaId {
    /// `default`, unless the table names an auxiliary Keeper.
    pub keeper: String,
    /// With all macros filled in.
    pub path: String,
    pub replica: String,
}

/// What only tables have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Table {
    /// It keeps rows on this node, rather than reading them from somewhere else.
    pub has_own_data: bool,
    /// `None` when the engine does not say.
    pub rows: Option<u64>,
    /// `None` for a table that does not replicate.
    pub replica: Option<ReplicaId>,
    /// It needs a dictionary or a Join table to exist first.
    pub loads_after_others: bool,
}

/// The hash of a definition with its secrets. Not printed: a weak password can be guessed from it.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Digest(String);

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Digest")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Object {
    #[serde(flatten)]
    pub key: Key,
    /// The statement ClickHouse prints for it, with `[HIDDEN]` for secrets.
    pub definition: String,
    /// `definition` without what may differ between replicas. Equal text means the same object,
    /// apart from secrets and Keeper paths.
    pub normalized: String,
    pub uuid: Option<String>,
    /// Of a database, a table or a view.
    pub engine: Option<String>,
    pub stored: Stored,
    /// ClickHouse left a secret out of `definition`.
    pub hides_secret: bool,
    pub table: Option<Table>,
    #[serde(skip)]
    pub(crate) digest: Option<Digest>,
    /// The place of a grant among all grants. A later line can undo part of an earlier one.
    #[serde(skip)]
    pub(crate) line: usize,
    /// The user or role a grant is for.
    #[serde(skip)]
    pub(crate) grantee: Option<Key>,
}

impl Object {
    pub(crate) fn new(key: Key, definition: String, stored: Stored) -> Self {
        Self {
            key,
            normalized: definition::comparable(&definition),
            hides_secret: definition::hides_secret(&definition),
            definition,
            uuid: None,
            engine: None,
            stored,
            table: None,
            digest: None,
            line: 0,
            grantee: None,
        }
    }

    /// Rows written to this table on one node never reach another. Neither do those of a Memory
    /// table, but a restart empties that anyway.
    #[must_use]
    pub fn keeps_rows_to_itself(&self) -> bool {
        let table = self.table.as_ref();
        // A Distributed table has data of its own only until it has sent it on.
        table.is_some_and(|t| t.has_own_data && t.replica.is_none()) && self.engine.as_deref() != Some("Distributed")
    }
}

/// Everything that defines one node's schema, except what its configuration files define.
///
/// It never contains a secret ClickHouse would hide, so it may be printed and stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inventory {
    pub node: String,
    pub version: String,
    /// The `shard` macro.
    pub shard: Option<String>,
    /// The `replica` macro.
    pub replica: Option<String>,
    /// Sorted by key.
    pub objects: Vec<Object>,
    /// Tables somebody detached. They still take space, and their names are still taken.
    pub detached: Vec<Key>,
    /// Why the secrets of this node cannot be read. `None` when they can, and when nobody asked.
    pub secrets_withheld: Option<String>,
    /// What this inventory does not cover.
    pub notes: Vec<String>,
    /// Where `CREATE USER … IN` can put things: name, and whether it is Keeper.
    #[serde(skip)]
    pub(crate) access_storages: Vec<(String, bool)>,
    /// Every user and role, also those of configuration files.
    #[serde(skip)]
    pub(crate) grantees: BTreeSet<Key>,
    /// Each privilege with the group it is in, such as `ALTER UPDATE` in `ALTER TABLE`. Read only
    /// when something is revoked.
    #[serde(skip)]
    pub(crate) privilege_groups: HashMap<String, String>,
}

/// Databases whose tables are defined on the node itself. Those of any other engine show tables
/// that live elsewhere, and listing them may open connections.
const OWN_TABLES: [&str; 5] = ["Atomic", "Ordinary", "Memory", "Lazy", "Replicated"];

const SYNTAX_ERROR: i32 = 62;

const SHOW_SECRETS: &str = "format_display_secrets_in_show_and_select";
const SHOW_UUIDS: &str = "show_table_uuid_in_table_create_query_if_not_nil";

const TABLES: &str = "FROM system.tables AS t
    WHERE NOT t.is_temporary AND has({databases:Array(String)}, t.database) ORDER BY t.database, t.name";

impl Inventory {
    /// # Errors
    /// When the node cannot be asked or is still loading its tables, and when the user may not see
    /// everything: ClickHouse leaves out what a user may not see without saying so.
    pub async fn read(sql: &dyn Sql, node: &Node, secrets: Secrets) -> Result<Self> {
        Reader { sql: &Ours(sql), node }.inventory(secrets).await
    }

    #[must_use]
    pub fn get(&self, key: &Key) -> Option<&Object> {
        self.objects.binary_search_by(|object| object.key.cmp(key)).ok().map(|i| &self.objects[i])
    }

    /// Such a database copies its own tables to every node that joins it.
    pub(crate) fn is_replicated_database(&self, name: &str) -> bool {
        self.get(&Key::new(Kind::Database, name)).is_some_and(|d| d.engine.as_deref() == Some("Replicated"))
    }
}

/// The definition of one object with its secrets.
///
/// # Errors
/// When the node does not show it, or no longer has the object.
pub(crate) async fn with_secrets(sql: &dyn Sql, node: &Node, key: &Key) -> Result<SecretString> {
    Reader { sql, node }.with_secrets(key).await
}

/// Whether keephouse is tested with this version: 26.3 and newer.
pub(crate) fn is_supported(version: &str) -> bool {
    let mut parts = version.split('.').map(|part| part.parse().unwrap_or(0));
    (parts.next().unwrap_or(0), parts.next().unwrap_or(0)) >= OLDEST_SUPPORTED
}

struct Reader<'a> {
    sql: &'a dyn Sql,
    node: &'a Node,
}

/// `query`, with the settings that decide how definitions are printed. A profile may change them.
fn printed(query: Query) -> Query {
    let fixed = [
        (SHOW_SECRETS, "0"),
        (SHOW_UUIDS, "0"),
        ("show_create_query_identifier_quoting_rule", "when_necessary"),
        ("show_create_query_identifier_quoting_style", "Backticks"),
    ];
    let mut settings: BTreeMap<_, _> = fixed.map(|(name, value)| (name.to_owned(), value.to_owned())).into();
    settings.extend(query.settings);
    Query { settings, ..query }
}

#[derive(Deserialize)]
struct Named {
    name: String,
    definition: String,
    #[serde(default)]
    in_keeper: bool,
}

#[derive(Deserialize)]
struct Database {
    name: String,
    engine: String,
    engine_full: String,
    uuid: String,
    comment: String,
}

#[derive(Deserialize)]
struct TableRow {
    database: String,
    name: String,
    uuid: String,
    engine: String,
    definition: String,
    has_own_data: bool,
    rows: Option<u64>,
    loads_after_others: bool,
}

/// What the statements of `SHOW ACCESS` say, and what else is needed to read them.
#[derive(Default)]
struct Access {
    objects: Vec<Object>,
    storages: Vec<(String, bool)>,
    grantees: BTreeSet<Key>,
    privilege_groups: HashMap<String, String>,
}

/// A nil UUID means there is none.
fn uuid(text: String) -> Option<String> {
    (!text.trim_matches(['0', '-']).is_empty()).then_some(text)
}

impl Reader<'_> {
    fn unreadable(&self, what: &str, why: impl fmt::Display) -> Error {
        Error::Sql { node: self.node.name.clone(), code: None, message: format!("cannot read its {what}: {why}") }
    }

    async fn rows<T: DeserializeOwned>(&self, what: &str, query: Query) -> Result<Vec<T>> {
        let is_secret = query.secret;
        self.sql.query(self.node, &printed(query)).await?.decode().map_err(|error| match error {
            // It quotes the row.
            _ if is_secret => self.unreadable(what, "the answer has another form than expected"),
            error => self.unreadable(what, error),
        })
    }

    async fn holds(&self, grant: &str) -> Result<bool> {
        let rows = self.sql.query(self.node, &Query::new(format!("CHECK GRANT {grant}"))).await?;
        Ok(rows.rows == [[serde_json::json!(1)]])
    }

    /// Refuse a view that ClickHouse would silently cut short.
    async fn check_rights(&self, version: &str) -> Result<()> {
        const NEEDED: [&str; 4] = [
            "SHOW DATABASES, SHOW TABLES, SHOW DICTIONARIES, SHOW COLUMNS ON *.*",
            "SHOW NAMED COLLECTIONS ON *",
            "SHOW ACCESS ON *.*",
            "SELECT ON system.*",
        ];
        let held = try_join_all(NEEDED.iter().map(|grant| self.holds(grant))).await.map_err(|error| match error {
            Error::Sql { code: Some(SYNTAX_ERROR), .. } => {
                let reason =
                    format!("{} runs ClickHouse {version}, which cannot say what a user may see", self.node.name);
                Refusal::new("partial-view", reason).with_fix("Upgrade it to 26.3 or newer").into()
            }
            error => error,
        })?;
        let missing: Vec<&str> = NEEDED.iter().zip(held).filter(|(_, held)| !held).map(|(grant, _)| *grant).collect();
        if missing.is_empty() {
            return Ok(());
        }
        let reason = format!("the ClickHouse user may not see everything on {}", self.node.name);
        let fix = missing.iter().map(|grant| format!("GRANT {grant} TO <user>")).collect::<Vec<_>>().join("; ");
        Err(Refusal::new("partial-view", reason).with_fix(format!("Run {fix}")).into())
    }

    /// Why secrets cannot be read, if so.
    async fn secrets_withheld(&self) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct Setting {
            value: String,
        }
        let shown =
            Query::new("SELECT value FROM system.server_settings WHERE name = 'display_secrets_in_show_and_select'");
        let answers = try_join!(
            // This is no secret. It shows whether the connection would carry one.
            self.rows::<Setting>("server settings", shown.secret()),
            self.holds("displaySecretsInShowAndSelect ON *.*"),
            self.holds("SHOW NAMED COLLECTIONS SECRETS ON *")
        );
        let (shown, all, collections) = match answers {
            Err(Error::Refused(why)) => {
                return Ok(Some(why.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ")));
            }
            answers => answers?,
        };
        if shown.first().is_none_or(|setting| setting.value != "1") {
            return Ok(Some(format!(
                "{} hides them. Set <display_secrets_in_show_and_select>1</display_secrets_in_show_and_select> in its \
                 server configuration and restart it",
                self.node.name
            )));
        }
        if !(all && collections) {
            return Ok(Some(format!(
                "the ClickHouse user may not see them on {}. Run GRANT displaySecretsInShowAndSelect ON *.* TO <user>; \
                 GRANT SHOW NAMED COLLECTIONS SECRETS ON * TO <user>",
                self.node.name
            )));
        }
        Ok(None)
    }

    async fn inventory(&self, secrets: Secrets) -> Result<Inventory> {
        let (server, macros) = try_join!(system::server(self.sql, self.node), system::macros(self.sql, self.node))?;
        self.check_rights(&server.version).await?;
        check_loaded(self.sql, self.node).await?;
        let mut inventory = Inventory {
            node: self.node.name.clone(),
            version: server.version,
            shard: macros.get("shard").cloned(),
            replica: macros.get("replica").cloned(),
            objects: Vec::new(),
            detached: Vec::new(),
            secrets_withheld: None,
            notes: Vec::new(),
            access_storages: Vec::new(),
            grantees: BTreeSet::new(),
            privilege_groups: HashMap::new(),
        };
        let databases = self.databases().await?;
        let names = own_databases(databases.iter().map(|d| (d.name.as_str(), d.engine.as_str())));
        let (tables, detached, others, access, notes) = try_join!(
            self.tables(&names),
            detached_tables(self.sql, self.node, &names),
            self.simple_objects(),
            self.access(),
            self.not_covered()
        )?;
        inventory.objects.extend(tables);
        inventory.objects.extend(others);
        inventory.objects.extend(access.objects);
        inventory.objects.extend(databases.into_iter().map(database));
        inventory.objects.sort_by(|a, b| a.key.cmp(&b.key));
        inventory.objects.dedup_by(|a, b| a.key == b.key);
        inventory.detached = detached;
        inventory.access_storages = access.storages;
        inventory.grantees = access.grantees;
        inventory.privilege_groups = access.privilege_groups;
        inventory.notes = notes;
        let users = inventory.grantees.iter().filter(|key| key.kind == Kind::User);
        let shared = users.filter(|user| inventory.grantees.contains(&Key::new(Kind::Role, &user.name)));
        let shared: Vec<String> = shared
            .map(|user| {
                format!(
                    "{} has a user and a role that are both called {}. For grants it is known which of the two is \
                     meant, but not for policies, quotas and profiles",
                    inventory.node, user.name
                )
            })
            .collect();
        inventory.notes.extend(shared);
        if !is_supported(&inventory.version) {
            let note =
                format!("{} runs ClickHouse {}; only 26.3 and newer are tested", inventory.node, inventory.version);
            inventory.notes.push(note);
        }
        if secrets == Secrets::Send && inventory.objects.iter().any(|object| object.hides_secret) {
            inventory.secrets_withheld = self.secrets_withheld().await?;
            if inventory.secrets_withheld.is_none() {
                self.add_digests(&mut inventory.objects, &names).await?;
            }
        }
        let stored_in_keeper: BTreeSet<String> = inventory
            .objects
            .iter()
            .filter(|object| object.key.kind == Kind::Database && inventory.is_replicated_database(&object.key.name))
            .map(|object| object.key.name.clone())
            .collect();
        for object in &mut inventory.objects {
            if object.key.kind >= Kind::Table
                && object.key.database.as_ref().is_some_and(|d| stored_in_keeper.contains(d))
            {
                object.stored = Stored::InKeeper;
            }
        }
        Ok(inventory)
    }

    async fn databases(&self) -> Result<Vec<Database>> {
        self.rows(
            "databases",
            Query::new(
                "SELECT name, engine, engine_full, toString(d.uuid) AS uuid, comment FROM system.databases AS d
                WHERE name NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')",
            ),
        )
        .await
    }

    async fn tables(&self, databases: &str) -> Result<Vec<Object>> {
        let query = Query::new(format!(
            "SELECT t.database AS database, t.name AS name, toString(t.uuid) AS uuid, t.engine AS engine,
                t.create_table_query AS definition, toBool(t.has_own_data) AS has_own_data, t.total_rows AS rows,
                toBool(notEmpty(t.loading_dependencies_table)) AS loads_after_others {TABLES}"
        ))
        .param("databases", databases)
        .setting(SHOW_UUIDS, 1);
        let mut tries = 0;
        loop {
            let (rows, replicas) =
                try_join!(self.rows::<TableRow>("tables", query.clone()), replica_ids(self.sql, self.node))?;
            // The two answers may be from before and after somebody created a table.
            let unknown = rows.iter().find(|t| {
                t.engine.starts_with("Replicated") && !replicas.contains_key(&(t.database.clone(), t.name.clone()))
            });
            match unknown {
                None => return Ok(table_objects(rows, replicas)),
                Some(_) if tries < 3 => tries += 1,
                Some(t) => {
                    let why = format!("it does not say where {}.{} is in Keeper", t.database, t.name);
                    return Err(self.unreadable("tables", why));
                }
            }
        }
    }

    /// Everything that is a name and a statement in a system table of its own.
    async fn simple_objects(&self) -> Result<Vec<Object>> {
        #[derive(Deserialize)]
        struct Column {
            table: String,
            name: String,
        }
        // Handlers are new in 26.12, and so is the column that says where workloads are kept.
        let columns = self
            .rows::<Column>(
                "system tables",
                Query::new(
                    "SELECT table, name FROM system.columns
                    WHERE database = 'system' AND table IN ('workloads', 'resources', 'handlers')",
                ),
            )
            .await?;
        let has = |table: &str, name: &str| columns.iter().any(|c| c.table == table && c.name == name);
        let mut reads = vec![
            (
                Kind::Function,
                "SELECT name, create_query AS definition FROM system.functions WHERE origin = 'SQLUserDefined'"
                    .to_owned(),
                false,
            ),
            (
                Kind::NamedCollection,
                "SELECT name, create_query AS definition, (SELECT toBool(match(any(value), 'keeper')) FROM system.server_settings
                        WHERE name = 'named_collections_storage.type') AS in_keeper
                FROM system.named_collections WHERE source = 'SQL'"
                    .to_owned(),
                true,
            ),
        ];
        for (kind, table) in [(Kind::Workload, "workloads"), (Kind::Resource, "resources")] {
            if has(table, "create_query") {
                let known = has(table, "source");
                let source = if known { "toBool(source = 'keeper')" } else { "false" };
                let query = format!(
                    "SELECT name, create_query AS definition, {source} AS in_keeper FROM system.{table}
                    WHERE name != ''"
                );
                reads.push((kind, query, known));
            }
        }
        if has("handlers", "create_query") {
            let query = "SELECT name, create_query AS definition FROM system.handlers WHERE create_query != ''";
            reads.push((Kind::Handler, query.to_owned(), true));
        }
        let reads = reads.into_iter().map(async |(kind, query, says_where)| {
            let rows = self.rows::<Named>(&format!("{kind}s"), Query::new(query)).await?;
            Ok::<_, Error>(
                rows.into_iter()
                    .map(|row| {
                        let stored = match (says_where, row.in_keeper) {
                            (false, _) => Stored::Unknown,
                            (true, true) => Stored::InKeeper,
                            (true, false) => Stored::Locally,
                        };
                        Object::new(Key::new(kind, row.name), row.definition, stored)
                    })
                    .collect::<Vec<_>>(),
            )
        });
        Ok(try_join_all(reads).await?.into_iter().flatten().collect())
    }

    /// Users and all that, with the storages new ones can go to.
    async fn access(&self) -> Result<Access> {
        #[derive(Deserialize)]
        struct Storage {
            name: String,
            r#type: String,
        }
        #[derive(Deserialize)]
        struct Entity {
            kind: Kind,
            database: Option<String>,
            name: String,
            storage: String,
        }
        let storages = self.rows::<Storage>(
            "user directories",
            Query::new("SELECT name, type FROM system.user_directories ORDER BY precedence"),
        );
        let entities = self.rows::<Entity>(
            "users",
            Query::new(
                "SELECT 'user' AS kind, NULL AS database, name, storage FROM system.users
                UNION ALL SELECT 'role', NULL, name, storage FROM system.roles
                UNION ALL SELECT 'settings-profile', NULL, name, storage FROM system.settings_profiles
                UNION ALL SELECT 'quota', NULL, name, storage FROM system.quotas
                UNION ALL SELECT 'row-policy', database,
                    concat(short_name, ' ON ', if(table = '', '*', table)), storage FROM system.row_policies",
            ),
        );
        let (storages, entities, lines) = try_join!(storages, entities, self.statements("SHOW ACCESS"))?;
        // Those of other types are configuration files or services such as LDAP.
        let storages = storages
            .into_iter()
            .filter(|s| ["local_directory", "local directory", "replicated", "memory"].contains(&s.r#type.as_str()))
            .map(|s| (s.name, s.r#type == "replicated"))
            .collect();
        let mut found = Access { storages, ..Access::default() };
        let mut stored: HashMap<Key, bool> = HashMap::new();
        for Entity { kind, database, name, storage } in entities {
            let key = Key { kind, database, name };
            if [Kind::User, Kind::Role].contains(&kind) {
                found.grantees.insert(key.clone());
            }
            if let Some((_, in_keeper)) = found.storages.iter().find(|(name, _)| *name == storage) {
                stored.insert(key, *in_keeper);
            }
        }
        if lines.iter().any(|line| line.starts_with("REVOKE ")) {
            found.privilege_groups = self.privilege_groups().await?;
        }
        // Of a user and a role with one name, how many lines are still to come for the user.
        let mut of_user: HashMap<String, usize> = HashMap::new();
        for (n, line) in lines.iter().enumerate() {
            let unknown = || {
                let why = format!("cannot tell whom or what this is about. Give it a simpler name: {line}");
                self.unreadable("users and grants", why)
            };
            if !(line.starts_with("GRANT ") || line.starts_with("REVOKE ")) {
                let key = access_key(line).ok_or_else(unknown)?;
                if let Some(in_keeper) = stored.get(&key) {
                    found.objects.push(Object { line: n, ..Object::new(key, line.clone(), place(*in_keeper)) });
                }
                continue;
            }
            let name = definition::grantee(line).ok_or_else(unknown)?;
            let (user, role) = (Key::new(Kind::User, &name), Key::new(Kind::Role, &name));
            let is_shared = found.grantees.contains(&user) && found.grantees.contains(&role);
            if is_shared && !of_user.contains_key(&name) {
                of_user.insert(name.clone(), self.lines_of_user(&name, &lines[n..]).await?);
            }
            let is_for_role = match of_user.get_mut(&name) {
                Some(0) => true,
                Some(left) => {
                    *left -= 1;
                    false
                }
                None => !found.grantees.contains(&user),
            };
            let grantee = if is_for_role { role } else { user };
            let Some(in_keeper) = stored.get(&grantee) else { continue };
            let key = if is_shared && is_for_role { format!("{line} (the role)") } else { line.clone() };
            found.objects.push(Object {
                line: n,
                grantee: Some(grantee),
                ..Object::new(Key::new(Kind::Grant, key), line.clone(), place(*in_keeper))
            });
        }
        Ok(found)
    }

    /// How many of `lines`, which start with the first one for `name`, are for the user and not for
    /// the role of that name. `SHOW ACCESS` prints users first, and `SHOW GRANTS` takes the user.
    async fn lines_of_user(&self, name: &str, lines: &[String]) -> Result<usize> {
        let of_user = self.statements(&format!("SHOW GRANTS FOR {}", ident(name))).await?;
        let mine = lines.iter().filter(|line| definition::grantee(line).as_deref() == Some(name));
        if mine.take(of_user.len()).ne(of_user.iter()) {
            return Err(self.unreadable(
                "users and grants",
                format!("the grants of {name}, which is both a user and a role, changed. Run the command again"),
            ));
        }
        Ok(of_user.len())
    }

    /// What a `SHOW` query prints. Its column is named after the query.
    async fn statements(&self, show: &str) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Line {
            line: String,
        }
        let mut rows = self.sql.query(self.node, &printed(Query::new(show))).await?;
        rows.columns = vec!["line".into()];
        let rows = rows.decode::<Line>().map_err(|e| self.unreadable("users and grants", e))?;
        Ok(rows.into_iter().map(|row| row.line).collect())
    }

    async fn privilege_groups(&self) -> Result<HashMap<String, String>> {
        #[derive(Deserialize)]
        struct Privilege {
            name: String,
            parent: String,
        }
        let query = Query::new(
            "SELECT toString(privilege) AS name, toString(parent_group) AS parent FROM system.privileges
            WHERE isNotNull(parent_group)",
        );
        let rows = self.rows::<Privilege>("privileges", query).await?;
        Ok(rows.into_iter().map(|row| (row.name, row.parent)).collect())
    }

    /// What exists here and is not in the inventory.
    async fn not_covered(&self) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Count {
            n: u64,
        }
        let query = Query::new("SELECT count() AS n FROM system.functions WHERE toString(origin) = 'WasmUserDefined'");
        let functions = self.rows::<Count>("functions", query).await?.first().map_or(0, |count| count.n);
        Ok((functions > 0)
            .then(|| format!("{} has {functions} WebAssembly functions, which are not compared", self.node.name))
            .into_iter()
            .collect())
    }

    /// Hash the definitions that hide something on the server, so that two nodes can be compared
    /// without fetching a secret.
    async fn add_digests(&self, objects: &mut [Object], databases: &str) -> Result<()> {
        #[derive(Deserialize)]
        struct Hash {
            database: Option<String>,
            name: String,
            uuid: Option<String>,
            digest: String,
        }
        // Users are left out: each node salts a password itself, so equal ones have different hashes.
        let kinds: [(&[Kind], String); 6] = [
            (
                &[Kind::Table, Kind::Dictionary, Kind::View, Kind::MaterializedView, Kind::InnerTable],
                format!(
                    "SELECT t.database AS database, t.name AS name, toString(t.uuid) AS uuid,
                        hex(SHA256(t.create_table_query)) AS digest {TABLES}"
                ),
            ),
            (&[Kind::Database], digests("name", "engine_full", "system.databases")),
            (&[Kind::NamedCollection], digests("name", "create_query", "system.named_collections")),
            (&[Kind::Function], digests("name", "create_query", "system.functions WHERE origin = 'SQLUserDefined'")),
            (&[Kind::Handler], digests("name", "create_query", "system.handlers")),
            (
                &[Kind::RowPolicy],
                format!(
                    "SELECT database, {POLICY} AS name, NULL AS uuid, hex(SHA256(ifNull(select_filter, ''))) AS digest
                    FROM system.row_policies"
                ),
            ),
        ];
        for (kinds, sql) in kinds {
            let is_hidden = |object: &&mut Object| object.hides_secret && kinds.contains(&object.key.kind);
            if !objects.iter_mut().any(|object| is_hidden(&object)) {
                continue;
            }
            // From its hash a weak password can be guessed.
            let query = Query::new(sql).setting(SHOW_SECRETS, 1).secret();
            let query = if kinds.contains(&Kind::Table) { query.param("databases", databases) } else { query };
            let mut by_name = HashMap::new();
            let mut by_uuid = HashMap::new();
            for hash in self.rows::<Hash>("definitions", query).await? {
                if let Some(id) = hash.uuid.and_then(uuid) {
                    by_uuid.insert(id, hash.digest.clone());
                }
                by_name.insert((hash.database, hash.name), hash.digest);
            }
            for object in objects.iter_mut().filter(is_hidden) {
                let digest = match &object.uuid {
                    Some(id) if kinds.contains(&Kind::Table) => by_uuid.get(id),
                    // It is listed under the name of its view.
                    None if object.key.kind == Kind::InnerTable => None,
                    _ => by_name.get(&(object.key.database.clone(), object.key.name.clone())),
                };
                object.digest = digest.cloned().map(Digest);
            }
        }
        Ok(())
    }

    async fn with_secrets(&self, key: &Key) -> Result<SecretString> {
        #[derive(Deserialize)]
        struct Definition {
            definition: String,
        }
        #[derive(Deserialize)]
        struct Policy {
            short_name: String,
            table: String,
        }
        let gone = || self.unreadable("schema", format!("{key} is gone"));
        let of = |table: &str| {
            Query::new(format!("SELECT create_query AS definition FROM {table} AS t WHERE t.name = {{name:String}}"))
        };
        let database = key.database.as_deref().unwrap_or_default();
        let query = match key.kind {
            Kind::User => Query::new(format!("SHOW CREATE USER {}", ident(&key.name))),
            Kind::NamedCollection => of("system.named_collections"),
            Kind::Handler => of("system.handlers"),
            Kind::Function => of("(SELECT * FROM system.functions WHERE origin = 'SQLUserDefined')"),
            Kind::RowPolicy => {
                let query = Query::new(format!(
                    "SELECT short_name, table FROM system.row_policies
                    WHERE database = {{database:String}} AND {POLICY} = {{name:String}}"
                ));
                let query = query.param("database", database).param("name", &key.name);
                let Policy { short_name, table } = self.rows("row policies", query).await?.pop().ok_or_else(gone)?;
                let table = if table.is_empty() { "*".to_owned() } else { ident(&table) };
                Query::new(format!("SHOW CREATE ROW POLICY {} ON {}.{table}", ident(&short_name), ident(database)))
            }
            Kind::Database => Query::new(
                "SELECT name, engine, engine_full, toString(d.uuid) AS uuid, comment FROM system.databases AS d
                WHERE name = {name:String}",
            ),
            _ => Query::new(
                "SELECT create_table_query AS definition FROM system.tables
                WHERE database = {database:String} AND name = {name:String}",
            )
            .param("database", database),
        };
        let query = query.param("name", &key.name).setting(SHOW_SECRETS, 1).setting(SHOW_UUIDS, 1).secret();
        let text = if key.kind == Kind::Database {
            let row = self.rows::<Database>("databases", query).await?.pop().ok_or_else(gone)?;
            self::database(row).definition
        } else {
            let mut rows = self.sql.query(self.node, &printed(query)).await?;
            rows.columns = vec!["definition".into()];
            // The usual error would quote the row.
            let rows = rows.decode::<Definition>().map_err(|_| self.unreadable("schema", "not a definition"))?;
            rows.into_iter().next_back().ok_or_else(gone)?.definition
        };
        let text = SecretString::from(text);
        if definition::hides_secret(secrecy::ExposeSecret::expose_secret(&text)) {
            return Err(self.unreadable("schema", format!("it still hides the secrets of {key}")));
        }
        Ok(text)
    }
}

/// What a row policy is called here: a table can have a policy of the same name as another table.
const POLICY: &str = "concat(short_name, ' ON ', if(table = '', '*', table))";

fn digests(name: &str, text: &str, from: &str) -> String {
    format!("SELECT NULL AS database, {name} AS name, NULL AS uuid, hex(SHA256({text})) AS digest FROM {from}")
}

fn place(in_keeper: bool) -> Stored {
    if in_keeper { Stored::InKeeper } else { Stored::Locally }
}

/// What a `CREATE` line of `SHOW ACCESS` is about.
fn access_key(line: &str) -> Option<Key> {
    let kind = [
        ("CREATE USER ", Kind::User),
        ("CREATE ROLE ", Kind::Role),
        ("CREATE SETTINGS PROFILE ", Kind::SettingsProfile),
        ("CREATE QUOTA ", Kind::Quota),
        ("CREATE ROW POLICY ", Kind::RowPolicy),
    ]
    .into_iter()
    .find_map(|(start, kind)| line.starts_with(start).then_some(kind))?;
    let name = definition::created_name(line)?;
    if kind == Kind::RowPolicy {
        let (database, table) = definition::policy_place(line)?;
        return Some(Key::within(kind, database, format!("{name} ON {table}")));
    }
    Some(Key::new(kind, name))
}

fn database(row: Database) -> Object {
    let id = uuid(row.uuid);
    let mut text = format!("CREATE DATABASE {}", ident(&row.name));
    if let Some(id) = &id {
        text.push_str(&format!(" UUID {}", literal(id)));
    }
    text.push_str(&format!(" ENGINE = {}", row.engine_full));
    if !row.comment.is_empty() {
        text.push_str(&format!(" COMMENT {}", literal(&row.comment)));
    }
    Object {
        uuid: id,
        engine: Some(row.engine),
        ..Object::new(Key::new(Kind::Database, row.name), text, Stored::Locally)
    }
}

fn table_objects(rows: Vec<TableRow>, mut replicas: HashMap<(String, String), ReplicaId>) -> Vec<Object> {
    let owners: HashMap<String, String> = rows.iter().map(|t| (t.uuid.clone(), t.name.clone())).collect();
    rows.into_iter()
        .filter(|t| !is_unfinished(&t.name))
        .map(|t| {
            let key = if let Some(name) = inner_table_name(&t.name, &owners) {
                Key::within(Kind::InnerTable, &t.database, name)
            } else {
                let kind = [
                    ("CREATE MATERIALIZED VIEW ", Kind::MaterializedView),
                    ("CREATE VIEW ", Kind::View),
                    ("CREATE DICTIONARY ", Kind::Dictionary),
                ]
                .into_iter()
                .find_map(|(start, kind)| t.definition.starts_with(start).then_some(kind))
                .unwrap_or(Kind::Table);
                Key::within(kind, &t.database, &t.name)
            };
            let table = Table {
                replica: replicas.remove(&(t.database, t.name)),
                has_own_data: t.has_own_data || system::keeps_local_files(&t.engine),
                rows: t.rows,
                loads_after_others: t.loads_after_others,
            };
            Object {
                uuid: uuid(t.uuid),
                engine: Some(t.engine),
                table: Some(table),
                ..Object::new(key, t.definition, Stored::Locally)
            }
        })
        .collect()
}

/// A table that is filled under this name, and then takes the place of another: for `CREATE OR REPLACE`
/// and `CREATE … AS SELECT`, or for the refresh of a view.
#[must_use]
pub fn is_unfinished(name: &str) -> bool {
    name.starts_with("_tmp_replace_") || name.starts_with(".tmp.inner")
}

/// The view an inner table belongs to: `.inner_id.<uuid of the view>`, `.inner.<name>` in an
/// Ordinary database, and `.inner_id.tags.<uuid>` and the like for a TimeSeries table.
fn inner_table_name(name: &str, owners: &HashMap<String, String>) -> Option<String> {
    if let Some(view) = name.strip_prefix(".inner.") {
        return Some(view.to_owned());
    }
    let rest = name.strip_prefix(".inner_id.")?;
    let (part, id) = rest.rsplit_once('.').unwrap_or(("", rest));
    let owner = owners.get(id).cloned().unwrap_or_else(|| id.to_owned());
    Some(if part.is_empty() { owner } else { format!("{owner} ({part})") })
}

/// The databases with tables of their own, as an `Array(String)` parameter.
fn own_databases<'a>(databases: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let own = databases.filter(|(_, engine)| OWN_TABLES.contains(engine)).map(|(name, _)| literal(name));
    format!("[{}]", own.collect::<Vec<_>>().join(","))
}

/// The same, from the server.
pub(crate) async fn read_own_databases(sql: &dyn Sql, node: &Node) -> Result<String> {
    #[derive(Deserialize)]
    struct Row {
        name: String,
        engine: String,
    }
    let rows = sql.query(node, &Query::new("SELECT name, engine FROM system.databases")).await?.decode::<Row>()?;
    Ok(own_databases(rows.iter().map(|row| (row.name.as_str(), row.engine.as_str()))))
}

/// `databases` comes from [`own_databases`]. For some other databases the server refuses to answer.
pub(crate) async fn detached_tables(sql: &dyn Sql, node: &Node, databases: &str) -> Result<Vec<Key>> {
    #[derive(Deserialize)]
    struct Row {
        database: String,
        name: String,
    }
    let query = Query::new(
        "SELECT t.database AS database, t.table AS name FROM system.detached_tables AS t
        WHERE has({databases:Array(String)}, t.database) ORDER BY database, name",
    )
    .param("databases", databases);
    let rows = sql.query(node, &query).await?.decode::<Row>()?;
    Ok(rows.into_iter().map(|t| Key::within(Kind::Table, t.database, t.name)).collect())
}

/// Tables that were dropped without `SYNC`: the UUIDs and names that are still taken for a while.
pub(crate) async fn dropped_tables(sql: &dyn Sql, node: &Node) -> Result<Vec<(Option<String>, Key)>> {
    #[derive(Deserialize)]
    struct Row {
        database: String,
        name: String,
        uuid: String,
    }
    let query = Query::new("SELECT database, table AS name, toString(uuid) AS uuid FROM system.dropped_tables");
    let rows = sql.query(node, &query).await?.decode::<Row>()?;
    Ok(rows.into_iter().map(|row| (uuid(row.uuid), Key::within(Kind::Table, row.database, row.name))).collect())
}

/// Refuse a node that is still starting: it shows only the tables it has loaded so far. Also one that could
/// not load a table: it answers no question about any table until it is started again.
pub(crate) async fn check_loaded(sql: &dyn Sql, node: &Node) -> Result<()> {
    let loading = system::loading(sql, node).await?;
    if loading.waiting > 0 {
        let reason = format!("{} is still loading its tables: {} jobs are left", node.name, loading.waiting);
        return Err(Refusal::new("still-loading", reason).with_fix("Wait and run the command again").into());
    }
    // Without this one only `ON CLUSTER` does not work.
    let Some(failed) = loading.failures.iter().find(|failed| failed.job != "startup ddl worker") else {
        return Ok(());
    };
    let reason = format!("{} could not `{}` when it started: {}", node.name, failed.job, failed.reason);
    Err(Refusal::new("failed-to-load", reason).with_fix("Repair or remove that table and restart the server").into())
}

/// Where each replicated table is in Keeper. This does not ask Keeper, so it works while a node is
/// cut off.
pub(crate) async fn replica_ids(sql: &dyn Sql, node: &Node) -> Result<HashMap<(String, String), ReplicaId>> {
    #[derive(Deserialize)]
    struct Row {
        database: String,
        table: String,
        #[serde(flatten)]
        id: ReplicaId,
    }
    let query = Query::new(
        "SELECT database, table, zookeeper_name AS keeper, zookeeper_path AS path, replica_name AS replica
        FROM system.replicas",
    );
    let rows = sql.query(node, &query).await?.decode::<Row>()?;
    Ok(rows.into_iter().map(|row| ((row.database, row.table), row.id)).collect())
}

/// Group names by what each of them has.
pub(crate) fn grouped<V: Ord>(pairs: impl IntoIterator<Item = (String, V)>) -> BTreeMap<V, Vec<String>> {
    let mut groups: BTreeMap<V, Vec<String>> = BTreeMap::new();
    for (node, value) in pairs {
        groups.entry(value).or_default().push(node);
    }
    groups
}

#[cfg(test)]
pub(crate) mod fixtures {
    use keephouse_core::{ClusterName, NodeId, NodeState, Phase};

    use super::*;

    pub fn object(key: Key, definition: &str) -> Object {
        Object::new(key, definition.into(), Stored::Locally)
    }

    pub fn grant(to: Kind, line: &str) -> Object {
        let grantee = definition::grantee(line).map(|name| Key::new(to, name));
        Object { grantee, ..object(Key::new(Kind::Grant, line), line) }
    }

    pub fn digest(object: Object, digest: &str) -> Object {
        Object { digest: Some(Digest(digest.into())), ..object }
    }

    /// `db.<name>` with the rest of its definition. `path` is where it is in Keeper.
    pub fn table(name: &str, rest: &str, path: Option<&str>) -> Object {
        let engine = rest.split("ENGINE = ").nth(1).unwrap().split(['(', ' ']).next().unwrap().to_owned();
        let table = Table {
            has_own_data: engine.contains("MergeTree"),
            rows: Some(3),
            replica: path.map(|path| ReplicaId { keeper: "default".into(), path: path.into(), replica: "r1".into() }),
            loads_after_others: false,
        };
        // As ClickHouse prints it.
        let quoted = if name.contains('.') { ident(name) } else { name.to_owned() };
        let object = object(Key::within(Kind::Table, "db", name), &format!("CREATE TABLE db.{quoted} {rest}"));
        Object { engine: Some(engine), table: Some(table), ..object }
    }

    pub fn machine() -> Node {
        Node {
            id: NodeId::new("i-1"),
            cluster: ClusterName::new("test"),
            name: "ch1".into(),
            roles: [].into(),
            shard: None,
            replica: None,
            keeper_id: None,
            host: "ch1".into(),
            address: None,
            phase: Phase::default(),
            operation: None,
            data_disks: None,
            zone: None,
            machine_type: None,
            image: None,
            state: NodeState::Running,
            launched_at: None,
            tags: [].into(),
        }
    }

    /// A node of shard 01 with a database `db`.
    pub fn node(name: &str, objects: Vec<Object>) -> Inventory {
        let database = object(Key::new(Kind::Database, "db"), "CREATE DATABASE db ENGINE = Atomic");
        let mut objects = objects;
        objects.push(Object { engine: Some("Atomic".into()), ..database });
        for (n, object) in objects.iter_mut().enumerate() {
            object.line = n;
        }
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        let grantees = objects.iter().map(|object| &object.key);
        let grantees = grantees.filter(|key| [Kind::User, Kind::Role].contains(&key.kind)).cloned().collect();
        let groups = [("ALTER UPDATE", "ALTER TABLE"), ("ALTER TABLE", "ALTER"), ("ALTER", "ALL"), ("SELECT", "ALL")];
        Inventory {
            node: name.into(),
            version: "26.3.1.1".into(),
            shard: Some("01".into()),
            replica: Some(name.into()),
            objects,
            detached: Vec::new(),
            secrets_withheld: None,
            notes: Vec::new(),
            access_storages: vec![("local_directory".into(), false)],
            grantees,
            privilege_groups: groups.map(|(name, group)| (name.into(), group.into())).into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use keephouse_core::sql::Rows;

    use super::fixtures::machine;
    use super::*;

    /// A server that has so many jobs left to load, and gave up on others.
    struct Starting(u64, &'static [&'static str]);

    #[async_trait]
    impl Sql for Starting {
        async fn query(&self, _: &Node, query: &Query) -> Result<Rows> {
            let row = |values: Vec<serde_json::Value>, columns: &[&str]| Rows {
                columns: columns.iter().map(ToString::to_string).collect(),
                rows: vec![values],
            };
            assert!(query.settings["log_comment"].starts_with("keephouse:"), "{}", query.sql);
            Ok(match query.sql.as_str() {
                sql if sql.starts_with("CHECK GRANT") => row(vec![1.into()], &["result"]),
                sql if sql.contains("asynchronous_loader") => {
                    let failure =
                        |job: &&str| serde_json::json!({"job": job, "given_up": false, "reason": "Unknown engine"});
                    let failures: Vec<_> = self.1.iter().map(failure).collect();
                    row(vec![self.0.into(), failures.len().into(), failures.into()], &["waiting", "failed", "failures"])
                }
                sql if sql.contains("system.macros") => {
                    row(vec!["shard".into(), "01".into()], &["macro", "substitution"])
                }
                sql if sql.contains("version()") => row(
                    vec!["host".into(), "26.3.1.1".into(), "id".into(), 1.into()],
                    &["host_name", "version", "uuid", "uptime_secs"],
                ),
                sql => panic!("a server that is starting must not be asked: {sql}"),
            })
        }

        async fn execute(&self, _: &Node, query: &Query) -> Result<()> {
            panic!("{}", query.sql)
        }
    }

    #[tokio::test]
    async fn a_node_that_is_starting_is_neither_read_nor_judged() {
        for (server, expected) in [
            (Starting(7, &[]), "ch1 is still loading its tables: 7 jobs are left [still-loading]"),
            (
                Starting(0, &["startup ddl worker", "load table db.t"]),
                "ch1 could not `load table db.t` when it started: Unknown engine [failed-to-load]",
            ),
        ] {
            let error = Inventory::read(&server, &machine(), Secrets::Avoid).await.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");

            let (here, peers, none) = (machine(), [machine()], crate::LostParts::new());
            let proof = crate::prove_complete(&server, &here, &peers, &none, std::time::Duration::ZERO).await;
            assert!(!proof.is_complete() && proof.unknown.len() == 2, "{proof}");
            assert!(proof.unknown.iter().all(|why| why.contains(expected)), "{proof}");
            let removal = crate::observe_removal(&server, &here, &peers).await.unwrap();
            assert!(!removal.peers[0].reachable && removal.parts_only_here.is_none(), "{removal:?}");
        }
        assert!(check_loaded(&Ours(&Starting(0, &["startup ddl worker"])), &machine()).await.is_ok());
    }

    #[test]
    fn tables_that_are_still_being_filled_are_left_out() {
        for (name, expected) in [
            ("_tmp_replace_4a3f_1", true),
            (".tmp.inner_id.1-2", true),
            ("tmp_replace", false),
            (".inner_id.1-2", false),
        ] {
            assert_eq!(is_unfinished(name), expected, "{name}");
        }
    }

    #[test]
    fn versions_are_compared_as_numbers() {
        for (version, supported) in
            [("26.3.1.1", true), ("26.12.5.12", true), ("27.1", true), ("26.2.9", false), ("9.9", false)]
        {
            assert_eq!(is_supported(version), supported, "{version}");
        }
    }

    #[test]
    fn inner_tables_are_called_after_their_view() {
        let owners = HashMap::from([("1-2".to_owned(), "a_view".to_owned())]);
        for (name, expected) in [
            (".inner_id.1-2", Some("a_view")),
            (".inner_id.tags.1-2", Some("a_view (tags)")),
            (".inner_id.9-9", Some("9-9")),
            (".inner.old.view", Some("old.view")),
            ("inner_id.1-2", None),
        ] {
            assert_eq!(inner_table_name(name, &owners).as_deref(), expected, "{name}");
        }
    }

    #[test]
    fn nothing_that_is_printed_or_stored_has_a_digest() {
        let object =
            fixtures::object(Key::new(Kind::NamedCollection, "nc"), "CREATE NAMED COLLECTION nc AS a = '[HIDDEN]'");
        let object = fixtures::digest(object, "5e884898");
        assert!(object.hides_secret);
        assert!(!format!("{object:?}").contains("5e884898"));
        let json = serde_json::to_string(&fixtures::node("a", vec![object])).unwrap();
        assert!(!json.contains("5e884898"));
        let back: Inventory = serde_json::from_str(&json).unwrap();
        assert_eq!(back.objects.len(), 2);
    }
}
