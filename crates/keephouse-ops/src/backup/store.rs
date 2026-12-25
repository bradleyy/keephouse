//! Reading and writing the bucket. The servers do it with the role of their machines, so nobody else
//! needs rights there, and no key is ever part of a statement.

use std::time::Duration;

use keephouse_core::plan::OpCx;
use keephouse_core::sql::{Query, Rows};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Role, Topology};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::catalogue::{Backup, Catalogue};
use super::place::{CATALOGUE, MANIFEST, OWN_OBJECTS, Place};

/// From 26.7 on a statement may use the role of the machine only with this. Before, the setting is not
/// known and not needed.
pub(super) const PERMISSION: &str = "s3_allow_server_credentials_in_user_queries";
pub(super) const NEEDS_PERMISSION: &str =
    "SELECT count() AS n FROM system.settings WHERE name = 's3_allow_server_credentials_in_user_queries'";

/// The channel to a node cuts an answer after 24,000 letters, so entries come in pages.
pub(super) const ENTRIES: &str = "SELECT name, entry FROM (
        SELECT substring(_path, {from:UInt64}) AS name, entry, row_number() OVER w AS nth,
            sum(length(entry)) OVER w AS so_far
        FROM s3({url:String}, 'RawBLOB', 'entry String') WHERE name > {after:String}
        WINDOW w AS (ORDER BY name ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    ) WHERE nth = 1 OR so_far < 12000 ORDER BY name";

pub(super) const WRITE: &str = "INSERT INTO FUNCTION s3({url:String}, 'RawBLOB', 'text String') SELECT {text:String}";

pub(super) const READ: &str = "SELECT text FROM s3({url:String}, 'RawBLOB', 'text String')";

pub(super) const ATTEMPTS: &str =
    "SELECT toUInt32OrZero(splitByChar('/', rest)[1]) AS number, toBool(max(rest = concat(toString(number), '/.backup'))) AS complete
    FROM (SELECT substring(_path, {from:UInt64}) AS rest FROM s3({url:String}, 'One'))
    WHERE number > 0 GROUP BY number ORDER BY number";

/// Compares ClickHouse's list of files with the objects that are there. A file has no object of its
/// own when it is empty, equal to another one, or in the base. Of a file that only grew, the object has
/// the new end.
///
/// The head of the list is read by itself. Next to the files, versions before 26.10 would copy the
/// whole list once for each of them, which takes 18 GB of memory for 10,000 files.
pub(super) const CHECK: &str = "WITH head AS (
        SELECT substring(raw, 1, position(raw, '<contents>')) AS text, extract(text, '<uuid>([^<]*)</uuid>') AS uuid,
            extract(text, '<base_backup_uuid>([^<]*)</base_backup_uuid>') AS base_uuid,
            decodeXMLComponent(extract(text, '<base_backup>([^<]*)</base_backup>')) AS base
        FROM s3({manifest:String}, 'RawBLOB', 'raw String')
    ),
    files AS (
        SELECT decodeXMLComponent(extract(file, '<name>([^<]*)</name>')) AS name,
            toUInt64(extract(file, '<size>([0-9]+)</size>')) AS size,
            extract(file, '<base_size>([0-9]+)</base_size>') AS base_size,
            multiIf(base_size != '', toUInt64(base_size), position(file, '<use_base>true') > 0, size, 0) AS in_base,
            decodeXMLComponent(extract(file, '<data_file>([^<]*)</data_file>')) AS equal_to
        FROM (
            SELECT arrayJoin(splitByString('</file>', raw)) AS file FROM s3({manifest:String}, 'RawBLOB', 'raw String')
        ) WHERE position(file, '<name>') > 0
    ),
    listed AS (
        SELECT if(equal_to = '', name, equal_to) AS object, max(size - in_base) AS bytes, count() AS files,
            sum(size) AS total
        FROM files GROUP BY object
    ),
    stored AS (
        SELECT substring(_path, {from:UInt64}) AS object, toUInt64(ifNull(_size, 0)) AS bytes, 1 AS here
        FROM s3({url:String}, 'One')
    )
    SELECT (SELECT any(uuid) FROM head) AS uuid, (SELECT any(base_uuid) FROM head) AS base_uuid,
        (SELECT any(base) FROM head) AS base, sum(l.files) AS files, sum(l.total) AS total_bytes,
        sum(l.bytes) AS stored_bytes, countIf(l.bytes > 0 AND s.here = 0) AS missing,
        countIf(l.bytes > 0 AND s.here = 1 AND s.bytes != l.bytes) AS wrong_size,
        groupArrayIf(3)(l.object, l.bytes > 0 AND s.here = 0) AS missing_examples,
        groupArrayIf(3)(l.object, l.bytes > 0 AND s.here = 1 AND s.bytes != l.bytes) AS wrong_examples
    FROM listed AS l LEFT JOIN stored AS s ON s.object = l.object";

/// What a backup of one shard has: tables, views, and tables of the database `system` for users,
/// rights and functions.
pub(super) const CONTENTS: &str = r"SELECT database, name, countIf(is_part) AS parts, toBool(max(is_data)) AS has_data FROM (
        SELECT splitByChar('/', file) AS p, decodeURLComponent(p[2]) AS database,
            decodeURLComponent(if(p[1] = 'metadata', replaceRegexpOne(p[3], '\\.sql$', ''), p[3])) AS name,
            p[1] = 'data' AS is_data, is_data AND length(p) = 5 AND p[5] = 'count.txt' AS is_part
        FROM (
            SELECT decodeXMLComponent(arrayJoin(extractAll(raw, '<name>([^<]*)</name>'))) AS file
            FROM s3({manifest:String}, 'RawBLOB', 'raw String')
        ) WHERE length(p) >= 3
    ) WHERE (database, name) > ({database:String}, {name:String})
    GROUP BY database, name ORDER BY database, name LIMIT 100";

pub(super) const FOLDERS: &str = "SELECT splitByChar('/', rest)[1] AS name, count() AS objects, sum(size) AS bytes,
        countIf(NOT own) AS strange, anyIf(rest, NOT own) AS example
    FROM (
        SELECT substring(_path, {from:UInt64}) AS rest, _size AS size, match(rest, {own:String}) AS own
        FROM s3({url:String}, 'One')
    ) WHERE name != {catalogue:String} AND name > {after:String} GROUP BY name ORDER BY name LIMIT 100";

/// Backups that somebody else put here, and what they are built on.
pub(super) const STRANGE_BASES: &str =
    "SELECT DISTINCT extract(raw, '<base_backup_uuid>([^<]*)</base_backup_uuid>') AS uuid
    FROM s3({url:String}, 'RawBLOB', 'raw String')
    WHERE NOT match(substring(_path, {from:UInt64}), {own:String}) AND uuid != ''";

/// A folder for one shard. `complete` when ClickHouse wrote its list of files, which it does last. A
/// lock that is left next to it means nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub(super) struct Attempt {
    pub number: u32,
    pub complete: bool,
}

/// What was known when an attempt began. It is written before, because `kh` may not live to see the end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Start {
    /// The server that makes the backup.
    pub server: String,
    /// What this attempt cannot have, one sentence each.
    pub notes: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Checked {
    pub uuid: String,
    pub base_uuid: String,
    /// Where ClickHouse found the base, as in `S3('address')`. In a copied bucket that is still the old
    /// place.
    pub base: String,
    pub files: u64,
    pub total_bytes: u64,
    pub stored_bytes: u64,
    missing: u64,
    wrong_size: u64,
    missing_examples: Vec<String>,
    wrong_examples: Vec<String>,
}

impl Checked {
    /// What is wrong with the objects, one sentence each.
    pub fn problems(&self) -> Vec<String> {
        let mut problems = Vec::new();
        if self.uuid.is_empty() || self.files == 0 {
            problems.push("the list of files is damaged".into());
        }
        for (count, what, examples) in [
            (self.missing, "are missing", &self.missing_examples),
            (self.wrong_size, "have the wrong size", &self.wrong_examples),
        ] {
            if count > 0 {
                problems.push(format!("{count} object(s) {what}, for example {}", examples.join(", ")));
            }
        }
        problems
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Item {
    pub database: String,
    pub name: String,
    pub parts: u64,
    pub has_data: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Folder {
    pub name: String,
    pub objects: u64,
    pub bytes: u64,
    /// Objects that keephouse and ClickHouse do not put there.
    pub strange: u64,
    pub example: String,
}

/// The place for backups as one server sees it.
pub(super) struct Store<'a> {
    pub cx: &'a OpCx,
    pub place: &'a Place,
    /// The server that is asked.
    pub via: Node,
    needs_permission: bool,
}

/// Servers whose machine runs, in the order of their names.
pub(super) fn running(topology: &Topology) -> Vec<&Node> {
    let mut servers: Vec<_> = topology.with_role(Role::Server).filter(|n| n.state == NodeState::Running).collect();
    servers.sort_by(|a, b| a.name.cmp(&b.name));
    servers
}

async fn needs_permission(cx: &OpCx, node: &Node) -> Result<bool> {
    #[derive(Deserialize)]
    struct Known {
        n: u64,
    }
    let rows = cx.sql.query(node, &Query::new(NEEDS_PERMISSION)).await?.decode::<Known>()?;
    Ok(rows.first().is_some_and(|known| known.n > 0))
}

/// A statement that may use the bucket, for this server.
pub(super) async fn with_role(cx: &OpCx, node: &Node, sql: impl Into<String>) -> Result<Query> {
    Ok(permitted(Query::new(sql), needs_permission(cx, node).await?))
}

fn permitted(query: Query, needs_permission: bool) -> Query {
    if needs_permission { query.setting(PERMISSION, 1) } else { query }
}

impl<'a> Store<'a> {
    /// Use the first server that answers.
    pub async fn open(cx: &'a OpCx, place: &'a Place) -> Result<Self> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let mut last = Error::NotFound(format!("a running server of cluster `{}`", cx.cluster));
        for node in running(&topology) {
            match needs_permission(cx, node).await {
                Ok(needs_permission) => return Ok(Self { cx, place, via: node.clone(), needs_permission }),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    fn query(sql: &str) -> Query {
        // With nulls in place of empty values, a missing object would not count as missing.
        Query::new(sql).setting("join_use_nulls", 0).with_timeout(Duration::from_secs(900))
    }

    /// Read from the bucket. When the server says nothing, the next one is asked: a backup runs for
    /// hours on other servers, and must not fail with this one.
    async fn ask<T: DeserializeOwned>(&self, query: Query) -> Result<Vec<T>> {
        let first: Result<Rows> = self.cx.sql.query(&self.via, &permitted(query.clone(), self.needs_permission)).await;
        let silent = match first {
            Ok(rows) => return rows.decode(),
            Err(error @ Error::Sql { code: Some(_), .. }) => return Err(explain(error)),
            Err(error) => error,
        };
        let topology = self.cx.cloud.topology(&self.cx.cluster).await?;
        for node in running(&topology).into_iter().filter(|node| node.id != self.via.id) {
            if let Ok(needs_permission) = needs_permission(self.cx, node).await {
                let query = permitted(query, needs_permission);
                return self.cx.sql.query(node, &query).await.map_err(explain)?.decode();
            }
        }
        Err(silent)
    }

    /// `query` over all objects in a folder.
    fn over(&self, sql: &str, folder: &str) -> Query {
        let all = if folder.is_empty() { "**".to_owned() } else { format!("{folder}/**") };
        Self::query(sql).param("url", self.place.url(&all)).param("from", self.place.after(folder))
    }

    pub async fn catalogue(&self) -> Result<Catalogue> {
        #[derive(Deserialize)]
        struct Entry {
            name: String,
            entry: String,
        }
        let mut catalogue = Catalogue::default();
        let mut after = String::new();
        loop {
            let query = Self::query(ENTRIES).param("url", self.place.url(&format!("{CATALOGUE}/*.json")));
            let query = query.param("from", self.place.after(CATALOGUE)).param("after", &after);
            let page = self.ask::<Entry>(query).await?;
            let Some(last) = page.last() else { return Ok(catalogue) };
            after.clone_from(&last.name);
            for Entry { name, entry } in page {
                let name = name.trim_end_matches(".json").to_owned();
                match Backup::parse(&name, &entry) {
                    Ok(backup) => catalogue.backups.push(backup),
                    Err(why) => catalogue.unreadable.push((name, why)),
                }
            }
        }
    }

    /// The backup of that name, or why there is none.
    pub async fn backup(&self, name: &str) -> Result<Backup> {
        let catalogue = self.catalogue().await?;
        if let Some(backup) = catalogue.get(name) {
            return Ok(backup.clone());
        }
        match catalogue.unreadable.iter().find(|(unreadable, _)| unreadable == name) {
            Some((_, why)) => Err(Refusal::new("unreadable-entry", format!("{name} cannot be read: {why}")).into()),
            None => Err(Error::NotFound(format!("backup `{name}` in {}", self.place))),
        }
    }

    /// Say that a backup is complete.
    pub async fn add(&self, backup: &Backup) -> Result<()> {
        self.write(&format!("{CATALOGUE}/{}.json", backup.name), backup).await
    }

    /// Put an object there, or another one in its place. Once more when nobody says whether it worked.
    async fn write(&self, key: &str, what: &impl Serialize) -> Result<()> {
        let text = serde_json::to_string(what).map_err(|error| Error::Other(Box::new(error)))?;
        let query = Self::query(WRITE).param("url", self.place.url(key)).param("text", text);
        let query = permitted(query.setting("s3_truncate_on_insert", 1), self.needs_permission);
        match self.cx.sql.execute(&self.via, &query).await {
            Err(Error::Sql { code: None, .. }) => self.cx.sql.execute(&self.via, &query).await,
            answer => answer,
        }
        .map_err(explain)
    }

    /// Say how the attempt in this folder begins.
    pub async fn add_start(&self, folder: &str, start: &Start) -> Result<()> {
        self.write(&format!("{folder}.json"), start).await
    }

    /// How it began, or `None` when nothing there says so.
    pub async fn start(&self, folder: &str) -> Result<Option<Start>> {
        #[derive(Deserialize)]
        struct Object {
            text: String,
        }
        let query = Self::query(READ).param("url", self.place.url(&format!("{folder}.json")));
        let found = self.ask::<Object>(query.setting("s3_ignore_file_doesnt_exist", 1)).await?;
        Ok(found.first().and_then(|object| serde_json::from_str(&object.text).ok()))
    }

    /// The folders of one shard in a backup.
    pub async fn attempts(&self, name: &str, shard: &str) -> Result<Vec<Attempt>> {
        self.ask(self.over(ATTEMPTS, &format!("{name}/{shard}"))).await
    }

    /// Whether every object of a folder is there. An error when its list of files is not.
    pub async fn check(&self, folder: &str) -> Result<Checked> {
        let manifest = self.place.url(&format!("{folder}/{MANIFEST}"));
        let rows = self.ask::<Checked>(self.over(CHECK, folder).param("manifest", manifest)).await?;
        rows.into_iter().next().ok_or_else(|| Error::NotFound(format!("the list of files of {folder}")))
    }

    pub async fn contents(&self, folder: &str) -> Result<Vec<Item>> {
        let manifest = self.place.url(&format!("{folder}/{MANIFEST}"));
        let mut items: Vec<Item> = Vec::new();
        loop {
            let (database, name) = items.last().map_or(("", ""), |item| (&item.database, &item.name));
            let query = Self::query(CONTENTS).param("manifest", &manifest);
            let page = self.ask::<Item>(query.param("database", database).param("name", name)).await?;
            if page.is_empty() {
                return Ok(items);
            }
            items.extend(page);
        }
    }

    /// Everything that lies in the place for backups, but for the catalogue.
    pub async fn folders(&self) -> Result<Vec<Folder>> {
        let mut folders: Vec<Folder> = Vec::new();
        loop {
            let after = folders.last().map_or("", |folder| &folder.name);
            let query = self.over(FOLDERS, "").param("own", OWN_OBJECTS).param("catalogue", CATALOGUE);
            let page = self.ask::<Folder>(query.param("after", after)).await?;
            if page.is_empty() {
                return Ok(folders);
            }
            folders.extend(page);
        }
    }

    /// Ids of the backups that others in this place are built on.
    pub async fn strange_bases(&self) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Base {
            uuid: String,
        }
        let query = Self::query(STRANGE_BASES).param("url", self.place.url(&format!("**/{MANIFEST}")));
        let rows = self.ask::<Base>(query.param("from", self.place.after("")).param("own", OWN_OBJECTS)).await?;
        Ok(rows.into_iter().map(|base| base.uuid).collect())
    }
}

/// Something that a server did for a backup, and the reason that it gives for the failure.
pub(super) fn failed(node: &Node, what: &str, why: &str) -> Error {
    match explain(Error::Sql { node: node.name.clone(), code: None, message: why.to_owned() }) {
        Error::Sql { node, code, .. } => Error::Sql { node, code, message: format!("{what}: {}", brief(why)) },
        error => error,
    }
}

/// ClickHouse passes on what S3 says, which does not tell which right is missing.
pub(super) fn explain(error: Error) -> Error {
    let Error::Sql { node, message, .. } = &error else { return error };
    let denied =
        ["ACCESS_DENIED", "AccessDenied", "Access Denied", "code: 403"].iter().any(|sign| message.contains(sign));
    if !denied || !message.contains("S3") {
        return error;
    }
    Refusal::new("bucket-access", format!("{node} may not use the place for backups: {}", brief(message)))
        .with_fix(
            "Give the role of the machines s3:ListBucket on the bucket, and s3:GetObject, s3:PutObject, s3:DeleteObject and \
             s3:AbortMultipartUpload on its objects. ClickHouse remembers for 5 minutes that it found no role",
        )
        .into()
}
