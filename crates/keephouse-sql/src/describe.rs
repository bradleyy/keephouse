//! Says what a statement does, and finds where its `ON CLUSTER` clause is or would go.

use std::ops::Range;

use crate::alter::{self, AlterCommand, AlterKind};
use crate::column::{self, Column, TtlRule};
use crate::cursor::Cursor;
use crate::insert;
use crate::lexer::{Token, TokenKind};
use crate::name::{Name, ObjectName};
use crate::reads::{Reads, Scope, Until, Walker, is_query};
use crate::system::{self, Place, Target};

/// What a statement does. Only the parts that are set apply to the statement at hand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Description {
    pub kind: Kind,
    /// The objects the statement names. Empty for BACKUP, RESTORE, GRANT and REVOKE, for table
    /// functions, and for SYSTEM commands that act on no table, dictionary or function. A database
    /// is a name without a `database`. A row or masking policy is given without its table.
    pub targets: Vec<ObjectName>,
    /// RENAME and EXCHANGE: the other name, one for each target.
    pub new_names: Vec<ObjectName>,
    /// The commands of an ALTER of a table or database.
    pub commands: Vec<AlterCommand>,
    pub if_exists: bool,
    pub if_not_exists: bool,
    /// Also set for `REPLACE TABLE` and `REPLACE DICTIONARY`.
    pub or_replace: bool,
    pub temporary: bool,
    /// The cluster as the server sees it, macros such as `{cluster}` included.
    pub on_cluster: Option<String>,
    /// The engine a CREATE states. `None` leaves the choice to the server.
    pub engine: Option<String>,
    /// What follows the `AS` of a CREATE.
    pub create_as: Option<CreateAs>,
    /// CREATE MATERIALIZED VIEW: `POPULATE`, which also fills it with the rows that are there.
    pub populate: bool,
    /// CREATE MATERIALIZED VIEW: it has a `REFRESH` and so runs its query on a schedule.
    pub refresh: bool,
    /// CREATE MATERIALIZED VIEW: the table after `TO`.
    pub to: Option<ObjectName>,
    /// The columns that the CREATE of a table or view lists. `None` if keephouse cannot make one of
    /// them out, and for a dictionary.
    pub columns: Option<Vec<Column>>,
    /// The TTL rules of the rows in a CREATE TABLE or CREATE MATERIALIZED VIEW. `None` if keephouse
    /// cannot make one of them out.
    pub ttl: Option<Vec<TtlRule>>,
    /// `OPTIMIZE … DEDUPLICATE`, which deletes rows.
    pub deduplicate: bool,
    /// The tables and dictionaries it reads.
    pub reads: Reads,
}

/// Where the columns or rows of a new object come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateAs {
    /// `AS SELECT …`. A new table gets the rows too.
    Query,
    /// `EMPTY AS SELECT …`: the columns only.
    EmptyQuery,
    /// `AS t`: the columns only.
    Table(ObjectName),
    /// `CLONE AS t`: the columns and the rows.
    Clone(ObjectName),
    /// `AS numbers(10)`: the table stands for the function.
    Function,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Object {
    Table,
    View,
    MaterializedView,
    Dictionary,
    Database,
    Function,
    NamedCollection,
    User,
    Role,
    RowPolicy,
    MaskingPolicy,
    Quota,
    SettingsProfile,
    Workload,
    Resource,
    Handler,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Create(Object),
    Attach(Object),
    /// `CREATE INDEX` and `DROP INDEX` are here too: the server turns them into an ALTER TABLE.
    Alter(Object),
    /// `DROP TABLE` also drops views and dictionaries.
    Drop(Object),
    Detach(Object),
    /// `Truncate(Database)` empties all tables of a database, or those a LIKE pattern picks.
    Truncate(Object),
    Undrop,
    Rename(Object),
    Exchange(Object),
    /// Moves users, roles and the like to another access storage.
    Move(Object),
    Insert,
    /// `DELETE FROM`. An `ALTER TABLE … DELETE` is an [`Kind::Alter`].
    Delete,
    /// `UPDATE … SET`. An `ALTER TABLE … UPDATE` is an [`Kind::Alter`].
    Update,
    Optimize,
    System,
    Kill,
    Grant,
    Revoke,
    Backup,
    Restore,
    Select,
    /// Changes the session only: settings, time zone or current role.
    Set,
    /// `SET DEFAULT ROLE`, which changes users.
    SetDefaultRole,
    Use,
    /// Anything else, such as SHOW, EXPLAIN or syntax this crate does not know.
    Other,
}

impl Description {
    fn new() -> Self {
        Self {
            kind: Kind::Other,
            targets: Vec::new(),
            new_names: Vec::new(),
            commands: Vec::new(),
            if_exists: false,
            if_not_exists: false,
            or_replace: false,
            temporary: false,
            on_cluster: None,
            engine: None,
            create_as: None,
            populate: false,
            refresh: false,
            to: None,
            columns: Some(Vec::new()),
            ttl: Some(Vec::new()),
            deduplicate: false,
            reads: Reads::default(),
        }
    }

    /// Of a statement that is not understood.
    fn unknown(whole: Range<usize>) -> Self {
        let reads = Reads { sources: Vec::new(), unclear: vec![whole] };
        Self { columns: None, ttl: None, reads, ..Self::new() }
    }
}

/// Where the cluster is, or would go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cluster {
    /// The token that names it.
    Named(Token),
    /// The clause would start at this byte.
    Missing(usize),
    /// ClickHouse refuses the clause here, for this reason.
    Refused(&'static str),
}

pub(crate) fn describe(text: &str, tokens: &[Token]) -> (Description, Option<Cluster>) {
    let start = Cursor::new(text, tokens);
    let mut reader = Reader { cursor: start, found: Description::new(), cluster: None, reads: Walker::new(start) };
    match reader.statement() {
        Some(kind) if !runs_in_parallel(start) => {
            let cluster = if reader.found.temporary {
                Some(Cluster::Refused("temporary tables and views exist in one session only"))
            } else {
                reader.cluster
            };
            (Description { kind, reads: reader.reads.finish(), ..reader.found }, cluster)
        }
        _ => (Description::unknown(start.rest()), None),
    }
}

/// `CREATE … PARALLEL WITH CREATE …` is several statements in one.
fn runs_in_parallel(mut cursor: Cursor<'_>) -> bool {
    while cursor.peek().is_some() {
        if cursor.keywords("PARALLEL WITH") {
            // `GROUP BY parallel WITH TOTALS`
            return !["TOTALS", "ROLLUP", "CUBE"].iter().any(|word| cursor.at_keywords(word));
        }
        cursor.skip();
    }
    false
}

fn is_word(text: &str, words: &[&str]) -> bool {
    words.iter().any(|word| text.eq_ignore_ascii_case(word))
}

/// `word` starts a clause here. In `ORDER BY ttl` and `(a, ttl)` it is a column.
fn at_clause(c: &Cursor<'_>, word: &str) -> bool {
    c.at_keywords(word)
        && !c.previous().is_some_and(|t| {
            matches!(t.kind, TokenKind::Operator | TokenKind::Comma | TokenKind::Dot)
                || is_word(c.text(t), &["BY", "KEY"])
        })
}

/// Reads one statement. In every method `None` means that the statement is not understood.
struct Reader<'a> {
    cursor: Cursor<'a>,
    found: Description,
    cluster: Option<Cluster>,
    reads: Walker,
}

impl Reader<'_> {
    fn statement(&mut self) -> Option<Kind> {
        if self.cursor.at_query() {
            let start = self.cursor;
            if let Some(target) = insert::head(&mut self.cursor) {
                self.found.targets.extend(target);
                let mut scope = Scope::default();
                let mut with = start;
                if with.keywords("WITH") {
                    self.reads.with(&mut with, &mut scope);
                }
                self.inserted(&scope);
                return Some(Kind::Insert);
            }
            self.reads.query(start, &Scope::default());
            return Some(Kind::Select);
        }
        let first = self.cursor.peek()?;
        let verb = self.cursor.text(first).to_ascii_uppercase();
        if verb == "INSERT" {
            self.found.targets.extend(insert::head(&mut self.cursor)?);
            self.inserted(&Scope::default());
            return Some(Kind::Insert);
        }
        self.cursor.bump();
        match verb.as_str() {
            "CREATE" => self.create(Kind::Create),
            "ATTACH" => self.create(Kind::Attach),
            "REPLACE" => {
                self.found.or_replace = true;
                self.create(Kind::Create)
                    .filter(|kind| matches!(kind, Kind::Create(Object::Table | Object::Dictionary)))
            }
            "ALTER" => self.alter(),
            "DROP" => self.drop(),
            "DETACH" => {
                let object = self.tabular()?;
                self.drop_tables(object)?;
                (self.found.targets.len() == 1).then_some(Kind::Detach(object))
            }
            "TRUNCATE" => self.truncate(),
            "UNDROP" => {
                self.expect("TABLE")?;
                self.target()?;
                self.uuid()?;
                self.cluster_here()?;
                self.end(Kind::Undrop)
            }
            "RENAME" => self.rename(),
            "EXCHANGE" => self.exchange(),
            "MOVE" => {
                let object = self.object().filter(|o| o.is_access())?;
                self.access_names(object)?;
                self.expect("TO")?;
                self.cursor.identifier_or_string()?;
                self.cluster_here()?;
                self.end(Kind::Move(object))
            }
            "DELETE" => {
                self.expect("FROM")?;
                self.target()?;
                self.cluster_here()?;
                (self.cursor.at_keywords("WHERE") || self.cursor.at_keywords("IN PARTITION")).then_some(())?;
                self.expressions();
                Some(Kind::Delete)
            }
            "UPDATE" => {
                self.target()?;
                self.cluster_here()?;
                self.expect("SET")?;
                self.expressions();
                Some(Kind::Update)
            }
            "OPTIMIZE" => {
                self.expect("TABLE")?;
                self.target()?;
                self.cluster_here()?;
                self.found.deduplicate = self.find(|c| at_clause(c, "DEDUPLICATE"));
                Some(Kind::Optimize)
            }
            "SYSTEM" => self.system(),
            "KILL" => {
                self.any(&["QUERY", "MUTATION", "TRANSACTION", "PART_MOVE_TO_SHARD"])?;
                self.cluster_here()?;
                self.expect("WHERE")?;
                self.expressions();
                Some(Kind::Kill)
            }
            "GRANT" => self.grant(Kind::Grant),
            "REVOKE" => self.grant(Kind::Revoke),
            "BACKUP" => self.backup(Kind::Backup, "TO"),
            "RESTORE" => self.backup(Kind::Restore, "FROM"),
            "SET" => self.set(),
            "USE" => {
                let mut ahead = self.cursor;
                if ahead.keywords("DATABASE") && ahead.name().is_some() {
                    self.cursor.bump();
                }
                self.plain_target()?;
                self.end(Kind::Use)
            }
            _ => None,
        }
    }

    fn expect(&mut self, phrase: &str) -> Option<()> {
        self.cursor.keywords(phrase).then_some(())
    }

    fn any(&mut self, phrases: &[&str]) -> Option<()> {
        phrases.iter().any(|phrase| self.cursor.keywords(phrase)).then_some(())
    }

    /// The tables in the expressions that are left.
    fn expressions(&mut self) {
        self.reads.expressions(&mut { self.cursor }, &Scope::default(), Until::End);
    }

    /// Moves to the first place outside brackets that fits. False if there is none.
    fn find(&mut self, fits: impl Fn(&Cursor<'_>) -> bool) -> bool {
        let mut ahead = self.cursor;
        while ahead.peek().is_some() {
            if fits(&ahead) {
                self.cursor = ahead;
                return true;
            }
            ahead.skip();
        }
        false
    }

    /// What an INSERT reads, from the end of the target on.
    fn inserted(&mut self, scope: &Scope) {
        let start = self.cursor;
        if self.cursor.at_sign("(") && !is_query(&self.cursor.group()) {
            self.cursor.skip();
        }
        let is_rows = |c: &Cursor<'_>| {
            let is_group = c.at_sign("(") && is_query(&c.group());
            // In `RETURNING (SELECT 1)` the query reads what was stored.
            !c.previous().is_some_and(|t| is_word(c.text(t), &["RETURNING", "BY"]))
                && (is_group || c.at_keywords("VALUES") || !c.at_sign("(") && c.at_query())
                && !c.at_keywords("FROM INFILE")
        };
        if self.find(is_rows) && !self.cursor.at_keywords("VALUES") {
            self.reads.expressions(&mut start.up_to(&self.cursor), scope, Until::End);
            self.reads.query(self.cursor, scope);
        } else {
            self.reads.expressions(&mut { start }, scope, Until::End);
        }
    }

    /// `kind`, if nothing but the clauses that may end any statement is left.
    fn end(&self, kind: Kind) -> Option<Kind> {
        self.cursor.at_end_clauses().then_some(kind)
    }

    fn object(&mut self) -> Option<Object> {
        const WORDS: [(&str, Object); 18] = [
            ("TABLE", Object::Table),
            ("VIEW", Object::View),
            ("MATERIALIZED VIEW", Object::MaterializedView),
            ("DICTIONARY", Object::Dictionary),
            ("DATABASE", Object::Database),
            ("FUNCTION", Object::Function),
            ("NAMED COLLECTION", Object::NamedCollection),
            ("USER", Object::User),
            ("ROLE", Object::Role),
            ("ROW POLICY", Object::RowPolicy),
            ("POLICY", Object::RowPolicy),
            ("MASKING POLICY", Object::MaskingPolicy),
            ("QUOTA", Object::Quota),
            ("SETTINGS PROFILE", Object::SettingsProfile),
            ("PROFILE", Object::SettingsProfile),
            ("WORKLOAD", Object::Workload),
            ("RESOURCE", Object::Resource),
            ("HANDLER", Object::Handler),
        ];
        WORDS.iter().find(|(words, _)| self.cursor.keywords(words)).map(|(_, object)| *object)
    }

    /// `[TEMPORARY] TABLE`, `VIEW`, `DICTIONARY` or `DATABASE`.
    fn tabular(&mut self) -> Option<Object> {
        self.found.temporary = self.cursor.keywords("TEMPORARY");
        self.object().filter(|object| match object {
            Object::Table | Object::View | Object::Dictionary => true,
            Object::Database => !self.found.temporary,
            _ => false,
        })
    }

    fn target(&mut self) -> Option<()> {
        let name = self.cursor.object_name()?;
        self.found.targets.push(name);
        Some(())
    }

    /// The name of something that does not live in a database.
    fn plain_target(&mut self) -> Option<()> {
        let name = self.cursor.name()?;
        self.found.targets.push(ObjectName { database: None, name });
        Some(())
    }

    fn uuid(&mut self) -> Option<()> {
        if self.cursor.keywords("UUID") {
            self.cursor.string()?;
        }
        Some(())
    }

    /// The clause is here, or would go here if it is missing.
    fn cluster_here(&mut self) -> Option<()> {
        if self.cursor.keywords("ON CLUSTER") {
            let token = self.cursor.peek()?;
            let name = self.cursor.identifier_or_string()?;
            if self.found.on_cluster.replace(name).is_some() {
                return None;
            }
            self.cluster = Some(Cluster::Named(token));
        } else if self.cluster.is_none() {
            self.cluster = Some(Cluster::Missing(self.cursor.previous()?.end));
        }
        Some(())
    }

    /// The clause would go here, but ClickHouse also takes it further on.
    fn cluster_here_or_later(&mut self) -> Option<()> {
        self.expressions();
        self.cluster_here()?;
        while self.cursor.peek().is_some() {
            if self.cursor.at_keywords("ON CLUSTER") {
                self.cluster_here()?;
            } else {
                self.cursor.skip();
            }
        }
        Some(())
    }

    fn create(&mut self, kind: fn(Object) -> Kind) -> Option<Kind> {
        self.found.or_replace |= self.cursor.keywords("OR REPLACE");
        if kind(Object::Table) == Kind::Create(Object::Table) && self.any(&["INDEX", "UNIQUE INDEX"]).is_some() {
            self.found.if_not_exists = self.cursor.keywords("IF NOT EXISTS");
            return self.index(AlterKind::AddIndex);
        }
        let has_security = self.security()?;
        self.found.temporary = self.cursor.keywords("TEMPORARY");
        let object = self.object()?;
        let is_view = matches!(object, Object::View | Object::MaterializedView);
        if (has_security && !is_view) || (self.found.temporary && !matches!(object, Object::Table | Object::View)) {
            return None;
        }
        self.found.if_not_exists = self.cursor.keywords("IF NOT EXISTS");
        match object {
            Object::Table | Object::View | Object::MaterializedView | Object::Dictionary => {
                self.target()?;
                self.uuid()?;
                // A materialized view has this clause after ON CLUSTER.
                if object == Object::Table && self.cursor.keywords("TO INNER UUID") {
                    self.cursor.string()?;
                }
                if kind(object) == Kind::Attach(object) {
                    if self.cursor.keywords("FROM") {
                        self.cursor.string()?;
                    } else {
                        self.any(&["AS REPLICATED", "AS NOT REPLICATED"]);
                    }
                }
                self.cluster_here()?;
                // `AS SELECT 1 COMMENT 'x'` has no alias.
                self.cursor = self.cursor.without_comment();
                match object {
                    Object::Table => self.table()?,
                    Object::Dictionary => self.dictionary(),
                    _ => self.view()?,
                }
            }
            Object::Database => {
                self.plain_target()?;
                self.uuid()?;
                self.cluster_here()?;
                self.engine(Object::Database)?;
            }
            _ if object.is_access() => {
                self.found.or_replace |= self.cursor.keywords("OR REPLACE");
                self.access_names(object)?;
                self.cluster_here_or_later()?;
            }
            _ => {
                self.plain_target()?;
                self.cluster_here()?;
                self.expressions();
            }
        }
        Some(kind(object))
    }

    /// `DEFINER = user SQL SECURITY DEFINER`, in any order.
    fn security(&mut self) -> Option<bool> {
        let mut found = false;
        loop {
            if self.cursor.keywords("DEFINER") {
                self.cursor.sign("=");
                self.access_name()?;
            } else if self.cursor.keywords("SQL SECURITY") {
                self.cursor.identifier()?;
            } else {
                return Some(found);
            }
            found = true;
        }
    }

    fn engine(&mut self, of: Object) -> Option<()> {
        let start = self.cursor;
        if self.cursor.keywords("ENGINE") {
            self.cursor.sign("=");
            let name = self.cursor.identifier()?;
            let mut end = self.cursor;
            if end.at_sign("(") {
                end.skip();
            }
            let place = end.since(&start);
            if of == Object::Database {
                self.reads.database_engine(&name, place);
            } else {
                self.reads.engine(&name, &self.cursor, place);
            }
            self.found.engine = Some(name);
        }
        Some(())
    }

    /// The rest of CREATE TABLE, from the columns on.
    fn table(&mut self) -> Option<()> {
        self.columns();
        self.storage()?;
        let (is_clone, is_empty) = (self.follows("CLONE"), self.follows("EMPTY"));
        if !self.cursor.keywords("AS") {
            return Some(());
        }
        if is_query(&self.cursor) {
            self.found.create_as = Some(if is_empty { CreateAs::EmptyQuery } else { CreateAs::Query });
            self.reads.query(self.cursor, &Scope::default());
            return Some(());
        }
        let start = self.cursor;
        let name = self.cursor.object_name()?;
        if self.cursor.at_sign("(") {
            self.found.create_as = Some(CreateAs::Function);
            self.cursor = start;
            return self.reads.element(&mut self.cursor, &Scope::default());
        }
        if is_clone {
            self.cluster = Some(Cluster::Refused(
                "ClickHouse does not take it with CLONE AS, which could duplicate rows; create an empty table ON CLUSTER, then copy the rows on one replica of each shard",
            ));
            self.reads.table(name.clone(), self.cursor.since(&start), &Scope::default(), true);
            self.found.create_as = Some(CreateAs::Clone(name));
        } else {
            self.found.create_as = Some(CreateAs::Table(name));
        }
        self.storage()
    }

    /// The list of columns, if there is one here.
    fn columns(&mut self) -> bool {
        let has_list = self.cursor.at_sign("(");
        if has_list {
            let mut group = self.cursor.group();
            self.found.columns = column::columns(&group);
            self.reads.expressions(&mut group, &Scope::default(), Until::End);
            self.cursor.skip();
        }
        has_list
    }

    /// The engine and all clauses after it, up to an `AS`.
    fn storage(&mut self) -> Option<()> {
        self.engine(Object::Table)?;
        let start = self.cursor;
        while self.cursor.peek().is_some() && !self.cursor.at_keywords("AS") {
            if at_clause(&self.cursor, "TTL") {
                self.cursor.bump();
                self.found.ttl = column::ttl(&mut self.cursor).filter(|_| {
                    self.cursor.peek().is_none()
                        || self.cursor.at_any(&["AS", "CLONE AS", "EMPTY AS", "POPULATE", "SETTINGS", "COMMENT"])
                        || self.cursor.at_any(&["ORDER BY", "PARTITION BY", "PRIMARY KEY", "SAMPLE BY"])
                        || self.cursor.at_any(&["DEFINER", "SQL SECURITY"])
                });
            } else {
                self.found.populate |= at_clause(&self.cursor, "POPULATE");
                self.cursor.skip();
            }
        }
        self.reads.expressions(&mut start.up_to(&self.cursor), &Scope::default(), Until::End);
        Some(())
    }

    /// The rest of CREATE VIEW and CREATE MATERIALIZED VIEW.
    fn view(&mut self) -> Option<()> {
        while self.cursor.peek().is_some() && !self.cursor.at_keywords("AS") {
            // Skip names, which may well be `engine`.
            if self.cursor.at_keywords("ENGINE") {
                self.storage()?;
                break;
            }
            if self.cursor.keywords("TO INNER UUID") {
                self.cursor.string()?;
            } else if self.cursor.keywords("TO") {
                self.found.to = Some(self.cursor.object_name()?);
            } else if self.cursor.keywords("DEPENDS ON") {
                self.cursor.object_name()?;
                while self.cursor.sign(",") {
                    self.cursor.object_name()?;
                }
            } else if !self.columns() && !self.security()? {
                self.found.refresh |= self.cursor.at_any(&["REFRESH EVERY", "REFRESH AFTER"]);
                self.found.populate |= at_clause(&self.cursor, "POPULATE");
                self.cursor.skip();
            }
        }
        let is_empty = self.follows("EMPTY");
        if self.cursor.keywords("AS") {
            self.found.create_as = Some(if is_empty { CreateAs::EmptyQuery } else { CreateAs::Query });
            self.reads.query(self.cursor, &Scope::default());
        }
        Some(())
    }

    /// The last token was this word, and not a column of that name.
    fn follows(&self, word: &str) -> bool {
        let mut last = self.cursor;
        last.back();
        at_clause(&last, word)
    }

    /// The rest of CREATE DICTIONARY.
    fn dictionary(&mut self) {
        self.found.columns = None;
        // The address may well be that of this server.
        let is_clickhouse = |c: &Cursor<'_>| {
            let mut source = *c;
            source.keywords("SOURCE") && source.at_sign("(") && source.group().at_keywords("CLICKHOUSE")
        };
        if self.find(is_clickhouse) {
            let start = self.cursor;
            self.cursor.bump();
            self.cursor.skip();
            self.reads.unclear(self.cursor.since(&start));
        }
    }

    /// `CREATE INDEX name ON table` and `DROP INDEX name ON table`.
    fn index(&mut self, kind: AlterKind) -> Option<Kind> {
        let name = Some(self.cursor.name()?);
        self.expect("ON")?;
        self.target()?;
        self.cluster_here()?;
        let if_exists = std::mem::take(&mut self.found.if_exists);
        let if_not_exists = std::mem::take(&mut self.found.if_not_exists);
        self.found.commands.push(AlterCommand { name, if_exists, if_not_exists, ..AlterCommand::new(kind) });
        self.expressions();
        Some(Kind::Alter(Object::Table))
    }

    fn alter(&mut self) -> Option<Kind> {
        self.found.temporary = self.cursor.keywords("TEMPORARY");
        let object = self.object().filter(|o| *o == Object::Table || !self.found.temporary)?;
        match object {
            Object::Table | Object::Database => {
                if object == Object::Table {
                    self.target()?
                } else {
                    self.plain_target()?
                };
                self.cluster_here()?;
                self.found.commands = alter::commands(&mut self.cursor, &mut self.reads)?;
                let has = |kind| self.found.commands.iter().any(|c| c.kind == kind);
                let fits_all = |c: &AlterCommand| matches!(c.kind, AlterKind::ModifySetting | AlterKind::ModifyComment);
                if object == Object::Database && !self.found.commands.iter().all(fits_all) {
                    return None;
                }
                if has(AlterKind::AttachPartition) {
                    self.cluster = Some(Cluster::Refused(
                        "attaching on more than one replica can duplicate rows; run it on one replica of each shard",
                    ));
                } else if has(AlterKind::FetchPartition) {
                    self.cluster = Some(Cluster::Refused(
                        "FETCH only downloads the parts to the node it runs on; run it on the one replica that will attach them",
                    ));
                }
            }
            _ if object.is_access() => {
                self.found.if_exists = self.cursor.keywords("IF EXISTS");
                self.access_names(object)?;
                self.cluster_here_or_later()?;
            }
            Object::NamedCollection | Object::Handler => {
                self.found.if_exists = self.cursor.keywords("IF EXISTS");
                self.plain_target()?;
                self.cluster_here()?;
            }
            _ => return None,
        }
        Some(Kind::Alter(object))
    }

    fn drop(&mut self) -> Option<Kind> {
        if self.cursor.keywords("INDEX") {
            self.found.if_exists = self.cursor.keywords("IF EXISTS");
            let kind = self.index(AlterKind::DropIndex)?;
            return self.end(kind);
        }
        let start = self.cursor;
        if let Some(object) = self.tabular() {
            self.drop_tables(object)?;
            return Some(Kind::Drop(object));
        }
        self.cursor = start;
        self.found.temporary = false;
        let object = self.object().filter(|o| *o != Object::MaterializedView)?;
        self.found.if_exists = self.cursor.keywords("IF EXISTS");
        if object.is_access() {
            self.access_names(object)?;
            if self.cursor.keywords("FROM") {
                self.cursor.identifier_or_string()?;
            }
        } else {
            self.plain_target()?;
        }
        self.cluster_here()?;
        self.end(Kind::Drop(object))
    }

    /// The rest of DROP, DETACH and TRUNCATE, from the conditions on.
    fn drop_tables(&mut self, object: Object) -> Option<()> {
        self.found.if_exists = self.cursor.keywords("IF EXISTS");
        self.cursor.keywords("IF EMPTY");
        if object == Object::Database {
            self.plain_target()?;
        } else {
            self.target()?;
            while self.cursor.sign(",") {
                self.target()?;
            }
        }
        self.cluster_here()?;
        self.cursor.keywords("PERMANENTLY");
        self.any(&["SYNC", "NO DELAY"]);
        self.cursor.at_end_clauses().then_some(())
    }

    fn truncate(&mut self) -> Option<Kind> {
        if self.any(&["ALL TABLES FROM", "TABLES FROM"]).is_some() {
            self.found.if_exists = self.cursor.keywords("IF EXISTS");
            self.plain_target()?;
            if self.any(&["LIKE", "ILIKE", "NOT LIKE", "NOT ILIKE"]).is_some() {
                self.cursor.string()?;
            }
            self.cluster_here()?;
            self.any(&["SYNC", "NO DELAY"]);
            return self.end(Kind::Truncate(Object::Database));
        }
        // The word TABLE is optional.
        let start = self.cursor;
        let object = self.tabular().unwrap_or_else(|| {
            self.cursor = start;
            self.found.temporary = self.cursor.keywords("TEMPORARY");
            Object::Table
        });
        self.drop_tables(object)?;
        (self.found.targets.len() == 1).then_some(Kind::Truncate(object))
    }

    fn rename(&mut self) -> Option<Kind> {
        let object = self.object().unwrap_or(Object::Table);
        if !matches!(object, Object::Table | Object::Dictionary | Object::Database) {
            return None;
        }
        self.found.if_exists = true;
        loop {
            self.found.if_exists &= self.cursor.keywords("IF EXISTS");
            self.pair("TO")?;
            if !self.cursor.sign(",") {
                break;
            }
        }
        self.cluster_here()?;
        self.end(Kind::Rename(object))
    }

    fn exchange(&mut self) -> Option<Kind> {
        let object = if self.cursor.keywords("TABLES") {
            Object::Table
        } else {
            self.expect("DICTIONARIES")?;
            Object::Dictionary
        };
        self.pair("AND")?;
        while self.cursor.sign(",") {
            self.pair("AND")?;
        }
        self.cluster_here()?;
        self.end(Kind::Exchange(object))
    }

    fn pair(&mut self, between: &str) -> Option<()> {
        self.target()?;
        self.expect(between)?;
        let name = self.cursor.object_name()?;
        self.found.new_names.push(name);
        Some(())
    }

    /// `name` or `name@host`. A host of `%` means any host and is not part of the name.
    fn access_name(&mut self) -> Option<Name> {
        let name = self.cursor.name().or_else(|| self.cursor.string().map(Name::Plain))?;
        if !self.cursor.sign("@") {
            return Some(name);
        }
        let host = self.cursor.identifier_or_string()?;
        Some(match (name, host.trim()) {
            (Name::Plain(name), host) if host != "%" => Name::Plain(format!("{name}@{host}")),
            (name, _) => name,
        })
    }

    fn access_names(&mut self, object: Object) -> Option<()> {
        loop {
            let name = self.access_name()?;
            self.found.targets.push(ObjectName { database: None, name });
            if self.cursor.sign(",") {
                continue;
            }
            if !matches!(object, Object::RowPolicy | Object::MaskingPolicy) {
                return Some(());
            }
            if self.cursor.at_keywords("ON CLUSTER") {
                self.cluster_here()?;
            }
            self.expect("ON")?;
            if !self.policy_tables()? {
                return Some(());
            }
        }
    }

    /// The tables of a policy: `db.t, *, db.*`. True if another policy follows the last comma, as in
    /// `p ON t, q ON u`.
    fn policy_tables(&mut self) -> Option<bool> {
        loop {
            loop {
                if !self.cursor.sign("*") {
                    self.cursor.identifier()?;
                }
                if !self.cursor.sign(".") {
                    break;
                }
            }
            if !self.cursor.sign(",") {
                return Some(false);
            }
            let mut ahead = self.cursor;
            if ahead.identifier_or_string().is_some() && ahead.at_keywords("ON") && !ahead.at_keywords("ON CLUSTER") {
                return Some(true);
            }
        }
    }

    fn grant(&mut self, kind: Kind) -> Option<Kind> {
        self.cluster_here()?;
        while self.cursor.peek().is_some() {
            let mut ahead = self.cursor;
            if !ahead.keywords("ON CLUSTER") {
                self.cursor.skip();
                continue;
            }
            // In `GRANT SELECT ON cluster TO u` the table is called `cluster`.
            let is_table = ahead.at_keywords("ON CLUSTER")
                || ["TO", "FROM"].iter().any(|word| {
                    let mut name = ahead;
                    name.keywords(word) && !name.at_keywords(word)
                });
            if is_table || ahead.identifier_or_string().is_none() {
                self.cursor.bump();
                self.cursor.bump();
            } else {
                self.cluster_here()?;
            }
        }
        Some(kind)
    }

    /// The clause goes before the word that names the backup.
    fn backup(&mut self, kind: Kind, word: &str) -> Option<Kind> {
        if kind == Kind::Backup {
            self.reads.unclear(self.cursor.rest());
        }
        while !self.cursor.at_keywords(word) && !self.cursor.at_keywords("ON CLUSTER") {
            self.cursor.peek()?;
            self.cursor.skip();
        }
        self.cluster_here()?;
        self.expect(word)?;
        // A second one means that an object is called `to` or `from`, and there is no telling which.
        while self.cursor.peek().is_some() {
            if self.cursor.at_keywords(word) {
                return None;
            }
            self.cursor.skip();
        }
        Some(kind)
    }

    fn set(&mut self) -> Option<Kind> {
        if self.cursor.keywords("DEFAULT ROLE") {
            self.cluster_here_or_later()?;
            return Some(Kind::SetDefaultRole);
        }
        if self.cursor.at_keywords("TRANSACTION") {
            return None;
        }
        Some(Kind::Set)
    }

    fn system(&mut self) -> Option<Kind> {
        let (place, target) = system::command(&mut self.cursor)?;
        if place == Place::AfterArguments {
            while !self.cursor.at_end_clauses() && !self.cursor.at_keywords("ON CLUSTER") {
                self.cursor.skip();
            }
        }
        if place != Place::Nowhere {
            self.cluster_here()?;
        }
        if target == Target::Labelled {
            while self.cursor.peek().is_some() {
                if self.any(&["FROM TABLE", "FROM DATABASE", "FOR TABLE"]).is_some() {
                    self.target()?;
                    break;
                }
                self.cursor.skip();
            }
        }
        if target == Target::Names && !self.cursor.at_end_clauses() && !self.cursor.at_keywords("ON VOLUME") {
            loop {
                self.system_target()?;
                if !self.cursor.sign(",") {
                    break;
                }
            }
            // `SYSTEM SYNC REPLICA t IF EXISTS`
            self.found.if_exists = self.cursor.keywords("IF EXISTS");
            if place != Place::Nowhere && self.cursor.at_keywords("ON CLUSTER") {
                self.cluster_here()?;
            }
        }
        Some(Kind::System)
    }

    /// Dictionaries may be named by a string: `SYSTEM RELOAD DICTIONARY 'db.name'`.
    fn system_target(&mut self) -> Option<()> {
        let Some(text) = self.cursor.string() else { return self.target() };
        self.found.targets.push(ObjectName::in_string(text));
        Some(())
    }
}

impl Object {
    fn is_access(self) -> bool {
        matches!(
            self,
            Self::User | Self::Role | Self::RowPolicy | Self::MaskingPolicy | Self::Quota | Self::SettingsProfile
        )
    }
}
