//! Says what a statement does, and finds where its `ON CLUSTER` clause is or would go.

use crate::alter::{self, AlterCommand, AlterKind};
use crate::column::{self, Column};
use crate::cursor::Cursor;
use crate::expression::is_query;
use crate::insert;
use crate::lexer::{Token, TokenKind};
use crate::name::ObjectName;
use crate::system;

/// What a statement does. Only the parts that are set apply to the statement at hand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Description {
    pub kind: Kind,
    /// The objects that a statement of [`Object`]s or rows names. A database is a name without a
    /// `database`. A row or masking policy is given without its table.
    pub targets: Vec<ObjectName>,
    /// RENAME and EXCHANGE: the other name, one for each target.
    pub new_names: Vec<ObjectName>,
    /// The commands of an ALTER of a table or database.
    pub commands: Vec<AlterCommand>,
    pub if_exists: bool,
    pub if_not_exists: bool,
    /// Also set for `REPLACE TABLE` and `REPLACE DICTIONARY`.
    pub or_replace: bool,
    /// The cluster as the server sees it, macros such as `{cluster}` included.
    pub on_cluster: Option<String>,
    /// The engine a CREATE states. `None` leaves the choice to the server.
    pub engine: Option<String>,
    /// CREATE TABLE: it also puts rows into the table, with `AS SELECT` or `CLONE AS`.
    pub is_filled: bool,
    /// CREATE MATERIALIZED VIEW: `POPULATE`, which also fills it with the rows that are there.
    pub populate: bool,
    /// CREATE MATERIALIZED VIEW: it has a `REFRESH` and so runs its query on a schedule.
    pub refresh: bool,
    /// CREATE MATERIALIZED VIEW: the table after `TO`.
    pub to: Option<ObjectName>,
    /// The columns that the CREATE of a table or view lists. `None` if keephouse cannot make one of
    /// them out, and for a dictionary.
    pub columns: Option<Vec<Column>>,
    /// `OPTIMIZE … DEDUPLICATE`, which deletes rows.
    pub deduplicate: bool,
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
    Attach,
    /// `CREATE INDEX` and `DROP INDEX` are here too: the server turns them into an ALTER TABLE.
    Alter(Object),
    /// `DROP TABLE` also drops views and dictionaries.
    Drop(Object),
    Detach,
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
    /// Creates, changes or drops a temporary table or view.
    Temporary,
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
            on_cluster: None,
            engine: None,
            is_filled: false,
            populate: false,
            refresh: false,
            to: None,
            columns: Some(Vec::new()),
            deduplicate: false,
        }
    }
}

/// Where the cluster is, or would go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cluster {
    /// The token that names it.
    Named(Token),
    /// The clause would start at this byte.
    Missing(usize),
}

/// The cluster is `None` if ClickHouse does not take the clause, or if its place is not known.
pub(crate) fn describe(text: &str, tokens: &[Token]) -> (Description, Option<Cluster>) {
    let start = Cursor::new(text, tokens);
    let mut reader = Reader { cursor: start, found: Description::new(), cluster: None };
    match reader.statement() {
        Some(kind) if !runs_in_parallel(start) => (Description { kind, ..reader.found }, reader.cluster),
        _ => (Description { columns: None, ..Description::new() }, None),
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
}

impl Reader<'_> {
    fn statement(&mut self) -> Option<Kind> {
        if let Some(target) = insert::head(&mut { self.cursor }) {
            self.found.targets.extend(target);
            return Some(Kind::Insert);
        }
        if self.cursor.at_query() {
            return Some(Kind::Select);
        }
        let first = self.cursor.peek()?;
        let verb = self.cursor.text(first).to_ascii_uppercase();
        self.cursor.bump();
        let mut ahead = self.cursor;
        ahead.keywords("OR REPLACE");
        match verb.as_str() {
            "CREATE" | "REPLACE" | "ALTER" | "DROP" | "TRUNCATE" if ahead.at_keywords("TEMPORARY") => {
                Some(Kind::Temporary)
            }
            "CREATE" => self.create(),
            "ATTACH" => Some(Kind::Attach),
            "DETACH" => Some(Kind::Detach),
            "REPLACE" => {
                self.found.or_replace = true;
                self.create().filter(|kind| matches!(kind, Kind::Create(Object::Table | Object::Dictionary)))
            }
            "ALTER" => self.alter(),
            "DROP" => self.drop(),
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
                (self.cursor.at_keywords("WHERE") || self.cursor.at_keywords("IN PARTITION")).then_some(Kind::Delete)
            }
            "UPDATE" => {
                self.target()?;
                self.cluster_here()?;
                self.expect("SET")?;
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
            "KILL" => Some(Kind::Kill),
            "GRANT" => self.grant(Kind::Grant),
            "REVOKE" => self.grant(Kind::Revoke),
            "BACKUP" => Some(Kind::Backup),
            "RESTORE" => Some(Kind::Restore),
            "SET" => self.set(),
            "USE" => Some(Kind::Use),
            _ => None,
        }
    }

    fn expect(&mut self, phrase: &str) -> Option<()> {
        self.cursor.keywords(phrase).then_some(())
    }

    fn any(&mut self, phrases: &[&str]) -> Option<()> {
        phrases.iter().any(|phrase| self.cursor.keywords(phrase)).then_some(())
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

    fn tabular(&mut self) -> Option<Object> {
        self.object().filter(|o| matches!(o, Object::Table | Object::View | Object::Dictionary | Object::Database))
    }

    fn target(&mut self) -> Option<()> {
        let name = self.cursor.object_name()?;
        self.found.targets.push(name);
        Some(())
    }

    /// The name of something that does not live in a database.
    fn plain_target(&mut self) -> Option<()> {
        let name = self.cursor.identifier()?;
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

    fn create(&mut self) -> Option<Kind> {
        self.found.or_replace |= self.cursor.keywords("OR REPLACE");
        if self.any(&["INDEX", "UNIQUE INDEX"]).is_some() {
            self.found.if_not_exists = self.cursor.keywords("IF NOT EXISTS");
            return self.index(AlterKind::AddIndex);
        }
        let has_security = self.security()?;
        let object = self.object()?;
        if has_security && !matches!(object, Object::View | Object::MaterializedView) {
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
                self.cluster_here()?;
                match object {
                    Object::Table => self.table()?,
                    Object::Dictionary => self.found.columns = None,
                    _ => self.view()?,
                }
            }
            Object::Database => {
                self.plain_target()?;
                self.uuid()?;
                self.cluster_here()?;
                self.engine()?;
            }
            _ if object.is_access() => {
                self.found.or_replace |= self.cursor.keywords("OR REPLACE");
                self.access_names(object)?;
                self.cluster_here_or_later()?;
            }
            _ => {
                self.plain_target()?;
                self.cluster_here()?;
            }
        }
        Some(Kind::Create(object))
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

    fn engine(&mut self) -> Option<()> {
        if self.cursor.keywords("ENGINE") {
            self.cursor.sign("=");
            self.found.engine = Some(self.cursor.identifier()?);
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
            self.found.is_filled = !is_empty;
            return Some(());
        }
        self.cursor.object_name()?;
        if self.cursor.at_sign("(") {
            // The table stands for the function.
            return Some(());
        }
        if is_clone {
            // It could duplicate rows.
            self.cluster = None;
            self.found.is_filled = true;
        }
        self.storage()
    }

    /// The list of columns, if there is one here.
    fn columns(&mut self) -> bool {
        let has_list = self.cursor.at_sign("(");
        if has_list {
            self.found.columns = column::columns(&self.cursor.group());
            self.cursor.skip();
        }
        has_list
    }

    /// The engine and all clauses after it, up to an `AS`.
    fn storage(&mut self) -> Option<()> {
        self.engine()?;
        while self.cursor.peek().is_some() && !self.cursor.at_keywords("AS") {
            self.found.populate |= at_clause(&self.cursor, "POPULATE");
            self.cursor.skip();
        }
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
        Some(())
    }

    /// The last token was this word, and not a column of that name.
    fn follows(&self, word: &str) -> bool {
        let mut last = self.cursor;
        last.back();
        at_clause(&last, word)
    }

    /// `CREATE INDEX name ON table` and `DROP INDEX name ON table`.
    fn index(&mut self, kind: AlterKind) -> Option<Kind> {
        let name = Some(self.cursor.identifier()?);
        self.expect("ON")?;
        self.target()?;
        self.cluster_here()?;
        let if_exists = std::mem::take(&mut self.found.if_exists);
        let if_not_exists = std::mem::take(&mut self.found.if_not_exists);
        self.found.commands.push(AlterCommand { name, if_exists, if_not_exists, ..AlterCommand::new(kind) });
        Some(Kind::Alter(Object::Table))
    }

    fn alter(&mut self) -> Option<Kind> {
        let object = self.object()?;
        match object {
            Object::Table | Object::Database => {
                if object == Object::Table {
                    self.target()?
                } else {
                    self.plain_target()?
                };
                self.cluster_here()?;
                self.found.commands = alter::commands(&mut self.cursor)?;
                let has = |kind| self.found.commands.iter().any(|c| c.kind == kind);
                let fits_all = |c: &AlterCommand| matches!(c.kind, AlterKind::ModifySetting | AlterKind::ModifyComment);
                if object == Object::Database && !self.found.commands.iter().all(fits_all) {
                    return None;
                }
                // On more than one replica, ATTACH can duplicate rows. FETCH only downloads the parts to the
                // node it runs on.
                if has(AlterKind::AttachPartition) || has(AlterKind::FetchPartition) {
                    self.cluster = None;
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

    /// The rest of DROP and TRUNCATE, from the conditions on.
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
    fn access_name(&mut self) -> Option<String> {
        let name = self.cursor.identifier_or_string()?;
        if !self.cursor.sign("@") {
            return Some(name);
        }
        let host = self.cursor.identifier_or_string()?;
        Some(match host.trim() {
            "%" => name,
            host => format!("{name}@{host}"),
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

    fn set(&mut self) -> Option<Kind> {
        if self.cursor.keywords("DEFAULT ROLE") {
            self.cluster_here_or_later()?;
            return Some(Kind::SetDefaultRole);
        }
        Some(Kind::Set)
    }

    fn system(&mut self) -> Option<Kind> {
        if self.find(|c| c.at_keywords("ON CLUSTER")) || system::to_cluster(&mut self.cursor) {
            self.cluster_here()?;
        }
        Some(Kind::System)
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
