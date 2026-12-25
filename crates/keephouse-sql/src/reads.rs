//! Finds the tables and dictionaries that a statement reads.

use std::ops::Range;

use crate::cursor::Cursor;
use crate::insert;
use crate::lexer::TokenKind;
use crate::name::{Name, ObjectName};

/// What a statement reads when it runs, or what the object it creates reads later.
///
/// Every query in the statement counts, also one in `WITH` that nothing uses. What a view, a table or a
/// function reads in its turn is not known here, nor what the settings of the session add to it: after a
/// `SET` with something `unclear`, all that follows in the session may read more. The table that a
/// statement changes is only in the list if a query in the statement reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reads {
    /// In the order they are written, once for each place.
    pub sources: Vec<Source>,
    /// The places, in bytes of the statement, that may read a table which the text does not tell:
    /// `merge('db', '^x')`, a name that is an expression, the value of a setting such as
    /// `additional_table_filters`, or syntax this crate does not know.
    pub unclear: Vec<Range<usize>>,
}

/// One place that names a table or dictionary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub name: ObjectName,
    pub kind: SourceKind,
    /// False if the name may also stand for something else, such as a column in `a IN b` or a query in
    /// `WITH`. No table is read then.
    pub certain: bool,
    /// Where the name is in the statement, in bytes: `db.t`, or `'db', 't'` in `remote('h', 'db', 't')`.
    pub at: Range<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceKind {
    /// A table or view.
    Table,
    /// The same on other hosts, through `remote`, `cluster` or a `Distributed` table.
    RemoteTable,
    Dictionary,
}

/// Table functions with the arguments `address or cluster, table`. Names match in their exact case only.
const REMOTE_FUNCTIONS: [&str; 4] = ["cluster", "clusterAllReplicas", "remote", "remoteSecure"];
/// Table functions with the arguments `database, table`.
const PART_FUNCTIONS: [&str; 4] =
    ["mergeTreeCodecBlockCounts", "mergeTreeIndex", "mergeTreeProjection", "mergeTreeTextIndex"];
/// Table functions that read no table of ClickHouse, except through a query in their arguments. All
/// others may, also those that a later version adds.
const OTHER_FUNCTIONS: [&str; 76] = [
    "SQLStandardValues",
    "arrowFlight",
    "arrowflight",
    "azureBlobStorage",
    "azureBlobStorageCluster",
    "bigquery",
    "cosn",
    "deltaLake",
    "deltaLakeAzure",
    "deltaLakeAzureCluster",
    "deltaLakeCluster",
    "deltaLakeLocal",
    "deltaLakeS3",
    "deltaLakeS3Cluster",
    "elasticsearch",
    "executable",
    "file",
    "fileCluster",
    "filesystem",
    "format",
    "fuzzJSON",
    "fuzzQuery",
    "gcs",
    "generateRandom",
    "generateSeries",
    "generate_series",
    "hdfs",
    "hdfsCluster",
    "hive",
    "hudi",
    "hudiCluster",
    "iceberg",
    "icebergAzure",
    "icebergAzureCluster",
    "icebergCluster",
    "icebergHDFS",
    "icebergHDFSCluster",
    "icebergLocal",
    "icebergLocalCluster",
    "icebergS3",
    "icebergS3Cluster",
    "input",
    "jdbc",
    "mongodb",
    "mssql",
    "mysql",
    "null",
    "numbers",
    "numbers_mt",
    "obfuscate",
    "odbc",
    "oracle",
    "oss",
    "paimon",
    "paimonAzure",
    "paimonAzureCluster",
    "paimonCluster",
    "paimonHDFS",
    "paimonHDFSCluster",
    "paimonLocal",
    "paimonS3",
    "paimonS3Cluster",
    "postgresql",
    "primes",
    "redis",
    "s3",
    "s3Cluster",
    "sqlite",
    "url",
    "urlCluster",
    "values",
    "view",
    "viewExplain",
    "ytsaurus",
    "zeros",
    "zeros_mt",
];

/// Engines that read no table of ClickHouse, besides all that end in `MergeTree`.
const OTHER_ENGINES: [&str; 59] = [
    "ArrowFlight",
    "AzureBlobStorage",
    "AzureQueue",
    "BigQuery",
    "COSN",
    "DeltaLake",
    "DeltaLakeAzure",
    "DeltaLakeLocal",
    "DeltaLakeS3",
    "Elasticsearch",
    "EmbeddedRocksDB",
    "Executable",
    "ExecutablePool",
    "File",
    "FileLog",
    "FuzzJSON",
    "FuzzQuery",
    "GCS",
    "GenerateRandom",
    "HDFS",
    "Hive",
    "Hudi",
    "Iceberg",
    "IcebergAzure",
    "IcebergHDFS",
    "IcebergLocal",
    "IcebergS3",
    "JDBC",
    "Join",
    "Kafka",
    "KeeperMap",
    "Log",
    "MSSQL",
    "MaterializedPostgreSQL",
    "Memory",
    "MongoDB",
    "MySQL",
    "NATS",
    "Null",
    "ODBC",
    "OSS",
    "Oracle",
    "Paimon",
    "PaimonAzure",
    "PaimonHDFS",
    "PaimonLocal",
    "PaimonS3",
    "PostgreSQL",
    "Pulsar",
    "RabbitMQ",
    "Redis",
    "S3",
    "S3Queue",
    "SQLite",
    "Set",
    "StripeLog",
    "TinyLog",
    "URL",
    "YTsaurus",
];

/// The same for databases. The others show tables that are somewhere else on ClickHouse servers.
const DATABASE_ENGINES: [&str; 13] = [
    "Atomic",
    "DataLakeCatalog",
    "Filesystem",
    "HDFS",
    "MaterializedPostgreSQL",
    "Memory",
    "MySQL",
    "Ordinary",
    "PostgreSQL",
    "Replicated",
    "S3",
    "SQLite",
    "URL",
];

/// Settings with an expression or a table in their value, which the query then reads as well. `database` is
/// where the server looks for names without one, and a `profile` can set all of these.
const READING_SETTINGS: [&str; 9] = [
    "additional_result_filter",
    "additional_table_filters",
    "database",
    "filter",
    "implicit_table_at_top_level",
    "order",
    "parallel_replicas_custom_key",
    "profile",
    "select",
];

const JOINS: [&str; 15] = [
    "ALL", "ANTI", "ANY", "ASOF", "CROSS", "FULL", "GLOBAL", "INNER", "LEFT", "LOCAL", "NATURAL", "OUTER", "PASTE",
    "RIGHT", "SEMI",
];

/// Never an alias without `AS`, on any server, so they end an expression.
const RESERVED: [&str; 38] = [
    "ALL",
    "ANTI",
    "ANY",
    "ARRAY",
    "ASOF",
    "CROSS",
    "ELSE",
    "EXCEPT",
    "FINAL",
    "FORMAT",
    "FROM",
    "FULL",
    "GLOBAL",
    "GROUP",
    "HAVING",
    "INNER",
    "INTERSECT",
    "INTO",
    "JOIN",
    "LEFT",
    "LIMIT",
    "OFFSET",
    "ON",
    "ONLY",
    "ORDER",
    "PARALLEL",
    "PASTE",
    "PREWHERE",
    "QUALIFY",
    "RIGHT",
    "SAMPLE",
    "SEMI",
    "SETTINGS",
    "UNION",
    "USING",
    "WHERE",
    "WINDOW",
    "WITH",
];

const SET_OPERATIONS: [&str; 3] = ["UNION", "EXCEPT", "INTERSECT"];

/// Deeper brackets than this are not read. The server itself gives up at 1000.
const DEEPEST: usize = 200;

/// Where a list of expressions ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Until {
    /// With the brackets or the text, and no keyword matters.
    End,
    /// The same inside `position(a IN b)`, where `b` is no table.
    EndOfPosition,
    /// At the next clause of a query.
    Clause,
    /// The same, and a comma may stand before the FROM: `SELECT a, FROM t`.
    Select,
    /// The same in `LIMIT 1 BY a`.
    Limit,
    /// The same in `ORDER BY a WITH FILL FROM 1 TO 2 STEP 3`.
    OrderBy,
    /// The same, or at a comma.
    Comma,
    /// At the comma or the query after `1 AS a` in a WITH.
    With,
    /// At the first word that is no part of the value. An alias is none either.
    Value,
}

const UNITS: [&str; 11] =
    ["NANOSECOND", "MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR"];

/// What names mean in some part of a statement.
#[derive(Debug, Clone, Default)]
pub(crate) struct Scope {
    /// Names of queries in WITH that are seen here.
    known: Vec<String>,
    /// In the body of such a query: its own name and those around it, which are tables there.
    own: Vec<String>,
    /// The server looks a name in such a body up where the query is used, so any query in a WITH may be
    /// meant. In a table function none is, or all.
    is_loose: bool,
}

#[derive(Default)]
pub(crate) struct Walker {
    found: Reads,
    /// The names of all queries in a WITH, anywhere in the statement.
    queries: Vec<String>,
    aliases: Vec<String>,
    /// Names in the body of a WITH query that stand for an earlier one. If the queries go round in a
    /// circle, the server takes one of them for a table.
    hidden: Vec<Source>,
    may_go_round: bool,
    /// The sources that name a dictionary without quotes, so that it could be an alias.
    unquoted: Vec<usize>,
    is_remote: bool,
    depth: usize,
}

impl Walker {
    /// For a statement of which the cursor is at the start.
    pub fn new(mut start: Cursor<'_>) -> Self {
        let mut walker = Self::default();
        // Whether a list of settings has begun, in the statement and in each open bracket.
        let mut in_settings = vec![start.at_keywords("SET")];
        while let Some(token) = start.peek() {
            walker.queries.extend(with_query(&mut { start }).map(|(name, _)| name));
            match token.kind {
                TokenKind::Open => in_settings.push(false),
                TokenKind::Close => drop(in_settings.pop()),
                _ => {
                    if let Some(inside) = in_settings.last_mut() {
                        if *inside {
                            walker.setting(start);
                        }
                        *inside = at_settings(&start) || (*inside && !start.at_query());
                    }
                }
            }
            start.bump();
        }
        walker
    }

    /// Looks for one of [`READING_SETTINGS`] in a list of settings.
    fn setting(&mut self, mut c: Cursor<'_>) {
        let is_next = c.previous().is_some_and(|t| {
            t.kind == TokenKind::Comma
                || ["SET", "SETTING", "SETTINGS"].iter().any(|word| c.text(t).eq_ignore_ascii_case(word))
        });
        let is_known = c.identifier().is_some_and(|name| READING_SETTINGS.contains(&name.as_str()));
        if is_next && is_known && (c.sign("=") || c.sign("==")) {
            let start = c;
            Self::default().expressions(&mut c, &Scope::default(), Until::Value);
            self.unclear(c.since(&start));
        }
    }

    pub fn finish(mut self) -> Reads {
        if self.may_go_round {
            self.found.sources.extend(self.hidden.into_iter().map(|source| Source { certain: false, ..source }));
        }
        for at in self.unquoted {
            let source = &mut self.found.sources[at];
            if matches!(&source.name.name, Name::Plain(name) if self.aliases.contains(name)) {
                source.certain = false;
                self.found.unclear.push(source.at.clone());
            }
        }
        self.found.sources.sort_by_key(|source| source.at.start);
        self.found.unclear.sort_by_key(|place| place.start);
        self.found
    }

    pub fn unclear(&mut self, place: Range<usize>) {
        if !place.is_empty() {
            self.found.unclear.push(place);
        }
    }

    /// Gives up on all that is left.
    fn give_up(&mut self, c: &mut Cursor<'_>) {
        self.unclear(c.rest());
        while c.peek().is_some() {
            c.bump();
        }
    }

    /// `name` stands where a table can be.
    pub fn table(&mut self, name: ObjectName, at: Range<usize>, scope: &Scope, certain: bool) {
        let kind = if self.is_remote { SourceKind::RemoteTable } else { SourceKind::Table };
        let mut source = Source { name, kind, certain, at };
        if let ObjectName { database: None, name: Name::Plain(name) } = &source.name
            && !self.is_remote
        {
            if scope.known.contains(name) {
                if scope.is_loose {
                    self.hidden.push(source);
                }
                return;
            }
            if scope.is_loose {
                let meant = self.queries.iter().filter(|query| *query == name).count();
                let is_other = meant > usize::from(scope.own.contains(name));
                self.may_go_round |= is_other;
                source.certain &= !is_other;
            }
        }
        self.found.sources.push(source);
    }

    /// All that is left is a query, perhaps in brackets.
    pub fn query(&mut self, mut c: Cursor<'_>, scope: &Scope) {
        self.set_operations(&mut c, scope, None);
        self.give_up(&mut c);
    }

    /// One query, or several with UNION, EXCEPT or INTERSECT between them. Returns the names in the WITH
    /// of a lone SELECT. The first of several shares them with the others.
    ///
    /// `recursive` is the name of the query in WITH RECURSIVE that this is the body of.
    fn set_operations(&mut self, c: &mut Cursor<'_>, scope: &Scope, recursive: Option<&str>) -> Vec<String> {
        if self.depth == DEEPEST {
            self.give_up(c);
            return Vec::new();
        }
        self.depth += 1;
        let mut scope = scope.clone();
        let mut names = Vec::new();
        let mut parts = 0;
        loop {
            let of_part = if c.at_sign("(") {
                let mut group = c.group();
                c.skip();
                let names = self.set_operations(&mut group, &scope, recursive.filter(|_| parts == 0));
                self.give_up(&mut group);
                names
            } else {
                self.select(c, &scope)
            };
            parts += 1;
            if parts == 1 {
                scope.known.extend(of_part.iter().cloned());
                scope.known.extend(recursive.map(str::to_owned));
                names = of_part;
            }
            if !SET_OPERATIONS.iter().any(|word| c.keywords(word)) {
                break;
            }
            let _ = c.keywords("ALL") || c.keywords("DISTINCT");
        }
        // These may follow brackets.
        if c.at_any(&["SETTINGS", "FORMAT", "INTO OUTFILE"]) {
            self.select(c, &scope);
        }
        self.depth -= 1;
        if parts == 1 { names } else { Vec::new() }
    }

    /// Returns the names in its WITH.
    fn select(&mut self, c: &mut Cursor<'_>, scope: &Scope) -> Vec<String> {
        const CLAUSES: [&str; 13] = [
            "PREWHERE",
            "WHERE",
            "GROUP BY",
            "HAVING",
            "WINDOW",
            "QUALIFY",
            "FETCH FIRST",
            "FETCH NEXT",
            "ONLY",
            "SETTINGS",
            "FORMAT",
            "INTO OUTFILE",
            "WITH",
        ];
        let mut scope = scope.clone();
        let names = if c.keywords("WITH") { self.with(c, &mut scope) } else { Vec::new() };
        let (mut has_columns, mut has_tables) = (false, false);
        while c.peek().is_some() && !c.at_any(&SET_OPERATIONS) {
            let until = if !has_tables && c.keywords("FROM") {
                has_tables = true;
                if self.joined(c, &scope).is_none() {
                    break;
                }
                continue;
            } else if !has_columns && c.keywords("SELECT") {
                has_columns = true;
                let _ = c.keywords("DISTINCT") || c.keywords("ALL");
                if c.keywords("TOP") {
                    c.bump();
                    c.keywords("WITH TIES");
                }
                Until::Select
            } else if c.keywords("LIMIT") || c.keywords("OFFSET") {
                Until::Limit
            } else if c.keywords("ORDER BY") || c.keywords("WITH FILL FROM") || c.keywords("WITH FILL") {
                Until::OrderBy
            } else if CLAUSES.iter().any(|clause| c.keywords(clause)) {
                Until::Clause
            } else {
                break;
            };
            self.expressions(c, &scope, until);
        }
        if !c.at_any(&SET_OPERATIONS) {
            self.give_up(c);
        }
        names
    }

    /// What follows the word WITH, up to the query. Returns the names of its queries, which `scope` gets
    /// too.
    pub fn with(&mut self, c: &mut Cursor<'_>, scope: &mut Scope) -> Vec<String> {
        let is_recursive = c.keywords("RECURSIVE");
        let mut names = Vec::new();
        loop {
            if let Some((name, mut body)) = with_query(c) {
                let mut inner = Scope { is_loose: true, ..scope.clone() };
                inner.own.push(name.clone());
                self.subquery(&mut body, &inner, is_recursive.then_some(name.as_str()));
                scope.known.push(name.clone());
                names.push(name);
            } else {
                self.expressions(c, scope, Until::With);
            }
            // The last comma may be one too many.
            let has_more = c.sign(",");
            let at_query = c.at_from() || c.at_any(&["SELECT", "INSERT INTO"]);
            if !has_more || (at_query && with_query(&mut { *c }).is_none()) {
                return names;
            }
        }
    }

    /// The inside of brackets that hold a query.
    fn subquery(&mut self, c: &mut Cursor<'_>, scope: &Scope, recursive: Option<&str>) {
        if c.keywords("EXPLAIN") {
            insert::explain_options(c);
            // The server makes a table function of it.
            self.set_operations(c, &Scope { is_loose: true, ..Scope::default() }, None);
        } else if c.at_keywords("VALUES") {
            self.expressions(c, scope, Until::End);
        } else {
            self.set_operations(c, scope, recursive);
        }
        self.give_up(c);
    }

    /// The tables after a FROM, or in brackets there. `None` where it gives up.
    fn joined(&mut self, c: &mut Cursor<'_>, scope: &Scope) -> Option<()> {
        // `FROM t AS x, x` reads only `t`. So each name has to be compared with the other aliases.
        let mut aliases: Vec<(usize, String)> = Vec::new();
        let mut names: Vec<(usize, usize)> = Vec::new();
        let mut number = 0;
        let result = loop {
            number += 1;
            let before = self.found.sources.len();
            let is_name = !c.at_sign("(");
            if self.element(c, scope).is_none() {
                break None;
            }
            if is_name && self.found.sources.len() == before + 1 {
                names.push((number, before));
            }
            self.alias(c, |alias| aliases.push((number, alias)));
            let goes_on = loop {
                if c.sign(",") || join(c) {
                    break true;
                } else if ["ARRAY JOIN", "LEFT ARRAY JOIN", "INNER ARRAY JOIN"].iter().any(|join| c.keywords(join)) {
                    self.expressions(c, scope, Until::Clause);
                } else if c.keywords("ON") {
                    self.expressions(c, scope, Until::Comma);
                } else if c.keywords("USING") {
                    // Without brackets, the names after a comma are columns too.
                    if c.at_sign("(") {
                        c.skip();
                    } else {
                        self.expressions(c, scope, Until::Clause);
                    }
                } else {
                    break false;
                }
            };
            if !goes_on {
                break Some(());
            }
        };
        for (number, at) in names {
            let source = &mut self.found.sources[at];
            if let ObjectName { database: None, name: Name::Plain(name) } = &source.name {
                source.certain &= !aliases.iter().any(|(of, alias)| *of != number && alias == name);
            }
        }
        result
    }

    /// One table, query, table function or join in brackets.
    pub fn element(&mut self, c: &mut Cursor<'_>, scope: &Scope) -> Option<()> {
        if c.at_sign("(") {
            let mut group = c.group();
            c.skip();
            if is_query(&group) || group.at_keywords("VALUES") {
                self.subquery(&mut group, scope, None);
            } else if self.depth == DEEPEST {
                self.give_up(&mut group);
            } else {
                self.depth += 1;
                self.joined(&mut group, scope);
                self.give_up(&mut group);
                self.depth -= 1;
            }
            return Some(());
        }
        let start = *c;
        let name = match c.string() {
            Some(name) => ObjectName { database: None, name: Name::Plain(name) },
            None => c.object_name()?,
        };
        if c.at_sign("(") {
            let (at, group) = (c.since(&start), c.group());
            c.skip();
            self.table_function(name, at, c.since(&start), &group);
        } else {
            self.table(name, c.since(&start), scope, true);
        }
        Some(())
    }

    /// What may follow a table: its alias, FINAL and SAMPLE.
    fn alias(&mut self, c: &mut Cursor<'_>, mut found: impl FnMut(String)) {
        loop {
            if c.keywords("SAMPLE") {
                // `1 / 10 OFFSET 1 / 2`
                c.skip();
                while c.sign("/") || c.keywords("OFFSET") {
                    c.skip();
                }
            } else if c.keywords("STREAM CURSOR") || c.keywords("UUID") {
                c.skip();
            } else if c.keywords("FINAL") {
            } else if c.keywords("AS") || c.peek().is_some_and(|t| is_name(t.kind) && !at_reserved(c) && !at_join(c)) {
                // `FROM t SELECT 1`
                if c.at_keywords("SELECT") {
                    return;
                }
                let Some(name) = c.identifier() else { return };
                self.aliases.push(name.clone());
                found(name);
                if c.at_sign("(") {
                    c.skip();
                }
            } else {
                return;
            }
        }
    }

    /// `name` stands at `at`, and the whole call at `call`.
    fn table_function(&mut self, name: ObjectName, at: Range<usize>, call: Range<usize>, group: &Cursor<'_>) {
        // The function may run elsewhere, where no query of a WITH is known.
        let scope = Scope { is_loose: true, ..Scope::default() };
        let arguments = group.list();
        let function = match &name {
            ObjectName { database: None, name: Name::Plain(function) } => function.as_str(),
            // Only a view with parameters has a database: `db.v(a = 1)`.
            _ => return self.table(name, at, &scope, true),
        };
        if function == "dictionary" {
            self.dictionary(arguments.first(), call, SourceKind::Dictionary);
        } else if REMOTE_FUNCTIONS.contains(&function) {
            self.remote(arguments.get(1..).unwrap_or_default(), call);
        } else if function == "loop" {
            self.one_or_pair(&arguments, call);
        } else if PART_FUNCTIONS.contains(&function) {
            self.pair(&arguments, call);
        } else {
            if !OTHER_FUNCTIONS.contains(&function) {
                let is_parameter = |argument: &Cursor<'_>| {
                    let mut argument = *argument;
                    argument.identifier().is_some() && argument.sign("=")
                };
                self.unclear(call);
                if arguments.iter().all(is_parameter) {
                    self.table(name, at, &scope, false);
                }
            }
            self.brackets(*group, &scope, Until::End);
        }
    }

    /// The table of `remote` or a like function, from the argument after the address on.
    fn remote(&mut self, arguments: &[Cursor<'_>], place: Range<usize>) {
        let was_remote = std::mem::replace(&mut self.is_remote, true);
        match arguments.first().and_then(whole_name) {
            // `'db.t'`, or `db, t`.
            Some(ObjectName { database: None, name: Name::Plain(text) }) if text.contains('.') => {
                let at = arguments[0].rest();
                self.table(ObjectName::in_string(text), at, &Scope::default(), true);
            }
            Some(ObjectName { database: None, .. }) => self.pair(arguments, place),
            _ if arguments.first().is_some_and(is_current_database) => self.pair(arguments, place),
            _ => self.one_or_pair(&arguments[..arguments.len().min(1)], place),
        }
        self.is_remote = was_remote;
    }

    /// `t`, `db.t`, another table function, or `db, t`.
    fn one_or_pair(&mut self, arguments: &[Cursor<'_>], place: Range<usize>) {
        let [only] = arguments else { return self.pair(arguments, place) };
        let mut c = *only;
        if self.depth == DEEPEST || c.at_sign("(") {
            return self.unclear(place);
        }
        let scope = Scope { is_loose: true, ..Scope::default() };
        if let Some(name) = whole_name(only) {
            return self.table(name.cut_at_first_dot(), only.rest(), &scope, true);
        }
        self.depth += 1;
        if self.element(&mut c, &scope).is_none() || c.peek().is_some() {
            self.unclear(place);
        }
        self.depth -= 1;
    }

    /// `db, t`, where the database may also be `''` or `currentDatabase()`.
    fn pair(&mut self, arguments: &[Cursor<'_>], place: Range<usize>) {
        let [database, table, ..] = arguments else { return self.unclear(place) };
        let database_name = match whole_name(database) {
            Some(ObjectName { database: None, name }) => Some(name),
            _ if is_current_database(database) => None,
            _ => return self.unclear(place),
        };
        let Some(ObjectName { database: None, name }) = whole_name(table) else { return self.unclear(place) };
        let name = ObjectName { database: database_name.filter(|name| *name != Name::Plain(String::new())), name };
        self.table(name, database.rest().start..table.rest().end, &Scope::default(), true);
    }

    /// The argument that names a dictionary, or the table of `joinGet`.
    fn dictionary(&mut self, argument: Option<&Cursor<'_>>, place: Range<usize>, kind: SourceKind) {
        let Some(name) = argument.and_then(whole_name) else { return self.unclear(place) };
        let is_unquoted = argument.is_some_and(|c| { *c }.identifier().is_some());
        let name = match name {
            ObjectName { database: None, name: Name::Plain(text) } => {
                if is_unquoted {
                    self.unquoted.push(self.found.sources.len());
                }
                ObjectName::in_string(text)
            }
            name => name,
        };
        let at = argument.map_or(place, Cursor::rest);
        self.found.sources.push(Source { name, kind, certain: true, at });
    }

    /// The engine of a table, with the cursor after its name.
    pub fn engine(&mut self, engine: &str, c: &Cursor<'_>, place: Range<usize>) {
        let arguments = if c.at_sign("(") { c.group().list() } else { Vec::new() };
        match engine {
            "Distributed" => {
                self.is_remote = true;
                self.pair(arguments.get(1..).unwrap_or_default(), place);
                self.is_remote = false;
            }
            "Remote" | "RemoteSecure" => self.remote(arguments.get(1..).unwrap_or_default(), place),
            "Buffer" => self.pair(&arguments, place),
            "Alias" => self.one_or_pair(&arguments, place),
            "Dictionary" => self.dictionary(arguments.first(), place, SourceKind::Dictionary),
            _ if engine.ends_with("MergeTree") || OTHER_ENGINES.contains(&engine) => {}
            _ => self.unclear(place),
        }
    }

    pub fn database_engine(&mut self, engine: &str, place: Range<usize>) {
        if !DATABASE_ENGINES.contains(&engine) {
            self.unclear(place);
        }
    }

    /// The inside of brackets in an expression.
    fn brackets(&mut self, mut c: Cursor<'_>, scope: &Scope, until: Until) {
        if self.depth == DEEPEST {
            return self.give_up(&mut c);
        }
        self.depth += 1;
        if is_query(&c) {
            self.subquery(&mut c, scope, None);
        } else {
            self.expressions(&mut c, scope, until);
        }
        self.depth -= 1;
    }

    /// Goes over expressions, and stops where `until` says. Only the server knows whether they are valid.
    pub fn expressions(&mut self, c: &mut Cursor<'_>, scope: &Scope, until: Until) {
        /// A value follows each of these.
        const OPERATORS: [&str; 17] = [
            "AND",
            "OR",
            "LIKE",
            "NOT LIKE",
            "ILIKE",
            "NOT ILIKE",
            "BETWEEN",
            "NOT BETWEEN",
            "DIV",
            "MOD",
            "REGEXP",
            "NOT REGEXP",
            "SIMILAR TO",
            "NOT SIMILAR TO",
            "AT TIME ZONE",
            "IS DISTINCT FROM",
            "IS NOT DISTINCT FROM",
        ];
        const TESTS: [&str; 8] = [
            "IS NULL",
            "IS NOT NULL",
            "IS TRUE",
            "IS NOT TRUE",
            "IS FALSE",
            "IS NOT FALSE",
            "IS UNKNOWN",
            "IS NOT UNKNOWN",
        ];
        let any = |c: &mut Cursor<'_>, words: &[&str]| words.iter().any(|word| c.keywords(word));
        let to_the_end = matches!(until, Until::End | Until::EndOfPosition);
        // What stands here is a value, or else an operator, an alias or the next clause.
        let mut is_value = true;
        let (mut cases, mut intervals) = (0_usize, 0_usize);
        // After `*` and `COLUMNS('x')`, which may be followed by `EXCEPT (a)`.
        let mut is_star = false;
        while let Some(token) = c.peek() {
            if token.kind == TokenKind::Comma {
                if matches!(until, Until::Comma | Until::With | Until::Value) {
                    return;
                }
                c.bump();
                (is_value, is_star) = (true, false);
                if until == Until::Select && c.at_from() {
                    return;
                }
                continue;
            }
            if is_value {
                is_value = false;
                match token.kind {
                    TokenKind::BareWord if c.keywords("NOT") => is_value = true,
                    TokenKind::BareWord if at_case(c) => {
                        c.bump();
                        c.keywords("WHEN");
                        (is_value, cases) = (true, cases + 1);
                    }
                    TokenKind::BareWord if at_interval(c) => {
                        c.bump();
                        c.sign("-");
                        (is_value, intervals) = (true, intervals + 1);
                    }
                    kind if is_name(kind) => {
                        is_star = c.at_keywords("COLUMNS");
                        self.name(c, scope);
                    }
                    TokenKind::Open => self.group(c, scope),
                    TokenKind::Operator if c.sign("*") => is_star = true,
                    kind => {
                        c.bump();
                        is_value = matches!(kind, TokenKind::Operator | TokenKind::Dot);
                    }
                }
                continue;
            }
            match token.kind {
                TokenKind::Open => self.group(c, scope),
                TokenKind::Dot => {
                    c.bump();
                    if c.peek().is_some_and(|t| is_name(t.kind)) {
                        c.bump();
                    }
                    is_star = c.sign("*");
                }
                TokenKind::Operator if c.at_sign("|>") && !to_the_end => return,
                TokenKind::Operator => {
                    c.bump();
                    (is_value, is_star) = (true, false);
                }
                TokenKind::BareWord if at_partition(c) => {
                    if until == Until::Value {
                        return;
                    }
                    c.keywords("IN PARTITION");
                    is_value = true;
                }
                TokenKind::BareWord if any(c, &["IN", "NOT IN", "GLOBAL IN", "GLOBAL NOT IN"]) => {
                    is_value = until == Until::EndOfPosition || self.after_in(c, scope);
                }
                TokenKind::BareWord if any(c, &OPERATORS) => is_value = true,
                TokenKind::BareWord if any(c, &TESTS) => {}
                TokenKind::BareWord if cases > 0 && any(c, &["WHEN", "THEN", "ELSE"]) => is_value = true,
                TokenKind::BareWord if cases > 0 && c.keywords("END") => cases -= 1,
                TokenKind::BareWord if intervals > 0 && at_unit(c) => {
                    c.bump();
                    intervals -= 1;
                }
                TokenKind::BareWord | TokenKind::QuotedName if until == Until::Value => {
                    if !c.keywords("ESCAPE") {
                        return;
                    }
                }
                TokenKind::BareWord if c.keywords("AS") => self.aliases.extend(c.identifier()),
                TokenKind::BareWord if is_star && at_star_change(c) => {
                    c.bump();
                    c.keywords("STRICT");
                    is_value = true;
                }
                TokenKind::BareWord if until == Until::Limit && c.keywords("BY") => is_value = true,
                TokenKind::BareWord if until == Until::OrderBy && any(c, &["TO", "STEP", "STALENESS"]) => {
                    is_value = true;
                }
                TokenKind::BareWord if until == Until::With && c.at_any(&["SELECT", "INSERT INTO"]) => return,
                TokenKind::BareWord if to_the_end && at_reserved(c) => {
                    c.bump();
                    is_value = true;
                }
                TokenKind::BareWord if !to_the_end && (at_reserved(c) || at_join(c)) => return,
                TokenKind::BareWord if !to_the_end && c.at_any(&["FETCH FIRST", "FETCH NEXT"]) => return,
                // An alias, or a word before a value such as the DISTINCT in `count(DISTINCT f(a))`.
                kind if is_name(kind) => {
                    let start = *c;
                    if !self.name(c, scope) {
                        self.aliases.extend({ start }.identifier());
                    }
                }
                _ => c.bump(),
            }
        }
    }

    /// The brackets here, or a parameter.
    fn group(&mut self, c: &mut Cursor<'_>, scope: &Scope) {
        if c.parameter().is_none() {
            self.brackets(c.group(), scope, Until::End);
            c.skip();
        }
    }

    /// A name in an expression. True if it is that of a function.
    fn name(&mut self, c: &mut Cursor<'_>, scope: &Scope) -> bool {
        let start = *c;
        let name = c.identifier().unwrap_or_default();
        if name.is_empty() {
            c.bump();
        }
        if !c.at_sign("(") {
            return false;
        }
        let group = c.group();
        c.skip();
        let mut until = Until::End;
        if ["dictGet", "dictHas", "dictIsIn"].iter().any(|function| name.starts_with(function)) {
            self.dictionary(group.list().first(), c.since(&start), SourceKind::Dictionary);
        } else if name.starts_with("joinGet") {
            self.dictionary(group.list().first(), c.since(&start), SourceKind::Table);
        } else if is_in_function(&name) {
            if let Some(argument) = group.list().get(1) {
                self.after_in(&mut { *argument }, scope);
            }
        } else if name.eq_ignore_ascii_case("position") {
            until = Until::EndOfPosition;
        }
        self.brackets(group, scope, until);
        true
    }

    /// What follows `a IN`: moves past it if it is the name of a table. Otherwise it is a value, and that
    /// is still to be read.
    fn after_in(&mut self, c: &mut Cursor<'_>, scope: &Scope) -> bool {
        let mut inside = *c;
        let mut depth = 0;
        while inside.at_sign("(") && depth < DEEPEST {
            let mut after = inside;
            after.skip();
            if is_query(&inside.group()) || depth > 0 && after.peek().is_some() {
                return true;
            }
            inside = inside.group();
            depth += 1;
        }
        let start = inside;
        let is_value = inside.at_any(&["NULL", "TRUE", "FALSE"]) || { inside }
            .parameter()
            .is_some_and(|(_, kind)| !kind.eq_ignore_ascii_case("Identifier"));
        let Some(name) = inside.object_name().filter(|_| !is_value) else { return true };
        let at = inside.since(&start);
        if depth > 0 {
            if inside.keywords("AS") {
                inside.identifier();
            }
            if inside.peek().is_some() {
                return true;
            }
            c.skip();
        } else {
            let binds_closer = |sign: &&str| inside.at_sign(sign);
            if ["(", "[", ".", "::", "+", "-", "*", "/", "%", "||"].iter().any(binds_closer) {
                return true;
            }
            *c = inside;
        }
        self.table(name, at, scope, false);
        false
    }
}

fn is_name(kind: TokenKind) -> bool {
    matches!(kind, TokenKind::BareWord | TokenKind::QuotedName)
}

/// `in(a, b)` and the other functions that the server makes of `IN`.
fn is_in_function(name: &str) -> bool {
    let name = name.strip_suffix("IgnoreSet").unwrap_or(name);
    let name = name.strip_prefix("global").unwrap_or(name);
    ["in", "notIn", "nullIn", "notNullIn"].iter().any(|function| name.eq_ignore_ascii_case(function))
}

/// The name, if the whole argument is one, with or without quotes of any kind.
fn whole_name(argument: &Cursor<'_>) -> Option<ObjectName> {
    let mut c = *argument;
    let name = match c.string() {
        Some(name) => ObjectName { database: None, name: Name::Plain(name) },
        None => c.object_name()?,
    };
    c.peek().is_none().then_some(name)
}

fn is_current_database(argument: &Cursor<'_>) -> bool {
    let mut c = *argument;
    c.keywords("currentDatabase") && c.sign("(") && c.sign(")") && c.peek().is_none()
}

/// The inside of brackets is a query and not a list of values.
pub(crate) fn is_query(c: &Cursor<'_>) -> bool {
    let mut c = *c;
    // Saves the search for the ends of brackets that hold something else.
    let mut first = c;
    while first.sign("(") {}
    if !first.at_query() && !first.at_keywords("EXPLAIN") {
        return false;
    }
    for _ in 0..DEEPEST {
        if !c.at_sign("(") {
            let mut ahead = c;
            if ahead.keywords("EXPLAIN") {
                insert::explain_options(&mut ahead);
            }
            return ahead.at_query();
        }
        // `(SELECT 1) UNION ALL …`, but not `(SELECT 1) + 1`.
        let mut after = c;
        after.skip();
        if after.peek().is_some() && !after.at_any(&SET_OPERATIONS) {
            return false;
        }
        c = c.group();
    }
    false
}

/// Moves past `name AS (SELECT …)` in a WITH, if it is here. Returns the name and the query.
fn with_query<'a>(c: &mut Cursor<'a>) -> Option<(String, Cursor<'a>)> {
    let mut ahead = *c;
    let name = ahead.identifier()?;
    // The names of its columns.
    if ahead.sign("(") {
        ahead.identifier()?;
        while ahead.sign(",") {
            ahead.identifier()?;
        }
        if !ahead.sign(")") {
            return None;
        }
    }
    if !ahead.keywords("AS") {
        return None;
    }
    ahead.keywords("MATERIALIZED");
    if !ahead.at_sign("(") {
        return None;
    }
    let body = ahead.group();
    if !is_query(&body) && !body.at_keywords("VALUES") {
        return None;
    }
    ahead.skip();
    *c = ahead;
    Some((name, body))
}

/// `SETTINGS a = 1`, and not a column of that name. Users have `MODIFY SETTING a = 1` too.
fn at_settings(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    (ahead.keywords("SETTINGS") || ahead.keywords("SETTING"))
        && !ahead.at_keywords("AS")
        && ahead.identifier().is_some()
}

fn at_reserved(c: &Cursor<'_>) -> bool {
    c.at_any(&RESERVED)
}

/// Moves past `LEFT JOIN` or any other kind, but not `ARRAY JOIN`.
fn join(c: &mut Cursor<'_>) -> bool {
    let mut ahead = *c;
    while JOINS.iter().any(|word| ahead.keywords(word)) {}
    let found = ahead.keywords("JOIN");
    if found {
        *c = ahead;
    }
    found
}

fn at_join(c: &Cursor<'_>) -> bool {
    join(&mut { *c })
}

/// `DAY` or `DAYS`, as in `INTERVAL 1 DAY`.
fn at_unit(c: &Cursor<'_>) -> bool {
    let word = c.peek().map_or("", |t| c.text(t));
    let is = |unit: &&str| word.get(..unit.len()).is_some_and(|start| start.eq_ignore_ascii_case(unit));
    UNITS.iter().filter(|unit| is(unit)).any(|unit| matches!(&word[unit.len()..], "" | "s" | "S"))
}

/// `INTERVAL` as in `INTERVAL a DAY`, and not a column of that name.
fn at_interval(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    if !ahead.keywords("INTERVAL") {
        return false;
    }
    ahead.sign("-");
    match ahead.peek().map(|t| t.kind) {
        Some(TokenKind::String | TokenKind::Number) => return true,
        Some(TokenKind::Open) => ahead.skip(),
        _ if ahead.at_keywords("AS") || ahead.object_name().is_none() => return false,
        _ if ahead.at_sign("(") => ahead.skip(),
        _ => {}
    }
    at_unit(&ahead)
}

/// `CASE` as in `CASE a WHEN 1 THEN 2 END`, and not a column of that name.
fn at_case(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    if !ahead.keywords("CASE") {
        return false;
    }
    // `CASE from WHEN` has a column called `from`. In `SELECT case FROM t` it is `case` that is one.
    let is_after_value = |c: &Cursor<'_>| {
        const BEFORE_VALUE: [&str; 6] = ["CASE", "WHEN", "THEN", "AND", "OR", "NOT"];
        let before = c.previous();
        before.is_some_and(|t| t.kind != TokenKind::Operator)
            && !BEFORE_VALUE.iter().any(|word| before.is_some_and(|t| c.text(t).eq_ignore_ascii_case(word)))
    };
    let mut has_when = false;
    while ahead.peek().is_some_and(|t| t.kind != TokenKind::Comma) {
        if is_after_value(&ahead) && ahead.at_any(&["FROM", "SELECT"]) {
            return false;
        }
        if has_when && ahead.at_any(&["THEN", "CASE"]) {
            return true;
        }
        if ahead.at_keywords("CASE") {
            return false;
        }
        has_when |= ahead.at_keywords("WHEN");
        ahead.skip();
    }
    false
}

/// The `IN PARTITION 'x'` of a DELETE, UPDATE or ALTER.
fn at_partition(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    ahead.keywords("IN PARTITION")
        && (ahead.at_any(&["ID", "ALL"])
            || ahead.peek().is_some_and(|t| matches!(t.kind, TokenKind::String | TokenKind::Number | TokenKind::Open)))
}

/// `* EXCEPT (a)`, `* REPLACE (1 AS a)` or `* APPLY f`, but not `SELECT * EXCEPT (SELECT 1)`.
fn at_star_change(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    if ahead.keywords("EXCEPT") {
        let has_word = ahead.keywords("ALL") || ahead.keywords("DISTINCT");
        return !has_word && !ahead.at_query();
    }
    ahead.at_any(&["REPLACE", "APPLY"])
}
