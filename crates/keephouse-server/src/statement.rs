//! Checks one statement and encodes its parameters, so that both transports send the same thing.

use std::collections::BTreeMap;
use std::ops::Range;
use std::time::Duration;

use keephouse_core::sql::Query;

/// Settings of every read. `readonly = 2` still lets the statement change other settings.
const READ_SETTINGS: [(&str, &str); 6] = [
    ("readonly", "2"),
    // A profile can switch the cache on for system tables too. The answer is then as old as the cache allows.
    ("use_query_cache", "0"),
    ("output_format_json_map_as_array_of_tuples", "0"),
    ("output_format_json_quote_64bit_integers", "0"),
    ("output_format_json_quote_decimals", "1"),
    ("output_format_json_quote_denormals", "1"),
];

/// Settings of every statement, unless the caller sets them. The profile of a ClickHouse user can
/// make the server leave rows out and call that success, for a read and for `INSERT ... SELECT`.
/// With these it returns every row or an error.
const EVERY_ROW: [(&str, &str); 16] = [
    ("additional_result_filter", ""),
    ("additional_table_filters", "{}"),
    ("distinct_overflow_mode", "throw"),
    ("group_by_overflow_mode", "throw"),
    ("join_overflow_mode", "throw"),
    ("limit", "0"),
    ("offset", "0"),
    ("read_overflow_mode", "throw"),
    ("read_overflow_mode_leaf", "throw"),
    ("result_overflow_mode", "throw"),
    ("set_overflow_mode", "throw"),
    ("skip_unavailable_shards", "0"),
    ("sort_overflow_mode", "throw"),
    ("timeout_overflow_mode", "throw"),
    ("timeout_overflow_mode_leaf", "throw"),
    ("transfer_overflow_mode", "throw"),
];

/// A statement with a secret stays out of `system.query_log`, unless the caller wants it there. ClickHouse hides the
/// secrets it knows, such as the password of a user, but not every other text or parameter.
const NOT_LOGGED: (&str, &str) = ("log_queries", "0");

/// Names the HTTP port reads as something other than a setting.
const NOT_SETTINGS: [&str; 18] = [
    "buffer_size",
    "client_protocol_version",
    "close_session",
    "compress",
    "database",
    "decompress",
    "default_format",
    "password",
    "query",
    "query_id",
    "quota_key",
    "role",
    "session_check",
    "session_id",
    "session_timeout",
    "stacktrace",
    "user",
    "wait_end_of_query",
];

/// Settings of ClickHouse 26.3 that somebody could think of as the name of a parameter. Its client sends a parameter of
/// such a name in a way that its server cannot read. The newer versions tested do not mind.
const NOT_PARAMETERS: [&str; 9] =
    ["compatibility", "dialect", "extremes", "final", "limit", "offset", "priority", "readonly", "workload"];

#[cfg_attr(test, derive(Debug))]
pub(crate) struct Statement {
    pub id: String,
    pub sql: String,
    /// In the text form ClickHouse expects for each parameter's declared type.
    pub params: BTreeMap<String, String>,
    pub settings: BTreeMap<String, String>,
    pub timeout: Duration,
    pub reads: bool,
    /// Neither the statement nor its answer may show up anywhere.
    pub secret: bool,
    /// Where the data of an `INSERT ... FORMAT x` starts in `sql`: right after the format's name.
    pub data: Option<usize>,
    /// The rows after `VALUES` hold more than plain values, such as a function call or a subquery.
    pub computes_values: bool,
    pub on_cluster: bool,
}

impl Statement {
    /// The error says what is wrong with the statement.
    pub fn new(query: &Query, reads: bool) -> Result<Self, String> {
        if query.sql.contains('\0') {
            return Err("the statement holds a NUL byte".into());
        }
        // `clickhouse-client` reads a comment such as `{ serverError 60 }` as a test's expected
        // error, and then reports that failure as success. No comment with a brace is sent.
        let mut sql = query.sql.clone();
        for comment in scan(&query.sql).comments.into_iter().rev() {
            if query.sql[comment.clone()].contains('{') {
                sql.replace_range(comment, " ");
            }
        }
        let scan = scan(&sql);
        scan.check()?;
        if scan.data.is_some_and(|at| sql[at..].starts_with(';')) {
            return Err("there is a `;` between the format and its data; remove it".into());
        }

        let mut params = BTreeMap::new();
        for (name, value) in &query.params {
            if NOT_PARAMETERS.contains(&name.as_str()) {
                return Err(format!(
                    "the parameter `{name}` has the name of a setting, which ClickHouse 26.3 cannot read; rename it"
                ));
            }
            params.insert(name.clone(), scan.encode(name, value)?);
        }
        let mut settings = query.settings.clone();
        for (name, value) in &settings {
            let plain = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.');
            if !plain || name.starts_with("param_") || NOT_SETTINGS.contains(&name.as_str()) {
                return Err(format!("`{name}` is not a ClickHouse setting"));
            }
            if value.contains('\0') {
                return Err(format!("the value of setting `{name}` holds a NUL byte"));
            }
        }
        for (name, value) in EVERY_ROW {
            settings.entry(name.into()).or_insert_with(|| value.into());
        }
        if query.secret {
            settings.entry(NOT_LOGGED.0.into()).or_insert_with(|| NOT_LOGGED.1.into());
        }
        if reads {
            settings.extend(READ_SETTINGS.map(|(name, value)| (name.into(), value.into())));
            // It changes nothing, and answers for the mode it runs in: read-only, nobody may do more than read.
            if matches!(&scan.tokens[..], [check, grant, ..] if check.is("CHECK") && grant.is("GRANT")) {
                settings.remove("readonly");
            }
            // Ends the query if this process dies and nobody is left to cancel it. A timeout that
            // means "never" is more than the server takes.
            if let Ok(limit) = u32::try_from(query.timeout.as_secs().saturating_add(5)) {
                settings.entry("max_execution_time".into()).or_insert_with(|| limit.to_string());
            }
        }
        let (data, computes_values, on_cluster) = (scan.data, scan.computes_values(), scan.on_cluster());
        let (timeout, secret) = (query.timeout, query.secret);
        Ok(Self { id: new_id(), params, settings, timeout, reads, secret, data, computes_values, on_cluster, sql })
    }

    /// Cancels another statement of the same user, and answers with a row that names it. Allowed
    /// under `readonly = 2`.
    pub fn kill(id: &str) -> Self {
        Self {
            id: new_id(),
            sql: format!("KILL QUERY WHERE query_id = {} ASYNC", keephouse_core::sql::literal(id)),
            params: BTreeMap::new(),
            settings: BTreeMap::new(),
            timeout: Duration::from_secs(10),
            reads: true,
            secret: false,
            data: None,
            computes_values: false,
            on_cluster: false,
        }
    }
}

fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Token<'a> {
    Word(&'a str),
    Quoted,
    Symbol(char),
}

impl Token<'_> {
    fn is(&self, word: &str) -> bool {
        matches!(self, Token::Word(w) if w.eq_ignore_ascii_case(word))
    }
}

#[derive(Debug, Default)]
struct Scan<'a> {
    tokens: Vec<Token<'a>>,
    comments: Vec<Range<usize>>,
    data: Option<usize>,
}

/// Just enough of ClickHouse's lexer to tell SQL from strings, comments and data.
fn scan(sql: &str) -> Scan<'_> {
    let mut scan = Scan::default();
    let mut at = 0;
    while let Some(first) = sql[at..].chars().next() {
        let rest = &sql[at..];
        if first.is_whitespace() {
            at += first.len_utf8();
        } else if let Some(len) = comment_len(rest) {
            scan.comments.push(at..at + len);
            at += len;
        } else {
            let (token, len) = token(rest, first);
            scan.tokens.push(token);
            at += len;
            if scan.at_data() {
                scan.data = Some(at);
                break;
            }
        }
    }
    scan
}

fn comment_len(rest: &str) -> Option<usize> {
    if ["--", "//", "# ", "#!"].iter().any(|start| rest.starts_with(start)) {
        return Some(rest.find('\n').unwrap_or(rest.len()));
    }
    if !rest.starts_with("/*") {
        return None;
    }
    let bytes = rest.as_bytes();
    let (mut depth, mut at) = (1, 2);
    while depth > 0 && at < bytes.len() {
        match &bytes[at..] {
            [b'/', b'*', ..] => (depth, at) = (depth + 1, at + 2),
            [b'*', b'/', ..] => (depth, at) = (depth - 1, at + 2),
            _ => at += 1,
        }
    }
    Some(at)
}

fn token(rest: &str, first: char) -> (Token<'_>, usize) {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '$';
    match first {
        '\'' | '"' | '`' => (Token::Quoted, quoted_len(rest.as_bytes())),
        '‘' => (Token::Quoted, rest.find('’').map_or(rest.len(), |at| at + '’'.len_utf8())),
        '“' => (Token::Quoted, rest.find('”').map_or(rest.len(), |at| at + '”'.len_utf8())),
        c if word(c) => {
            if let Some(len) = heredoc_len(rest) {
                return (Token::Quoted, len);
            }
            let len = rest.find(|c| !word(c)).unwrap_or(rest.len());
            (Token::Word(&rest[..len]), len)
        }
        c => (Token::Symbol(c), c.len_utf8()),
    }
}

fn quoted_len(rest: &[u8]) -> usize {
    let quote = rest[0];
    let mut at = 1;
    while at < rest.len() {
        match rest[at] {
            b'\\' => at += 2,
            b if b == quote && rest.get(at + 1) == Some(&quote) => at += 2,
            b if b == quote => return at + 1,
            _ => at += 1,
        }
    }
    rest.len()
}

fn heredoc_len(rest: &str) -> Option<usize> {
    let name = rest.strip_prefix('$')?.split_once('$')?.0;
    if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return None;
    }
    let tag = &rest[..name.len() + 2];
    Some(tag.len() + rest[tag.len()..].find(tag)? + tag.len())
}

/// Whether every value is written out, as a literal or a parameter.
fn are_plain(mut values: &[Token]) -> bool {
    while let [token, rest @ ..] = values {
        values = rest;
        match token {
            // `{name:Type}`. In a map, `{'key': value}`, the key is not a word.
            Token::Symbol('{') if matches!(rest, [Token::Word(name), Token::Symbol(':'), ..] if !is_literal(name)) => {
                let end = rest.iter().position(|t| *t == Token::Symbol('}')).unwrap_or(rest.len());
                values = &rest[end..];
            }
            Token::Word(word) if !is_literal(word) => return false,
            _ => {}
        }
    }
    true
}

fn is_literal(word: &str) -> bool {
    word.starts_with(|c: char| c.is_ascii_digit())
        || ["NULL", "TRUE", "FALSE", "INF", "NAN"].iter().any(|literal| literal.eq_ignore_ascii_case(word))
}

impl Scan<'_> {
    /// `INSERT INTO t FORMAT CSV`: the rest is data. After `VALUES` it is still SQL.
    fn at_data(&self) -> bool {
        let [first, .., format, Token::Word(name)] = self.tokens[..] else { return false };
        let reads_input = || self.tokens.windows(2).any(|w| w[0].is("input") && w[1] == Token::Symbol('('));
        first.is("INSERT")
            && format.is("FORMAT")
            && !["VALUES", "SELECT", "WITH", "FORMAT", "SETTINGS", "FROM"].iter().any(|w| w.eq_ignore_ascii_case(name))
            && (!self.tokens.iter().any(|t| t.is("SELECT")) || reads_input())
    }

    fn computes_values(&self) -> bool {
        if !self.tokens.first().is_some_and(|t| t.is("INSERT")) {
            return false;
        }
        let mut depth = 0;
        for (at, pair) in self.tokens.windows(2).enumerate() {
            let (before, token) = (&pair[0], &pair[1]);
            // The table may be called `values`.
            let is_name = *before == Token::Symbol('.') || ["INSERT", "INTO", "TABLE"].iter().any(|w| before.is(w));
            match token {
                Token::Symbol('(') => depth += 1,
                Token::Symbol(')') => depth -= 1,
                _ if depth > 0 || is_name => {}
                _ if token.is("SELECT") || token.is("WITH") => return false,
                _ if token.is("VALUES") => return !are_plain(&self.tokens[at + 2..]),
                _ => {}
            }
        }
        false
    }

    /// A join such as `ON cluster IN (...)` looks the same. A statement that starts like these has no `ON CLUSTER`.
    fn on_cluster(&self) -> bool {
        let reads = |first: &Token| ["SELECT", "WITH", "INSERT", "EXPLAIN"].iter().any(|word| first.is(word));
        let name = |token: &Token| matches!(token, Token::Word(_) | Token::Quoted | Token::Symbol('{'));
        !self.tokens.first().is_some_and(reads)
            && self.tokens.windows(3).any(|w| w[0].is("ON") && w[1].is("CLUSTER") && name(&w[2]))
    }

    fn check(&self) -> Result<(), String> {
        let end = Token::Symbol(';');
        let Some(last) = self.tokens.iter().rposition(|t| *t != end) else {
            return Err("there is no statement to run".into());
        };
        if self.tokens[..last].contains(&end) {
            return Err("this is more than one statement; run them one at a time".into());
        }
        let file = |w: &[Token]| {
            (w[0].is("INTO") && w[1].is("OUTFILE") || w[0].is("FROM") && w[1].is("INFILE")) && w[2] == Token::Quoted
        };
        if self.tokens.windows(3).any(file) {
            return Err(
                "INTO OUTFILE and FROM INFILE use files next to the client, which may be another machine".into()
            );
        }
        Ok(())
    }

    /// ClickHouse reads a parameter as escaped text, except that identifiers, arrays, tuples and
    /// maps are taken as they are.
    fn encode(&self, name: &str, value: &str) -> Result<String, String> {
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(format!("`{name}` is not a usable parameter name"));
        }
        let (mut plain, mut escaped) = (false, false);
        for window in self.tokens.windows(4) {
            if let [Token::Symbol('{'), Token::Word(n), Token::Symbol(':'), Token::Word(kind)] = window
                && *n == name
            {
                let as_is = ["Identifier", "Array", "Tuple", "Map"].contains(kind);
                plain |= as_is;
                escaped |= !as_is;
            }
        }
        let text = value
            .replace('\\', "\\\\")
            .replace('\t', "\\t")
            .replace('\n', "\\n")
            .replace('\r', "\\r")
            .replace('\0', "\\0");
        if !plain || text == value {
            return Ok(text);
        }
        if escaped {
            return Err(format!(
                "parameter `{name}` is used both as text and as an identifier or array; use two parameters"
            ));
        }
        if value.contains('\0') {
            return Err(format!("the value of parameter `{name}` holds a NUL byte"));
        }
        Ok(value.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(sql: &str) -> Result<Statement, String> {
        Statement::new(&Query::new(sql), true)
    }

    #[test]
    fn a_semicolon_only_splits_outside_strings_and_comments() {
        for sql in [
            "SELECT 1",
            "SELECT 1 ; ; -- done; really",
            "SELECT ';', \";\", `;`, 'it''s;', 'a\\';'",
            "SELECT 1 /* ; /* ; */ ; */ + 1",
            "SELECT 1 # ; 2\n+ 1 // ; 3",
            "SELECT $q$ ; ' $q$, $$;$$",
            // Not a string: its name holds a space.
            "SELECT $x y$ ' $x y$ ; DROP TABLE t -- '",
            "SELECT ‘;’, “it's;”",
            "SELECT 'é\\é;'",
            "INSERT INTO t VALUES (1, 'a;b'), (2, ';');",
            "INSERT INTO t FORMAT CSV\n1;2\n3;'4",
        ] {
            assert!(read(sql).is_ok(), "{sql}");
        }
        for sql in [
            "SELECT 1; SELECT 2",
            "INSERT INTO t VALUES (1); DROP TABLE t",
            "SELECT 'a\\\\'; DROP TABLE t",
            "SELECT 1 -- x\n; DROP TABLE t",
            "SELECT 1 /* x */; DROP TABLE t /* */",
            "SELECT $a$b$a$; DROP TABLE t -- $a$",
            "INSERT INTO t SELECT format FROM u; DROP TABLE t",
            "INSERT INTO format SELECT 1; DROP TABLE t",
            "INSERT INTO t FORMAT Values (1); DROP TABLE t",
            "SELECT $x y$; DROP TABLE t -- $x y$",
        ] {
            assert!(read(sql).unwrap_err().contains("more than one statement"), "{sql}");
        }
        for sql in ["", " ; ", "-- only a comment", "/* never closed"] {
            assert!(read(sql).unwrap_err().contains("no statement"), "{sql}");
        }
    }

    #[test]
    fn what_only_a_client_understands_is_kept_from_it() {
        assert_eq!(read("SELECT 1 -- { serverError 60 }\n+ 1").unwrap().sql, "SELECT 1  \n+ 1");
        assert_eq!(read("SELECT 1 /* step 3 */").unwrap().sql, "SELECT 1 /* step 3 */");
        assert_eq!(read("SELECT '-- { error 1 }'").unwrap().sql, "SELECT '-- { error 1 }'");
        assert!(read("SELECT 1 INTO OUTFILE '/etc/passwd'").is_err());
        assert!(read("INSERT INTO t FROM INFILE 'x' FORMAT CSV").is_err());
        assert!(read("INSERT INTO outfile VALUES (1)").is_ok());
        assert!(read("SELECT '\0'").is_err());
    }

    #[test]
    fn inline_data_is_found() {
        let sql = "INSERT INTO t (a) SETTINGS x = 1 FORMAT JSONEachRow {\"a\": 1}";
        assert_eq!(&sql[read(sql).unwrap().data.unwrap()..], " {\"a\": 1}");
        let sql = "INSERT INTO t SELECT a, format FROM input('a String') FORMAT TSV\n1 -- {x}";
        assert_eq!(&sql[read(sql).unwrap().data.unwrap()..], "\n1 -- {x}");
        assert_eq!(read("INSERT INTO t VALUES (1)").unwrap().data, None);
        assert_eq!(read("SELECT 1 FORMAT Null").unwrap().data, None);
        assert!(read("INSERT INTO t FORMAT CSV;\n1").unwrap_err().contains("remove it"));
        assert!(read("INSERT INTO t FORMAT CSV ;1").is_ok());
    }

    #[test]
    fn plain_values_are_told_from_computed_ones() {
        for sql in [
            "INSERT INTO t VALUES (1, -2.5e-3, 0x1F, 'now()', NULL, true, nan, -inf), ([1, 2], ('a', {'k': 1}), 1 + 1)",
            "INSERT INTO t (now, values) SETTINGS async_insert = 1 VALUES ({a:Array(LowCardinality(String))}, {b:UInt8});",
            "INSERT INTO db.values FORMAT Values (1) -- now()",
            "INSERT INTO FUNCTION file('x') VALUES (1)",
            "INSERT INTO t SELECT now()",
            "INSERT INTO t WITH now() AS x SELECT * FROM values('a DateTime', (x))",
            "INSERT INTO t FORMAT CSV now()",
            "SELECT * FROM values('a DateTime', (now()))",
        ] {
            assert!(!read(sql).unwrap().computes_values, "{sql}");
        }
        for sql in [
            "INSERT INTO t VALUES (now())",
            "INSERT INTO t (a, b) VALUES (1, 2), (3, lower('X'))",
            "INSERT INTO t VALUES ((SELECT 1))",
            "INSERT INTO t VALUES (CURRENT_USER)",
            "INSERT INTO t VALUES (DEFAULT)",
            "INSERT INTO t VALUES ({'k': now()}), ({1: now()})",
            "INSERT INTO t VALUES ({a:String}, now())",
            "INSERT INTO TABLE values VALUES (now())",
            "INSERT INTO FUNCTION remote('h', (SELECT 1)) SETTINGS x = 1 FORMAT VALUES (now())",
        ] {
            assert!(read(sql).unwrap().computes_values, "{sql}");
        }
    }

    #[test]
    fn a_statement_for_all_hosts_is_recognised() {
        let on_cluster = |sql: &str| read(sql).unwrap().on_cluster;
        for sql in [
            "CREATE USER u ON CLUSTER main IDENTIFIED BY 'x'",
            "create user u identified by 'x' on\n/* all */ cluster '{cluster}'",
            "GRANT SELECT ON *.* TO u ON CLUSTER `main`",
            "CREATE TABLE t ON CLUSTER {c:Identifier} (a UInt8) ENGINE = Memory",
            "KILL QUERY ON CLUSTER main WHERE query = 'x'",
        ] {
            assert!(on_cluster(sql), "{sql}");
        }
        for sql in [
            "CREATE USER u IDENTIFIED BY ' ON CLUSTER main ' -- ON CLUSTER main",
            "CREATE VIEW v AS SELECT * FROM a JOIN b ON cluster = b.cluster JOIN c ON cluster.x = c.x",
            "GRANT SELECT ON cluster.* TO u",
            "SELECT * FROM a JOIN b ON cluster IN ('x')",
            "INSERT INTO t SELECT * FROM a JOIN b ON cluster AND c",
        ] {
            assert!(!on_cluster(sql), "{sql}");
        }
    }

    #[test]
    fn a_parameter_is_encoded_for_its_declared_type() {
        let encode = |sql: &str, value: &str| {
            Statement::new(&Query::new(sql).param("p", value), true).map(|s| s.params["p"].clone())
        };
        let nasty = "a\\b\tc\nd";
        assert_eq!(encode("SELECT {p:String}", nasty).unwrap(), "a\\\\b\\tc\\nd");
        assert_eq!(encode("SELECT { p : LowCardinality(String) }", nasty).unwrap(), "a\\\\b\\tc\\nd");
        for kind in ["Identifier", "Array(String)", "Tuple(String)", "Map(String, String)"] {
            assert_eq!(encode(&format!("SELECT {{p:{kind}}}"), nasty).unwrap(), nasty);
        }
        assert_eq!(encode("SELECT {p:String} FROM {p:Identifier}", "plain").unwrap(), "plain");
        assert!(encode("SELECT {p:String} FROM {p:Identifier}", nasty).is_err());
        assert!(encode("SELECT {p:Identifier}", "\0").is_err());
        assert_eq!(encode("SELECT '{p:Identifier}', {p:String}", "a\tb").unwrap(), "a\\tb");
        assert!(Statement::new(&Query::new("SELECT 1").param("a=1&b", "x"), true).is_err());
        let named_like_a_setting = Query::new("SELECT {limit:UInt64}").param("limit", 60);
        assert!(Statement::new(&named_like_a_setting, true).unwrap_err().contains("has the name of a setting"));
    }

    #[test]
    fn a_read_is_always_read_only() {
        let query = Query::new("SELECT 1").setting("readonly", 0).with_timeout(Duration::from_secs(7));
        let statement = Statement::new(&query, true).unwrap();
        assert_eq!(statement.settings["readonly"], "2");
        assert_eq!(statement.settings["max_execution_time"], "12");
        let query = Query::new("SELECT 1").with_timeout(Duration::MAX);
        assert!(!Statement::new(&query, true).unwrap().settings.contains_key("max_execution_time"));
        let query = Query::new("SELECT 1").setting("max_execution_time", 3);
        assert_eq!(Statement::new(&query, true).unwrap().settings["max_execution_time"], "3");
        assert!(!Statement::new(&query, false).unwrap().settings.contains_key("readonly"));
        for (sql, is_free) in [
            ("check grant DROP TABLE ON a.b", true),
            ("CHECK /* which */ GRANT SELECT ON *.*", true),
            ("CHECK TABLE t", false),
            ("SELECT 'CHECK GRANT'", false),
        ] {
            let settings = Statement::new(&Query::new(sql), true).unwrap().settings;
            assert_eq!(!settings.contains_key("readonly"), is_free, "{sql}");
        }
    }

    #[test]
    fn every_row_is_asked_for_unless_the_caller_wants_fewer() {
        for reads in [true, false] {
            let settings = Statement::new(&Query::new("SELECT 1").setting("limit", 3), reads).unwrap().settings;
            assert_eq!((settings["limit"].as_str(), settings["read_overflow_mode"].as_str()), ("3", "throw"));
        }
    }

    #[test]
    fn a_name_that_is_not_a_setting_is_refused() {
        for name in ["database", "session_id", "session_timeout", "stacktrace", "param_x", "", "a b", "a&b", "x'"] {
            let query = Query::new("SELECT 1").setting(name, "x");
            assert!(Statement::new(&query, false).unwrap_err().contains("is not a ClickHouse setting"), "{name}");
        }
        assert!(Statement::new(&Query::new("SELECT 1").setting("SQL_x", "\0"), false).is_err());
    }
}
