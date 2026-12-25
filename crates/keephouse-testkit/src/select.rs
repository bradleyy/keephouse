//! Reads the simulated system tables with a small part of SELECT: plain columns, `count()`, `sum`,
//! `max`, a WHERE of comparisons, ORDER BY and LIMIT. Anything beyond that is refused by name, so
//! that a statement is never half understood.

use std::cmp::Ordering;

use keephouse_core::sql::Rows;
use serde_json::Value;

/// Why the reader cannot answer. The simulator then reports the statement as unregistered. It never
/// quotes a value, because parameters are filled in by now and may be secret.
pub(crate) type Unsupported = String;

#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// A bare word; may be a keyword.
    Word(String),
    /// A name in backticks or double quotes; never a keyword.
    Name(String),
    Text(String),
    Number(String),
    Symbol(String),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Expr {
    Column(String),
    Literal(Value),
    Call(String, Vec<Expr>),
}

#[derive(Debug, Clone)]
enum Condition {
    And(Box<Condition>, Box<Condition>),
    Or(Box<Condition>, Box<Condition>),
    Not(Box<Condition>),
    Compare(Expr, String, Expr),
    In(Expr, Vec<Expr>),
    Like(Expr, String),
    Truthy(Expr),
}

#[derive(Debug)]
pub(crate) struct Select {
    items: Vec<(Expr, String)>,
    /// `database.table`
    pub from: Option<String>,
    filter: Option<Condition>,
    order: Vec<(String, bool)>,
    pub limit: Option<usize>,
}

struct Parser {
    tokens: Vec<Token>,
    at: usize,
}

const KEYWORDS: [&str; 13] =
    ["SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "IN", "LIKE", "ORDER", "BY", "LIMIT", "AS", "DESC"];

impl Select {
    pub fn parse(sql: &str) -> Result<Self, Unsupported> {
        let mut p = Parser { tokens: tokens(sql)?, at: 0 };
        p.keyword("SELECT")?;
        let mut items = Vec::new();
        loop {
            let start = p.at;
            let expr = p.expr()?;
            let written = p.tokens[start..p.at].iter().map(Token::to_string).collect::<String>();
            items.push((expr, if p.takes("AS") { p.name()? } else { written }));
            if !p.symbol(",") {
                break;
            }
        }
        let from = if p.takes("FROM") {
            let database = p.name()?;
            Some(if p.symbol(".") { format!("{database}.{}", p.name()?) } else { format!("default.{database}") })
        } else {
            None
        };
        let filter = if p.takes("WHERE") { Some(p.any_of()?) } else { None };
        let mut order = Vec::new();
        if p.takes("ORDER") {
            p.keyword("BY")?;
            loop {
                let column = p.name()?;
                order.push((column, p.takes("DESC")));
                if !p.symbol(",") {
                    break;
                }
            }
        }
        let limit = if p.takes("LIMIT") {
            match p.next() {
                Some(Token::Number(n)) => Some(n.parse().map_err(|_| "this LIMIT")?),
                _ => return Err("LIMIT without a number".into()),
            }
        } else {
            None
        };
        match p.next() {
            None => Ok(Self { items, from, filter, order, limit }),
            Some(extra) => Err(format!("{} and what follows", extra.shown())),
        }
    }

    /// Whether the filter names the values of `column`, as `system.zookeeper` demands for `path`.
    pub fn pins(&self, column: &str) -> bool {
        fn pins(condition: &Condition, column: &str) -> bool {
            match condition {
                Condition::And(a, b) => pins(a, column) || pins(b, column),
                Condition::Compare(Expr::Column(name), op, Expr::Literal(_)) => name == column && op == "=",
                Condition::In(Expr::Column(name), _) => name == column,
                _ => false,
            }
        }
        self.filter.as_ref().is_some_and(|filter| pins(filter, column))
    }

    /// The expressions of a statement such as `SELECT sleep(3)`, which reads no table.
    pub fn without_table(&self) -> impl Iterator<Item = &Expr> {
        self.items.iter().filter(|_| self.from.is_none()).map(|(expr, _)| expr)
    }

    /// Run over `table`. `call` answers functions that do not depend on a row, such as `version()`.
    pub fn run(&self, table: Rows, call: &dyn Fn(&str, &[Expr]) -> Option<Value>) -> Result<Rows, Unsupported> {
        let row_value = |expr: &Expr, row: &[Value]| -> Result<Value, Unsupported> {
            match expr {
                Expr::Literal(value) => Ok(value.clone()),
                Expr::Call(name, args) => call(name, args).ok_or_else(|| format!("the function {name}")),
                Expr::Column(name) => {
                    let i = table.columns.iter().position(|c| c == name).ok_or_else(|| {
                        format!("the column `{name}`; the simulator models: {}", table.columns.join(", "))
                    })?;
                    Ok(row[i].clone())
                }
            }
        };
        // Look every name up once, so that a wrong one is an error even when no row is left.
        let blank = vec![Value::Null; table.columns.len()];
        if self.items.iter().any(|(e, _)| *e == Expr::Column("*".into())) {
            return Err("`*`; name the columns".into());
        }
        for (expr, _) in &self.items {
            match expr {
                Expr::Call(_, args) if is_aggregate(expr) => {
                    args.iter().try_for_each(|arg| row_value(arg, &blank).map(drop))?;
                }
                _ => drop(row_value(expr, &blank)?),
            }
        }
        for name in self.filter.iter().flat_map(Condition::columns) {
            row_value(&Expr::Column(name), &blank)?;
        }
        let columns: Vec<String> = self.items.iter().map(|(_, alias)| alias.clone()).collect();

        let mut rows: Vec<&Vec<Value>> = Vec::new();
        for row in &table.rows {
            let keep = match &self.filter {
                Some(filter) => filter.holds(&|expr| row_value(expr, row))?,
                None => true,
            };
            if keep {
                rows.push(row);
            }
        }
        if self.items.iter().any(|(e, _)| is_aggregate(e)) {
            let row = self.items.iter().map(|(e, _)| aggregate(e, &rows, row_value)).collect::<Result<_, _>>()?;
            return Ok(Rows { columns, rows: vec![row] });
        }
        let mut keys = Vec::new();
        for (name, descending) in &self.order {
            let aliased = self.items.iter().find(|(_, alias)| alias == name).map(|(e, _)| e.clone());
            keys.push((aliased.unwrap_or_else(|| Expr::Column(name.clone())), *descending));
        }
        for (key, descending) in keys.iter().rev() {
            row_value(key, &blank)?;
            let mut sorted = Vec::new();
            for row in rows {
                sorted.push((row_value(key, row)?, row));
            }
            let mut mixed = None;
            sorted.sort_by(|(a, _), (b, _)| {
                let order = compare(a, b).unwrap_or_else(|e| {
                    mixed = Some(e);
                    Ordering::Equal
                });
                if *descending { order.reverse() } else { order }
            });
            if let Some(mixed) = mixed {
                return Err(mixed);
            }
            rows = sorted.into_iter().map(|(_, row)| row).collect();
        }
        rows.truncate(self.limit.unwrap_or(usize::MAX));
        let rows = rows
            .into_iter()
            .map(|row| self.items.iter().map(|(e, _)| row_value(e, row)).collect::<Result<_, _>>())
            .collect::<Result<_, _>>()?;
        Ok(Rows { columns, rows })
    }
}

fn is_aggregate(expr: &Expr) -> bool {
    matches!(expr, Expr::Call(name, _) if matches!(name.as_str(), "count" | "sum" | "max"))
}

fn aggregate(
    expr: &Expr,
    rows: &[&Vec<Value>],
    value: impl Fn(&Expr, &[Value]) -> Result<Value, Unsupported>,
) -> Result<Value, Unsupported> {
    let Expr::Call(name, args) = expr else {
        return Err("a column or a value next to an aggregate".into());
    };
    match (name.as_str(), args.as_slice()) {
        ("count", []) => Ok(rows.len().into()),
        ("sum" | "max", [arg]) => {
            let mut numbers = Vec::new();
            for row in rows {
                let v = value(arg, row)?;
                numbers.push(v.as_u64().ok_or_else(|| format!("{name} over {}", kind_of(&v)))?);
            }
            Ok(if name == "sum" { numbers.iter().sum::<u64>() } else { numbers.into_iter().max().unwrap_or(0) }.into())
        }
        _ => Err(format!("{name} with {} arguments", args.len())),
    }
}

impl Condition {
    fn holds(&self, value: &dyn Fn(&Expr) -> Result<Value, Unsupported>) -> Result<bool, Unsupported> {
        Ok(match self {
            // Both sides are always looked at, so an unsupported one cannot hide behind the other.
            Self::And(a, b) => a.holds(value)? & b.holds(value)?,
            Self::Or(a, b) => a.holds(value)? | b.holds(value)?,
            Self::Not(a) => !a.holds(value)?,
            Self::Compare(a, op, b) => {
                let order = compare(&value(a)?, &value(b)?)?;
                match op.as_str() {
                    "=" | "==" => order.is_eq(),
                    "!=" | "<>" => order.is_ne(),
                    "<" => order.is_lt(),
                    "<=" => order.is_le(),
                    ">" => order.is_gt(),
                    _ => order.is_ge(),
                }
            }
            Self::In(a, list) => {
                let a = value(a)?;
                let mut found = false;
                for item in list {
                    found |= compare(&a, &value(item)?)?.is_eq();
                }
                found
            }
            Self::Like(a, pattern) => {
                let a = value(a)?;
                let text = a.as_str().ok_or_else(|| format!("LIKE on {}", kind_of(&a)))?;
                crate::respond::matches(&pattern.replace('%', "..."), text)
            }
            Self::Truthy(a) => {
                let a = value(a)?;
                a.as_u64().ok_or_else(|| format!("{} as a condition", kind_of(&a)))? != 0
            }
        })
    }

    fn columns(&self) -> Vec<String> {
        let of = |expr: &Expr| match expr {
            Expr::Column(name) => vec![name.clone()],
            _ => vec![],
        };
        match self {
            Self::And(a, b) | Self::Or(a, b) => [a.columns(), b.columns()].concat(),
            Self::Not(a) => a.columns(),
            Self::Compare(a, _, b) => [of(a), of(b)].concat(),
            Self::In(a, list) => list.iter().fold(of(a), |all, item| [all, of(item)].concat()),
            Self::Like(a, _) | Self::Truthy(a) => of(a),
        }
    }
}

fn compare(a: &Value, b: &Value) -> Result<Ordering, Unsupported> {
    let known = match (a, b) {
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        (Value::Number(x), Value::Number(y)) => x.as_i128().zip(y.as_i128()).map(|(x, y)| x.cmp(&y)),
        _ => None,
    };
    known.ok_or_else(|| format!("comparing {} with {}", kind_of(a), kind_of(b)))
}

fn kind_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Bool(_) => "true or false",
        Value::Number(n) if n.as_i128().is_some() => "an integer",
        Value::Number(_) => "a fraction",
        Value::String(_) => "a text",
        Value::Array(_) | Value::Object(_) => "a list",
    }
}

impl Token {
    fn shown(&self) -> String {
        match self {
            Self::Text(_) => "a text".into(),
            Self::Number(_) => "a number".into(),
            other => format!("`{other}`"),
        }
    }
}

impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Word(s) | Self::Name(s) | Self::Number(s) | Self::Symbol(s) => f.write_str(s),
            Self::Text(s) => f.write_str(&keephouse_core::sql::literal(s)),
        }
    }
}

fn tokens(sql: &str) -> Result<Vec<Token>, Unsupported> {
    let mut out = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(match c {
            c if c.is_whitespace() => continue,
            '\'' => Token::Text(unquote(&mut chars, c)?),
            '`' | '"' => Token::Name(unquote(&mut chars, c)?),
            c if c.is_ascii_digit() || (c == '-' && chars.peek().is_some_and(char::is_ascii_digit)) => {
                let mut number = String::from(c);
                while let Some(c) = chars.next_if(|c| c.is_ascii_digit() || *c == '.') {
                    number.push(c);
                }
                Token::Number(number)
            }
            c if c.is_alphabetic() || c == '_' => {
                let mut word = String::from(c);
                while let Some(c) = chars.next_if(|c| c.is_alphanumeric() || *c == '_') {
                    word.push(c);
                }
                Token::Word(word)
            }
            '<' | '>' | '!' | '=' => {
                let mut symbol = String::from(c);
                symbol.extend(chars.next_if(|c| matches!(c, '=' | '>')));
                Token::Symbol(symbol)
            }
            ',' | '.' | '(' | ')' | '[' | ']' | '*' => Token::Symbol(c.into()),
            other => return Err(format!("`{other}`")),
        });
    }
    Ok(out)
}

/// Undo `keephouse_core::sql::literal` and `ident`.
pub(crate) fn unquote(chars: &mut std::iter::Peekable<std::str::Chars>, quote: char) -> Result<String, Unsupported> {
    let mut out = String::new();
    while let Some(c) = chars.next() {
        match c {
            c if c == quote => return Ok(out),
            '\\' => match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('0') => out.push('\0'),
                Some(c) if !c.is_alphanumeric() => out.push(c),
                other => return Err(format!("the escape \\{}", other.unwrap_or(' '))),
            },
            c => out.push(c),
        }
    }
    Err(format!("a quote {quote} that never closes"))
}

impl Parser {
    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.at).cloned();
        self.at += 1;
        token
    }

    fn takes(&mut self, keyword: &str) -> bool {
        let hit = matches!(self.tokens.get(self.at), Some(Token::Word(w)) if w.eq_ignore_ascii_case(keyword));
        self.at += usize::from(hit);
        hit
    }

    fn keyword(&mut self, keyword: &str) -> Result<(), Unsupported> {
        if self.takes(keyword) { Ok(()) } else { Err(format!("anything but {keyword} here")) }
    }

    fn symbol(&mut self, symbol: &str) -> bool {
        let hit = matches!(self.tokens.get(self.at), Some(Token::Symbol(s)) if s == symbol);
        self.at += usize::from(hit);
        hit
    }

    fn name(&mut self) -> Result<String, Unsupported> {
        match self.next() {
            Some(Token::Name(name)) => Ok(name),
            Some(Token::Word(word)) if !KEYWORDS.contains(&word.to_uppercase().as_str()) => Ok(word),
            Some(other) => Err(format!("{} where a name belongs", other.shown())),
            None => Err("a statement that ends here".into()),
        }
    }

    fn expr(&mut self) -> Result<Expr, Unsupported> {
        match self.tokens.get(self.at).cloned() {
            Some(Token::Text(text)) => {
                self.at += 1;
                Ok(Expr::Literal(text.into()))
            }
            Some(Token::Number(number)) => {
                self.at += 1;
                let value = serde_json::from_str(&number).map_err(|_| "a number written like this")?;
                Ok(Expr::Literal(value))
            }
            Some(Token::Symbol(star)) if star == "*" => {
                self.at += 1;
                Ok(Expr::Column(star))
            }
            Some(Token::Word(word)) if word == "true" || word == "false" => {
                self.at += 1;
                Ok(Expr::Literal((word == "true").into()))
            }
            _ => {
                let name = self.name()?;
                if !self.symbol("(") {
                    return Ok(Expr::Column(name));
                }
                Ok(Expr::Call(name, self.list(")")?))
            }
        }
    }

    /// The rest of a list whose opening bracket is already read.
    fn list(&mut self, close: &str) -> Result<Vec<Expr>, Unsupported> {
        let mut items = Vec::new();
        if self.symbol(close) {
            return Ok(items);
        }
        loop {
            items.push(self.expr()?);
            if self.symbol(close) {
                return Ok(items);
            }
            if !self.symbol(",") {
                return Err("an expression inside brackets".into());
            }
        }
    }

    fn any_of(&mut self) -> Result<Condition, Unsupported> {
        let mut left = self.all_of()?;
        while self.takes("OR") {
            left = Condition::Or(Box::new(left), Box::new(self.all_of()?));
        }
        Ok(left)
    }

    fn all_of(&mut self) -> Result<Condition, Unsupported> {
        let mut left = self.condition()?;
        while self.takes("AND") {
            left = Condition::And(Box::new(left), Box::new(self.condition()?));
        }
        Ok(left)
    }

    fn condition(&mut self) -> Result<Condition, Unsupported> {
        if self.takes("NOT") {
            return Ok(Condition::Not(Box::new(self.condition()?)));
        }
        if self.symbol("(") {
            let inner = self.any_of()?;
            return if self.symbol(")") { Ok(inner) } else { Err("an expression inside brackets".into()) };
        }
        let left = self.expr()?;
        let negated = self.takes("NOT");
        let found = if self.takes("IN") {
            let items = if self.symbol("(") {
                self.list(")")?
            } else if self.symbol("[") {
                self.list("]")?
            } else {
                return Err("IN without a list".into());
            };
            Condition::In(left, items)
        } else if self.takes("LIKE") {
            match self.next() {
                Some(Token::Text(p)) if !p.contains(['_', '\\']) && !p.contains("...") => Condition::Like(left, p),
                _ => return Err("LIKE with this pattern".into()),
            }
        } else if negated {
            return Err("NOT here".into());
        } else if let Some(Token::Symbol(op)) = self.tokens.get(self.at).cloned()
            && matches!(op.as_str(), "=" | "==" | "!=" | "<>" | "<" | "<=" | ">" | ">=")
        {
            self.at += 1;
            Condition::Compare(left, op, self.expr()?)
        } else {
            Condition::Truthy(left)
        };
        Ok(if negated { Condition::Not(Box::new(found)) } else { found })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn run(sql: &str) -> Result<Vec<Vec<Value>>, Unsupported> {
        // What is unknown must be an error also when there is no row to stumble on.
        let columns = ["name", "size", "active"].map(String::from).to_vec();
        let empty = Select::parse(sql)?.run(Rows { columns, rows: vec![] }, &|_, _| None).map(|_| ());
        let table = Rows {
            columns: vec!["name".into(), "size".into(), "active".into()],
            rows: vec![
                vec![json!("b"), json!(10), json!(1)],
                vec![json!("a"), json!(9), json!(0)],
                vec![json!("it's"), json!(18_446_744_073_709_551_615_u64), json!(1)],
            ],
        };
        let result = Select::parse(sql)?.run(table, &|_, _| None).map(|rows| rows.rows);
        assert!(empty.is_ok() || result.is_err(), "{sql}: an error only for an empty table");
        if sql.contains("missing") {
            assert!(empty.is_err(), "{sql}: no error for an empty table");
        }
        result
    }

    #[test]
    fn it_filters_sorts_and_limits() {
        assert_eq!(
            run("SELECT name FROM system.x WHERE size < 11 ORDER BY size").unwrap(),
            [[json!("a")], [json!("b")]]
        );
        assert_eq!(run("SELECT name AS n FROM system.x ORDER BY n DESC LIMIT 1").unwrap(), [[json!("it's")]]);
        assert_eq!(run(r"SELECT size FROM system.x WHERE name = 'it\'s'").unwrap(), [[json!(u64::MAX)]]);
        assert_eq!(run("SELECT name FROM system.x WHERE NOT active").unwrap(), [[json!("a")]]);
        assert_eq!(run("SELECT true AS yes, 1.5 FROM system.x LIMIT 1").unwrap(), [[json!(true), json!(1.5)]]);
        assert_eq!(run("SELECT name FROM system.x WHERE active AND name NOT IN ('b')").unwrap(), [[json!("it's")]]);
        assert_eq!(run("SELECT name FROM system.x WHERE (size = 9 OR size = 10) AND active").unwrap(), [[json!("b")]]);
        assert_eq!(run("SELECT name FROM system.x WHERE name LIKE 'it%'").unwrap(), [[json!("it's")]]);
        assert_eq!(
            run("SELECT count(), max(size) AS m FROM system.x WHERE size < 11").unwrap(),
            [[json!(2), json!(10)]]
        );
    }

    #[test]
    fn what_it_does_not_understand_is_an_error() {
        for sql in [
            "SELECT name FROM system.x GROUP BY name",
            "SELECT name FROM system.x WHERE upper(name) = 'A'",
            "SELECT name FROM system.x WHERE missing = 1",
            "SELECT missing FROM system.x WHERE size = 0",
            "SELECT name FROM system.x ORDER BY missing",
            "SELECT name FROM system.x WHERE name = 1",
            "SELECT name FROM system.x WHERE size >= 0 OR name = 1",
            "SELECT name FROM system.x WHERE size = 0 AND name = 1",
            "SELECT size + 1 FROM system.x",
            "SELECT * FROM system.x",
            "SELECT name, count() FROM system.x",
            "SELECT max(name) FROM system.x",
            "SELECT name FROM system.x SETTINGS max_threads = 1",
            "SELECT name FROM system.x AS x JOIN system.y AS y ON x.a = y.a",
            "SELECT name FROM system.x WHERE name LIKE 'a_'",
            // A value from a parameter may be a secret, so no error repeats it.
            "SELECT name FROM system.x WHERE size = 's3cret'",
            "SELECT name FROM system.x WHERE 's3cret'",
            "SELECT name FROM system.x WHERE name LIKE '_s3cret'",
            "SELECT name FROM system.x WHERE size LIKE 's3cret%'",
            "SELECT name FROM system.x LIMIT 's3cret'",
            "SELECT name FROM system.x WHERE size = 1.2.3",
            "SELECT name FROM system.x LIMIT 1.5",
            "SELECT name FROM system.x 's3cret'",
            "SELECT name FROM 's3cret'",
            "SELECT 's3cret', count() FROM system.x",
            "SELECT sum('s3cret') FROM system.x",
        ] {
            let why = run(sql).unwrap_err();
            assert!(!why.contains("s3cret"), "{sql}: {why}");
        }
    }
}
