//! The statements that turn one table into another.

use keephouse_core::sql::{ident, literal};
use keephouse_sql::Tokens;

use super::schema::create_table;
use super::shape::{Column, Part, Shape, both, same};
use super::text::{canonical, key};
use crate::action::is_unsteady;
use crate::cost::{Conversion, Scan};

/// One statement of a file, without its `;`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Change {
    pub sql: String,
    /// What the reader has to know before running it.
    pub notes: Vec<String>,
    /// Data is gone afterwards.
    pub destroys: bool,
}

impl Change {
    pub fn new(sql: String) -> Self {
        Self { sql, notes: Vec::new(), destroys: false }
    }

    /// Marks it as one that deletes `what`.
    pub fn deletes(self, what: &str) -> Self {
        Self { destroys: true, ..self.note(format!("This deletes {what}.")) }
    }

    /// Marks it if rows become one that both stay in the table now.
    pub fn merges(self, now: &Shape, goal: &Shape) -> Self {
        if !merges_more(now, goal) {
            return self;
        }
        self.deletes("rows, because those with the same sorting key become one when parts are merged")
    }

    /// Marks it if values or rows go because of a new type or a new TTL.
    pub fn loses(mut self, table: &str, now: &Shape, goal: &Shape) -> Self {
        if !now.holds_rows() {
            return self;
        }
        for (old, new) in now.common(goal).filter(|(old, new)| old.is_stored() && new.is_stored()) {
            let name = ident(&new.name);
            if loses_null(old, new) {
                self.destroys = true;
                let used = new.for_null(goal);
                let which = if used == default_of(&new.kind) { "default of its type" } else { "new default" };
                self = self.note(format!("NULL becomes the {which} in {name}. This counts them:"));
                self = self.note(format!("    SELECT count() FROM {} WHERE {name} IS NULL", ident(table)));
            }
            if !keeps_values(&old.kind, &new.kind) {
                let nullable = old.kind.starts_with("Nullable(") && !new.kind.starts_with("Nullable(");
                let kind = if nullable { format!("Nullable({})", new.kind) } else { new.kind.clone() };
                self.destroys = true;
                self = self
                    .note(format!("{name} may lose values. This says how many, or fails if one does not fit at all:"));
                self = self.note(format!(
                    "    SELECT count() FROM {} WHERE toString(CAST(CAST({name}, {}), {})) != toString({name})",
                    ident(table),
                    literal(&kind),
                    literal(&old.kind)
                ));
            }
            if expires_more(old.ttl.as_ref(), new.ttl.as_ref()) {
                self = self.deletes(&format!("the values of {name} in every row for which the new TTL has run out"));
            }
        }
        if expires_more(now.ttl.as_ref(), goal.ttl.as_ref()) {
            self = self.deletes("every row for which the new TTL has run out");
        }
        self
    }

    /// Marks it as the end of a table in which rows may still wait, on each host by itself. The server tries
    /// to send them, but a shard may be out of reach. A SYSTEM statement in the file would fail on more than
    /// one host: before ClickHouse 26.12, ON CLUSTER looks for its table in the database `default`.
    pub fn strands(self, table: &str) -> Self {
        let name = ident(table);
        let change = self.note(format!(
            "Rows that wait in {name} for a shard out of reach are lost. Stop the inserts into it and send them \
             first, on every host:"
        ));
        Self { destroys: true, ..change.note(format!("    SYSTEM FLUSH DISTRIBUTED {name};")) }
    }

    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.notes.push(note.into());
        self
    }
}

/// How one table becomes another without copying its rows.
#[derive(Debug, Default)]
pub(super) struct Reshape {
    pub first: Vec<Change>,
    /// After the views have stopped reading the columns that go.
    pub last: Vec<Change>,
}

impl Reshape {
    pub fn is_empty(&self) -> bool {
        self.first.is_empty() && self.last.is_empty()
    }
}

/// What no ALTER can change.
pub(super) fn needs_rebuild(now: &Shape, goal: &Shape) -> Option<String> {
    let keys = |shape: &Shape| {
        let read = |key_of: Option<&String>| key_of.map(|k| key(k)).unwrap_or_default();
        let order = read(shape.order_by.as_ref());
        (shape.primary_key.as_ref().map_or_else(|| order.clone(), |k| key(k)), order)
    };
    let ((now_primary, now_order), (goal_primary, goal_order)) = (keys(now), keys(goal));
    // Without a word about it, the primary key may stay shorter than the sorting key.
    let primary_fits = match goal.primary_key {
        Some(_) => now_primary == goal_primary,
        None => goal_order.starts_with(&now_primary),
    };
    let partition = |shape: &Shape| shape.partition_by.as_deref().map(key);
    let moved = matches!((&now.path, &goal.path), (Some(a), Some(b)) if a != b);
    if now.engine.0 != goal.engine.0 || !same(&now.engine.1, &goal.engine.1) || moved {
        let name = |shape: &Shape| format!("{}{}", shape.engine.0, shape.engine.1);
        return Some(format!("the engine changes from {} to {}", name(now), name(goal)));
    }
    if partition(now) != partition(goal) {
        return Some("PARTITION BY changes".into());
    }
    if !primary_fits || !(goal_order.starts_with(&now_order) || now_order.starts_with(&goal_order)) {
        return Some("the sorting key changes".into());
    }
    None
}

impl Shape {
    /// What this table has to be for a copy to begin. Both tables have to store the same columns, so
    /// new ones come before it.
    pub fn before_copy(&self, goal: &Self) -> Self {
        let column = |g: &Column| match self.columns.iter().find(|c| c.name == g.name) {
            Some(there) if there.is_stored() || !g.is_stored() => there.clone(),
            _ => g.clone(),
        };
        let columns = goal.columns.iter().map(column).chain(self.stored_only_here(goal));
        Self { columns: columns.collect(), ..self.clone() }
    }

    /// The other table as a copy makes it. Columns go after it, because one of the old sorting key could
    /// not go before, and the old table keeps the values for a while.
    pub fn after_copy(&self, goal: &Self) -> Self {
        let column = |g: &Column| match self.columns.iter().find(|c| c.name == g.name) {
            Some(there) if there.is_stored() && !g.is_stored() => there.clone(),
            // The copy has to know what NULL becomes.
            Some(there) if loses_null(there, g) => {
                Column { value: Some(("DEFAULT".into(), g.for_null(goal))), ..g.clone() }
            }
            _ => g.clone(),
        };
        let columns = goal.columns.iter().map(column).chain(self.stored_only_here(goal));
        Self { columns: columns.collect(), ..goal.clone() }
    }

    /// The columns that both have, as they are in each.
    fn common<'a>(&'a self, goal: &'a Self) -> impl Iterator<Item = (&'a Column, &'a Column)> {
        goal.columns.iter().filter_map(|g| Some((self.columns.iter().find(|n| n.name == g.name)?, g)))
    }

    /// What a copy computes from the columns of this table that have another type in the new one. The
    /// server has to know how, even if there are no rows.
    pub fn conversions(&self, copied: &Self) -> Vec<String> {
        let of = |(old, new): (&Column, &Column)| {
            let name = ident(&old.name);
            let conversion =
                Conversion { column: old.name.clone(), old: old.kind.clone(), new: new.kind.clone(), default: true };
            let value = match &new.value {
                Some((_, default)) if conversion.loses_null() => {
                    format!("ifNull({name}, CAST(({default}), {}))", literal(conversion.old_without_null()))
                }
                _ => name,
            };
            [format!("CAST({value}, {})", literal(&new.kind)), conversion.wrong()]
        };
        let changed = self.common(copied).filter(|(old, new)| old.is_stored() && !same(&old.kind, &new.kind));
        changed.flat_map(of).collect()
    }

    fn stored_only_here(&self, goal: &Self) -> impl Iterator<Item = Column> {
        let is_gone = |c: &&Column| c.is_stored() && !goal.columns.iter().any(|g| g.name == c.name);
        self.columns.iter().filter(is_gone).cloned()
    }
}

pub(super) fn reshape(table: &str, now: &Shape, goal: &Shape) -> Reshape {
    let mut first = Vec::new();
    let mut alter = |commands: Vec<String>| first.extend(statement(table, commands).map(Change::new));

    // Statements on their own: a definition that goes and one that comes may have the same name.
    let gone = |old: &[Part], new: &[Part], word: &str| -> Vec<String> {
        let stays = |o: &Part| new.iter().any(|n| n.name == o.name && n.is(o));
        old.iter().filter(|o| !stays(o)).map(|o| format!("DROP {word} {}", ident(&o.name))).collect()
    };
    alter(
        [gone(&now.indexes, &goal.indexes, "INDEX"), gone(&now.projections, &goal.projections, "PROJECTION")].concat(),
    );

    let has_values = now.holds_rows();
    // ClickHouse 26.8 forgets a REMOVE when the same ALTER changes the column in another way.
    let (replaced, pairs): (Vec<_>, Vec<_>) = now.common(goal).partition(|(now, goal)| now.is_replaced(goal));
    if let Some(sql) = statement(table, pairs.iter().flat_map(|(n, g)| removals(n, g)).collect()) {
        let notes = pairs.iter().filter_map(|(now, goal)| {
            let name = ident(&now.name);
            match &now.value {
                Some((word, _)) if goal.value.is_none() && word == "ALIAS" => {
                    Some(format!("Rows that are there have no value of {name}. They show the default of its type."))
                }
                // They do so already.
                Some((_, default)) if *default == default_of(&now.kind) => None,
                Some(_) if goal.value.is_none() => {
                    Some(format!("Rows from before {name} was added may show the default of its type."))
                }
                _ => None,
            }
        });
        first.push(Change { notes: notes.filter(|_| has_values).collect(), ..Change::new(sql) });
    }

    let is_new = |c: &&Column| !now.columns.iter().any(|n| n.name == c.name);
    let is_filled = now.engine.0.ends_with("MergeTree");
    let has_moving = |c: &&Column| matches!(&c.value, Some((word, text)) if word != "ALIAS" && word != "EPHEMERAL" && is_unsteady(text));
    let has_none = |c: &&Column| {
        is_new(c) || now.common(goal).any(|(old, new)| new.name == c.name && !old.is_stored() && new.is_stored())
    };
    let filled: Vec<&Column> = goal.columns.iter().filter(has_none).filter(has_moving).collect();
    // No statement stores such a default in old rows of another engine. So it comes after the column, for
    // new rows only.
    let without = |c: &Column| {
        let value = c.value.clone().filter(|_| is_filled || !filled.iter().any(|f| f.name == c.name));
        Column { value, ..c.clone() }.definition()
    };

    let mut last = Vec::new();
    for (old, new) in replaced {
        let name = ident(&old.name);
        let before = now.columns.iter().take_while(|c| c.name != old.name).last();
        let place = before.map_or_else(|| "FIRST".to_owned(), |c| format!("AFTER {}", ident(&c.name)));
        let drop = Change::new(format!("ALTER TABLE {} DROP COLUMN {name}", ident(table)));
        let drop = if has_values && old.is_stored() { drop.deletes(&format!("the values of {name}")) } else { drop };
        let drop = drop.note(format!("Queries that read {name} fail between these two statements."));
        let add = Change::new(format!("ALTER TABLE {} ADD COLUMN {} {place}", ident(table), without(new)));
        // Views may still read values. Nothing reads an ephemeral column.
        if old.is_stored() { &mut last } else { &mut first }.extend([drop, add]);
    }

    let mut main = Change::new(String::new()).loses(table, now, goal);
    let mut commands = added(now, goal, without);
    let mut then: Vec<String> = Vec::new();
    if !is_filled {
        let values = filled.iter().filter_map(|c| Some((ident(&c.name), c.value.as_ref()?)));
        then.extend(values.map(|(name, (word, text))| format!("MODIFY COLUMN {name} {word} {text}")));
    }
    for (old, new) in &pairs {
        commands.extend(modified(old, new, goal));
        main.notes.extend(new_value(old, new).filter(|_| has_values));
        let name = ident(&new.name);
        if loses_null(old, new) {
            let used = new.for_null(goal);
            then.extend(match &new.value {
                None => Some(format!("MODIFY COLUMN {name} REMOVE DEFAULT")),
                Some((word, expression)) if *expression != used => {
                    Some(format!("MODIFY COLUMN {name} {word} {expression}"))
                }
                Some(_) => None,
            });
        }
        // ClickHouse 26.3 takes no codec as long as the column is an alias.
        then.extend(
            new.codec.iter().filter(|_| old.becomes_stored(new)).map(|c| format!("MODIFY COLUMN {name} CODEC{c}")),
        );
    }
    if has_values && !is_filled {
        let is_empty = |c: &&Column| matches!(&c.value, Some((word, _)) if word == "DEFAULT" || word == "MATERIALIZED");
        main.notes.extend(goal.columns.iter().filter(is_new).filter(is_empty).map(|c| {
            format!(
                "Rows that are there show the default of its type in {}: {} does not fill it.",
                ident(&c.name),
                now.engine.0
            )
        }));
    }
    let order = |shape: &Shape| shape.order_by.as_deref().map(key);
    if let Some(new) = goal.order_by.as_ref().filter(|_| order(now) != order(goal)) {
        commands.push(format!("MODIFY ORDER BY {new}"));
        main = main.merges(now, goal);
    }
    match (&now.ttl, &goal.ttl) {
        (Some(_), None) => commands.push("REMOVE TTL".into()),
        (_, Some(ttl)) if !both(now.ttl.as_ref(), goal.ttl.as_ref()) => {
            commands.push(format!("MODIFY TTL {ttl}"));
        }
        _ => {}
    }
    let new_ttl = |old: &Option<String>, new: &Option<String>| new.is_some() && !both(old.as_ref(), new.as_ref());
    let is_applied = new_ttl(&now.ttl, &goal.ttl) || pairs.iter().any(|(old, new)| new_ttl(&old.ttl, &new.ttl));
    let mut sql = statement(table, commands);
    if is_applied && goal.hangs_on_a_ttl() {
        sql = sql.map(|sql| format!("{sql}\nSETTINGS materialize_ttl_after_modify = 0"));
        main = main.note(
            "What has run out goes when ClickHouse merges its part. The setting is there because the server cannot \
             go through the parts right away: a default with a TTL reads another column.",
        );
    }
    first.extend(sql.map(|sql| Change { sql, ..main }));
    let mut alter = |commands: Vec<String>| first.extend(statement(table, commands).map(Change::new));
    alter(then);

    for column in filled.iter().filter(|_| is_filled) {
        let name = ident(&column.name);
        first.push(
            Change::new(format!("ALTER TABLE {} MATERIALIZE COLUMN {name}", ident(table)))
                .note(format!("Until this is done, {name} has another value in old rows each time they are read.")),
        );
    }

    let mut alter = |commands: Vec<String>| first.extend(statement(table, commands).map(Change::new));
    // Settings and comments go to each host by themselves, so they share no statement with the rest.
    let changed = goal.settings.iter().filter(|(name, _)| now.setting(name) != goal.setting(name));
    let changed = changed.map(|(name, value)| format!("{name} = {value}")).collect::<Vec<_>>().join(", ");
    alter(if changed.is_empty() { Vec::new() } else { vec![format!("MODIFY SETTING {changed}")] });
    let gone: Vec<&str> =
        now.settings.keys().filter(|name| !goal.settings.contains_key(*name)).map(String::as_str).collect();
    alter(if gone.is_empty() { Vec::new() } else { vec![format!("RESET SETTING {}", gone.join(", "))] });
    if now.comment != goal.comment {
        alter(vec![format!("MODIFY COMMENT {}", goal.comment.as_deref().unwrap_or("''"))]);
    }

    let built = |old: &[Part], new: &[Part], word: &str| -> Vec<(String, String)> {
        let there = |n: &Part| old.iter().any(|o| n.name == o.name && n.is(o));
        let add = |n: &Part| (format!("ADD {}", definition(word, n)), format!("MATERIALIZE {word} {}", ident(&n.name)));
        new.iter().filter(|n| !there(n)).map(add).collect()
    };
    let parts = [built(&now.indexes, &goal.indexes, "INDEX"), built(&now.projections, &goal.projections, "PROJECTION")];
    let (add, cover): (Vec<_>, Vec<_>) = parts.concat().into_iter().unzip();
    if let Some(sql) = statement(table, add) {
        let mut change = Change::new(sql).note("New rows only. To cover the rows that are there already, add:");
        change.notes.extend(cover.iter().map(|command| format!("    ALTER TABLE {} {command};", ident(table))));
        first.push(change);
    }

    let stays = |c: &&Column| goal.columns.iter().any(|g| g.name == c.name);
    let gone = users_first(now.columns.iter().filter(|c| !stays(c)).collect());
    let commands = gone.iter().map(|c| format!("DROP COLUMN {}", ident(&c.name))).collect();
    let stored: Vec<String> = gone.iter().filter(|c| has_values && c.is_stored()).map(|c| ident(&c.name)).collect();
    last.extend(statement(table, commands).map(|sql| {
        let change = Change::new(sql);
        if stored.is_empty() { change } else { change.deletes(&format!("the values of {}", stored.join(", "))) }
    }));
    Reshape { first, last }
}

/// The server drops a column only after those whose expressions use it.
fn users_first(mut columns: Vec<&Column>) -> Vec<&Column> {
    let mut sorted = Vec::new();
    while !columns.is_empty() {
        let is_free = |c: &&Column| !columns.iter().any(|user| user.name != c.name && user.uses(&c.name));
        let next = columns.iter().position(is_free).unwrap_or(0);
        sorted.push(columns.remove(next));
    }
    sorted
}

/// Rows that both stay in the table now may become one in the other.
fn merges_more(now: &Shape, goal: &Shape) -> bool {
    let order = |shape: &Shape| shape.order_by.as_deref().map(key).unwrap_or_default();
    let keeps_all = |shape: &Shape| matches!(shape.engine.0.as_str(), "MergeTree" | "ReplicatedMergeTree");
    let goal_order = order(goal);
    !keeps_all(goal) && (keeps_all(now) || order(now).iter().any(|key| !goal_order.contains(key)))
}

fn statement(table: &str, commands: Vec<String>) -> Option<String> {
    let table = ident(table);
    match commands.as_slice() {
        [] => None,
        [one] => Some(format!("ALTER TABLE {table} {one}")),
        _ => Some(format!("ALTER TABLE {table}\n    {}", commands.join(",\n    "))),
    }
}

fn added(now: &Shape, goal: &Shape, definition: impl Fn(&Column) -> String) -> Vec<String> {
    let mut there: Vec<&str> = now.columns.iter().map(|c| c.name.as_str()).collect();
    let mut commands = Vec::new();
    let mut before: Option<&str> = None;
    for column in &goal.columns {
        if !there.contains(&column.name.as_str()) {
            let (index, place) = match before {
                None => (0, " FIRST".to_owned()),
                Some(name) if there.last() == Some(&name) => (there.len(), String::new()),
                Some(name) => {
                    let index = there.iter().position(|t| *t == name).map_or(there.len(), |i| i + 1);
                    (index, format!(" AFTER {}", ident(name)))
                }
            };
            there.insert(index, &column.name);
            commands.push(format!("ADD COLUMN {}{place}", definition(column)));
        }
        before = Some(&column.name);
    }
    commands
}

/// The properties that go. The default comes first, because a new type may not fit it.
fn removals(now: &Column, goal: &Column) -> Vec<String> {
    let gone = [
        (now.value.as_ref().map(|(word, _)| word.as_str()), goal.value.is_some()),
        (now.comment.as_ref().map(|_| "COMMENT"), goal.comment.is_some()),
        (now.codec.as_ref().map(|_| "CODEC"), goal.codec.is_some()),
        (now.ttl.as_ref().map(|_| "TTL"), goal.ttl.is_some()),
    ];
    let gone = gone.into_iter().filter(|(_, stays)| !stays).filter_map(|(word, _)| word);
    gone.map(|word| format!("MODIFY COLUMN {} REMOVE {word}", ident(&now.name))).collect()
}

fn modified(now: &Column, goal: &Column, table: &Shape) -> Option<String> {
    let mut text = String::new();
    let new_type = !same(&now.kind, &goal.kind);
    if new_type {
        text.push_str(&format!(" {}", goal.kind));
    }
    match &goal.value {
        // The next statement has the real default.
        value if loses_null(now, goal) && !value.iter().any(|(_, e)| *e == goal.for_null(table)) => {
            text.push_str(&format!(" DEFAULT {}", goal.for_null(table)));
        }
        Some((word, expression)) if new_type || !now.has_value_of(goal) => {
            text.push_str(&format!(" {word} {expression}"));
        }
        _ => {}
    }
    let codec = goal.codec.as_ref().filter(|_| !now.becomes_stored(goal)).cloned();
    for (word, old, new) in
        [("COMMENT", &now.comment, &goal.comment), ("CODEC", &now.codec, &codec), ("TTL", &now.ttl, &goal.ttl)]
    {
        if let Some(new) = new.as_ref().filter(|_| !both(old.as_ref(), new.as_ref())) {
            let space = if word == "CODEC" { "" } else { " " };
            text.push_str(&format!(" {word}{space}{new}"));
        }
    }
    (!text.is_empty()).then(|| format!("MODIFY COLUMN {}{text}", ident(&goal.name)))
}

/// What another expression for the value means for the rows that are there.
fn new_value(now: &Column, goal: &Column) -> Option<String> {
    let name = ident(&goal.name);
    let (word, _) = goal.value.as_ref().filter(|_| !now.has_value_of(goal))?;
    match word.as_str() {
        "DEFAULT" | "MATERIALIZED" if now.becomes_stored(goal) => {
            Some(format!("Rows that are there have no value of {name}. They show what the new expression gives."))
        }
        "DEFAULT" => Some(format!("Rows from before {name} was added may show the new default.")),
        "MATERIALIZED" => Some(format!("Old rows keep their values of {name}.")),
        _ => None,
    }
}

/// How the server spells the default of a type in an expression.
fn default_of(kind: &str) -> String {
    format!("defaultValueOfTypeName({})", literal(kind))
}

impl Column {
    fn uses(&self, name: &str) -> bool {
        self.value.iter().map(|(_, expression)| expression).chain(&self.ttl).any(|text| Scan::new(text).mentions(name))
    }

    /// What NULL becomes when this column cannot hold it. The server takes a default that reads other
    /// columns, and then neither its mutation nor any query of the table finds them. One that moves
    /// differs between replicas, and between a row and its copy.
    fn for_null(&self, table: &Shape) -> String {
        match &self.value {
            Some((_, text)) if !table.is_read_by(text) && !is_unsteady(text) => text.clone(),
            _ => default_of(&self.kind),
        }
    }

    /// Only a new column can take its place. For a stored one that becomes an alias, MODIFY COLUMN would
    /// leave the values in the parts, and on 26.3 every later mutation of such a part fails. From and to
    /// EPHEMERAL there is no ALTER at all.
    fn is_replaced(&self, goal: &Self) -> bool {
        let ephemeral = |c: &Self| c.value.as_ref().is_some_and(|(word, _)| word == "EPHEMERAL");
        self.is_stored() && !goal.is_stored() || ephemeral(self) != ephemeral(goal)
    }

    /// An alias that gets a default. It is no alias any more only after a statement of its own.
    fn becomes_stored(&self, goal: &Self) -> bool {
        !self.is_stored() && goal.is_stored() && goal.value.is_some()
    }

    fn has_value_of(&self, goal: &Self) -> bool {
        match (&self.value, &goal.value) {
            (Some((a, x)), Some((b, y))) => a == b && same(x, y),
            (None, None) => true,
            _ => false,
        }
    }

    fn is_stored(&self) -> bool {
        !self.value.as_ref().is_some_and(|(word, _)| word == "ALIAS" || word == "EPHEMERAL")
    }

    fn definition(&self) -> String {
        let mut text = format!("{} {}", ident(&self.name), self.kind);
        if let Some((word, expression)) = &self.value {
            text.push_str(format!(" {word} {expression}").trim_end());
        }
        text.extend(self.comment.iter().map(|comment| format!(" COMMENT {comment}")));
        text.extend(self.codec.iter().map(|codec| format!(" CODEC{codec}")));
        text.extend(self.ttl.iter().map(|ttl| format!(" TTL {ttl}")));
        text
    }
}

impl Shape {
    fn is_read_by(&self, expression: &str) -> bool {
        let expression = Scan::new(expression);
        self.columns.iter().any(|c| expression.mentions(&c.name))
    }

    /// A new TTL starts a mutation that applies it to the parts that are there. It computes the default of
    /// each column with a TTL, but reads the columns for that only if rows can go too. Without them it fails
    /// again and again: on 26.3 and 26.8 always, on 26.12 when a value has run out.
    fn hangs_on_a_ttl(&self) -> bool {
        let reads = |c: &Column| c.ttl.is_some() && c.value.iter().any(|(_, text)| self.is_read_by(text));
        deletions(self.ttl.as_ref()).is_empty() && self.columns.iter().any(reads)
    }

    /// `false` if it only shows or passes on the rows of others.
    pub fn holds_rows(&self) -> bool {
        !["Distributed", "Merge", "Null"].contains(&self.engine.0.as_str())
    }

    /// Its rows wait on the host that got them until they are with a shard.
    pub fn sends(&self) -> bool {
        self.engine.0 == "Distributed"
    }

    /// There are values now for which the other one has no place.
    pub fn loses_columns(&self, goal: &Self) -> bool {
        let stays = |c: &Column| goal.columns.iter().any(|g| g.name == c.name && g.is_stored());
        self.columns.iter().any(|c| c.is_stored() && !stays(c))
    }

    /// `false` if rows may go or become one when parts are merged.
    pub fn keeps_rows(&self) -> bool {
        matches!(self.engine.0.as_str(), "MergeTree" | "ReplicatedMergeTree") && self.ttl.is_none()
    }

    /// A rebuild can bring the rows over.
    pub fn is_copied_to(&self, goal: &Self) -> bool {
        [self, goal].iter().all(|shape| shape.engine.0.ends_with("MergeTree"))
    }

    /// The CREATE TABLE for this shape, with the path in Keeper or without.
    pub fn create(&self, name: &str, with_path: bool) -> String {
        let columns = self.columns.iter().map(Column::definition);
        let indexes = self.indexes.iter().map(|i| definition("INDEX", i));
        let projections = self.projections.iter().map(|p| definition("PROJECTION", p));
        let (engine, arguments) = &self.engine;
        let arguments = match self.path.as_ref().filter(|_| with_path) {
            None => arguments.clone(),
            Some(path) if arguments.is_empty() => format!("({path})"),
            Some(path) => arguments.replacen('(', &format!("({path}, "), 1),
        };
        let settings: Vec<String> = self.settings.iter().map(|(name, value)| format!("{name} = {value}")).collect();
        let clauses = [
            ("PARTITION BY", self.partition_by.clone()),
            ("PRIMARY KEY", self.primary_key.clone()),
            ("ORDER BY", self.order_by.clone()),
            ("TTL", self.ttl.clone()),
            ("SETTINGS", Some(settings.join(", ")).filter(|s| !s.is_empty())),
            ("COMMENT", self.comment.clone()),
        ];
        let parts = columns.chain(indexes).chain(projections).collect();
        create_table(name, parts, &format!("{engine}{arguments}"), &clauses)
    }
}

fn definition(word: &str, part: &Part) -> String {
    format!("{word} {} {} {}", ident(&part.name), part.expression, part.kind).trim_end().to_owned()
}

fn loses_null(now: &Column, goal: &Column) -> bool {
    let takes_null = |kind: &str| kind.starts_with("Nullable(") || kind.starts_with("LowCardinality(Nullable(");
    takes_null(&now.kind) && !takes_null(&goal.kind)
}

/// The parts of a TTL that delete, word by word. To move rows to another disk or to compress them again does not.
fn deletions(ttl: Option<&String>) -> Vec<Vec<String>> {
    let words = Tokens::of(ttl.map_or("", String::as_str));
    let keeps = |i: usize| ["TO DISK", "TO VOLUME", "RECOMPRESS CODEC"].iter().any(|word| words.at(i, word));
    let parts = words.list(0..words.len()).into_iter();
    let deletes = parts.filter(|part| words.find(part.start, |i| i >= part.end || keeps(i)) >= part.end);
    deletes.map(|part| part.map(|i| words.text(i).to_owned()).collect()).collect()
}

/// The new TTL deletes something that the old one leaves for longer, or for ever.
fn expires_more(now: Option<&String>, goal: Option<&String>) -> bool {
    // `day + toIntervalDay(30)` leaves what `day + toIntervalDay(7)` did.
    let leaves = |old: &[String], new: &[String]| {
        old.len() == new.len()
            && (0..new.len()).all(|i| {
                let is_longer = i > 2
                    && new[i - 1] == "("
                    && new[i - 2].starts_with("toInterval")
                    && new[i - 3] == "+"
                    && matches!((old[i].parse::<u64>(), new[i].parse::<u64>()), (Ok(old), Ok(new)) if new >= old);
                old[i] == new[i] || is_longer
            })
    };
    let there = deletions(now);
    deletions(goal).iter().any(|new| !there.iter().any(|old| leaves(old, new)))
}

/// Every value of the first type is there in the second one too.
fn keeps_values(from: &str, to: &str) -> bool {
    let (from, to) = (inside(from), inside(to));
    let (old, new) = (Tokens::of(from), Tokens::of(to));
    let arguments = |words: &Tokens<'_>| -> Vec<String> {
        words.list(2..words.len().max(3) - 1).into_iter().map(|a| canonical(words.slice(a))).collect()
    };
    // Whether there is a sign, and the bits for the number itself.
    let whole = |name: &str| -> Option<(bool, u16)> {
        let bits = |digits: &str| digits.parse::<u16>().ok();
        match name.strip_prefix("UInt") {
            Some(digits) => Some((false, bits(digits)?)),
            None => Some((true, bits(name.strip_prefix("Int")?)? - 1)),
        }
    };
    let decimal = |words: &Tokens<'_>| -> Option<(u16, u16)> {
        let parts = arguments(words);
        Some((parts.first()?.parse().ok()?, parts.get(1)?.parse().ok()?))
    };
    match (old.text(0), new.text(0)) {
        _ if same(from, to) => true,
        (_, "String") | ("Float32", "Float64") | ("Date", "Date32") => true,
        ("Enum8" | "Enum16", "Enum8" | "Enum16") => {
            let known = arguments(&new);
            arguments(&old).iter().all(|value| known.contains(value))
        }
        ("Decimal", "Decimal") => match (decimal(&old), decimal(&new)) {
            (Some((digits, scale)), Some((more, finer))) => finer >= scale && more - finer >= digits - scale,
            _ => false,
        },
        // Another time zone shows the same moment.
        ("DateTime", "DateTime") => true,
        (a, b) => match (whole(a), whole(b)) {
            (Some((signed, bits)), Some((sign, room))) => room >= bits && (sign || !signed),
            _ => false,
        },
    }
}

/// The type without LowCardinality and Nullable.
fn inside(kind: &str) -> &str {
    let inner = ["LowCardinality(", "Nullable("].iter().find_map(|w| kind.strip_prefix(w)?.strip_suffix(')'));
    inner.map_or(kind, inside)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(columns: &str, rest: &str) -> Shape {
        Shape::read(&format!("CREATE TABLE db.t ({columns}) ENGINE = {rest} SETTINGS index_granularity = 8192"))
            .unwrap()
    }

    fn sql(now: &Shape, goal: &Shape) -> Vec<String> {
        let Reshape { first, last } = reshape("t", now, goal);
        first.into_iter().chain(last).map(|c| c.sql).collect()
    }

    #[test]
    fn new_columns_end_up_in_their_place() {
        let table = |columns: &str| shape(columns, "MergeTree ORDER BY a");
        let now = table("`a` UInt8, `b` UInt8, `c` UInt8");
        for (goal, commands) in [
            ("`x` UInt8, `a` UInt8, `b` UInt8, `c` UInt8", "ADD COLUMN `x` UInt8 FIRST"),
            ("`a` UInt8, `x` UInt8, `b` UInt8, `c` UInt8", "ADD COLUMN `x` UInt8 AFTER `a`"),
            ("`a` UInt8, `b` UInt8, `c` UInt8, `x` UInt8", "ADD COLUMN `x` UInt8"),
            (
                "`a` UInt8, `x` UInt8, `y` UInt8, `b` UInt8, `c` UInt8, `z` UInt8",
                "\n    ADD COLUMN `x` UInt8 AFTER `a`,\n    ADD COLUMN `y` UInt8 AFTER `x`,\n    ADD COLUMN `z` UInt8",
            ),
        ] {
            let found = sql(&now, &table(goal));
            assert_eq!(
                found.iter().map(|s| s.replacen("ALTER TABLE `t`", "", 1)).collect::<Vec<_>>(),
                [if commands.starts_with('\n') { commands.to_owned() } else { format!(" {commands}") }]
            );
        }
        // The order of columns alone is no difference: it only shows in SELECT *.
        assert_eq!(sql(&now, &table("`c` UInt8, `a` UInt8, `b` UInt8")), Vec::<String>::new());
    }

    #[test]
    fn what_goes_goes_first_and_columns_last() {
        let now = shape(
            "`a` UInt8, `b` UInt8 DEFAULT 1 COMMENT 'b', `gone` UInt8, `seen` UInt8 ALIAS a, INDEX i b TYPE minmax GRANULARITY 1",
            "MergeTree ORDER BY a TTL toDate(a) + toIntervalDay(1)",
        );
        let goal = shape("`a` UInt8, `b` UInt16, INDEX i a TYPE minmax GRANULARITY 1", "MergeTree ORDER BY a");
        assert_eq!(
            sql(&now, &goal),
            [
                "ALTER TABLE `t` DROP INDEX `i`",
                "ALTER TABLE `t`\n    MODIFY COLUMN `b` REMOVE DEFAULT,\n    MODIFY COLUMN `b` REMOVE COMMENT",
                "ALTER TABLE `t`\n    MODIFY COLUMN `b` UInt16,\n    REMOVE TTL",
                "ALTER TABLE `t` ADD INDEX `i` a TYPE minmax GRANULARITY 1",
                "ALTER TABLE `t`\n    DROP COLUMN `gone`,\n    DROP COLUMN `seen`",
            ]
        );
        let last = reshape("t", &now, &goal).last.remove(0);
        assert!(last.destroys);
        // An alias has no values that could be lost.
        assert_eq!(last.notes, ["This deletes the values of `gone`."]);

        let table = |columns: &str| shape(columns, "MergeTree ORDER BY a");
        let now = table("`a` UInt8, `b` UInt8, `c` Date DEFAULT b, `d` UInt8 DEFAULT 1, `e` UInt8 ALIAS d TTL c + 1");
        assert_eq!(
            sql(&now, &table("`a` UInt8")),
            ["ALTER TABLE `t`\n    DROP COLUMN `e`,\n    DROP COLUMN `c`,\n    DROP COLUMN `b`,\n    DROP COLUMN `d`"]
        );

        let now = shape("`a` UInt8, `b` UInt8 DEFAULT 1 CODEC(LZ4), `c` UInt8", "MergeTree ORDER BY a");
        let goal = shape("`a` UInt8, `b` UInt8 ALIAS a, `c` UInt16", "MergeTree ORDER BY a");
        assert_eq!(
            sql(&now, &goal),
            [
                "ALTER TABLE `t` MODIFY COLUMN `c` UInt16",
                "ALTER TABLE `t` DROP COLUMN `b`",
                "ALTER TABLE `t` ADD COLUMN `b` UInt8 ALIAS a AFTER `a`",
            ]
        );
        assert!(reshape("t", &now, &goal).last[0].destroys);

        let wide = |columns: &str| shape(columns, "Distributed('c', 'db', 'l')");
        let last = reshape("t", &wide("`a` UInt8, `b` UInt8"), &wide("`a` UInt8")).last.remove(0);
        assert!(!last.destroys && last.notes.is_empty());
    }

    #[test]
    fn only_what_an_alter_cannot_do_needs_a_rebuild() {
        let table = |rest: &str| shape("`a` UInt8, `b` UInt8", rest);
        let now = table("MergeTree PARTITION BY a PRIMARY KEY a ORDER BY (a, b)");
        for (rest, why) in [
            ("MergeTree PARTITION BY a PRIMARY KEY a ORDER BY (a, b)", None),
            ("MergeTree PARTITION BY (a) PRIMARY KEY tuple(a) ORDER BY (a, b)", None),
            ("MergeTree PARTITION BY a ORDER BY (a, b)", None),
            ("MergeTree PARTITION BY a PRIMARY KEY a ORDER BY (a, b, a + b)", None),
            ("MergeTree PARTITION BY a ORDER BY a", None),
            ("MergeTree PARTITION BY a PRIMARY KEY (a, b) ORDER BY (a, b)", Some("the sorting key changes")),
            ("MergeTree PARTITION BY a ORDER BY (b, a)", Some("the sorting key changes")),
            ("MergeTree ORDER BY (a, b)", Some("PARTITION BY changes")),
            ("MergeTree PARTITION BY b ORDER BY (a, b)", Some("PARTITION BY changes")),
            (
                "ReplacingMergeTree(b) PARTITION BY a ORDER BY (a, b)",
                Some("the engine changes from MergeTree to ReplacingMergeTree(b)"),
            ),
        ] {
            assert_eq!(needs_rebuild(&now, &table(rest)).as_deref(), why, "{rest}");
        }
    }

    #[test]
    fn a_copy_starts_with_the_columns_that_it_ends_with() {
        let now = shape("`a` UInt8, `b` UInt8, `c` UInt8 ALIAS a, `gone` UInt8", "MergeTree ORDER BY a");
        let goal = shape(
            "`a` UInt16, `new` UUID DEFAULT generateUUIDv4(), `b` UInt8 ALIAS a, `c` UInt8",
            "MergeTree ORDER BY c",
        );
        let sqls = |now: &Shape, goal: &Shape| sql(now, goal).join("\n");
        let before = now.before_copy(&goal);
        assert_eq!(
            sqls(&now, &before),
            "ALTER TABLE `t` MODIFY COLUMN `c` REMOVE ALIAS\n\
             ALTER TABLE `t` ADD COLUMN `new` UUID DEFAULT generateUUIDv4() AFTER `a`\n\
             ALTER TABLE `t` MATERIALIZE COLUMN `new`"
        );
        let after = now.after_copy(&goal);
        assert_eq!(
            after,
            shape(
                "`a` UInt16, `new` UUID DEFAULT generateUUIDv4(), `b` UInt8, `c` UInt8, `gone` UInt8",
                "MergeTree ORDER BY c"
            )
        );
        assert_eq!(
            sqls(&after, &goal),
            "ALTER TABLE `t` DROP COLUMN `b`\n\
             ALTER TABLE `t` ADD COLUMN `b` UInt8 ALIAS a AFTER `new`\n\
             ALTER TABLE `t` DROP COLUMN `gone`"
        );
        let names = |shape: &Shape| shape.columns.iter().map(|c| (c.name.clone(), c.is_stored())).collect::<Vec<_>>();
        assert_eq!(names(&before), names(&after));
    }

    #[test]
    fn rows_that_become_one_are_a_loss() {
        let table = |rest: &str| shape("`a` UInt8, `b` UInt8", rest);
        for (now, goal, loses) in [
            ("MergeTree ORDER BY (a, b)", "MergeTree ORDER BY a", false),
            ("MergeTree ORDER BY a", "ReplacingMergeTree ORDER BY a", true),
            ("ReplacingMergeTree ORDER BY a", "MergeTree ORDER BY a", false),
            ("ReplacingMergeTree ORDER BY (a, b)", "ReplacingMergeTree ORDER BY a", true),
            ("ReplacingMergeTree ORDER BY a", "ReplacingMergeTree ORDER BY (a, b)", false),
            ("SummingMergeTree ORDER BY (a, b)", "SummingMergeTree ORDER BY (b, a)", false),
        ] {
            assert_eq!(merges_more(&table(now), &table(goal)), loses, "{now} to {goal}");
        }
    }

    #[test]
    fn a_ttl_that_deletes_more_is_known() {
        let ttl = |text: &str| Some(text.to_owned()).filter(|t| !t.is_empty());
        for (now, goal, more) in [
            ("", "d + toIntervalDay(7)", true),
            ("d + toIntervalDay(7)", "", false),
            ("d + toIntervalDay(7)", "d + toIntervalDay(7)", false),
            ("d + toIntervalDay(7)", "d + toIntervalDay(30)", false),
            ("d + toIntervalDay(30)", "d + toIntervalDay(7)", true),
            // Which of them is longer is for people to say.
            ("d + toIntervalDay(30)", "d + toIntervalYear(1)", true),
            ("d + toIntervalDay(30)", "e + toIntervalDay(30)", true),
            ("d + toIntervalDay(7) WHERE a = 1", "d + toIntervalDay(7) WHERE a = 2", true),
            ("d + toIntervalDay(7), e", "e, d + toIntervalDay(8)", false),
            ("d + toIntervalDay(7)", "d + toIntervalDay(7), d + toIntervalDay(1) TO DISK 'cold'", false),
            ("d + toIntervalDay(7) TO VOLUME 'cold'", "d + toIntervalDay(7)", true),
            ("", "d + toIntervalDay(7) RECOMPRESS CODEC(ZSTD(9))", false),
            // A column may have such a name.
            ("", "recompress + toIntervalDay(7)", true),
        ] {
            assert_eq!(expires_more(ttl(now).as_ref(), ttl(goal).as_ref()), more, "{now} to {goal}");
        }
    }

    #[test]
    fn a_ttl_that_no_mutation_can_apply_is_known() {
        let hangs = |columns: &str, rest: &str| shape(columns, rest).hangs_on_a_ttl();
        let reads = "`d` Date, `s` String DEFAULT toString(d) TTL d + toIntervalDay(1)";
        assert!(hangs(reads, "MergeTree ORDER BY tuple()"));
        assert!(hangs(reads, "MergeTree ORDER BY tuple() TTL d + toIntervalDay(9) TO DISK 'cold'"));
        assert!(!hangs(reads, "MergeTree ORDER BY tuple() TTL d + toIntervalDay(9)"));
        assert!(!hangs("`d` Date, `s` String DEFAULT 'd' TTL d + toIntervalDay(1)", "MergeTree ORDER BY tuple()"));
        assert!(!hangs("`d` Date, `s` String DEFAULT toString(d)", "MergeTree ORDER BY tuple()"));
    }

    #[test]
    fn a_type_that_holds_every_value_needs_no_check() {
        for (from, to, keeps) in [
            ("UInt8", "UInt8", true),
            ("UInt8", "UInt64", true),
            ("UInt8", "Int16", true),
            ("UInt8", "Int8", false),
            ("Int8", "UInt64", false),
            ("Int64", "Int32", false),
            ("Int64", "Nullable(Int128)", true),
            ("Nullable(UInt8)", "UInt8", true),
            ("LowCardinality(Nullable(String))", "String", true),
            ("String", "FixedString(3)", false),
            ("String", "DateTime", false),
            ("DateTime64(3)", "String", true),
            ("DateTime", "DateTime('UTC')", true),
            ("DateTime64(6)", "DateTime64(3)", false),
            ("Date32", "Date", false),
            ("Float64", "Float32", false),
            ("UInt64", "Float64", false),
            ("Decimal(9, 2)", "Decimal(18, 4)", true),
            ("Decimal(9, 2)", "Decimal(18, 1)", false),
            ("Decimal(9, 2)", "Decimal(10, 4)", false),
            ("Enum8('a' = 1)", "Enum16('a' = 1, 'b' = 2)", true),
            ("Enum8('a' = 1, 'b' = 2)", "Enum8('a' = 1)", false),
            ("Enum8('a' = 1)", "Enum8('a' = 2)", false),
            ("Array(UInt8)", "Array(UInt16)", false),
        ] {
            assert_eq!(keeps_values(from, to), keeps, "{from} to {to}");
        }
    }

    #[test]
    fn moving_expressions_are_found() {
        for (expression, moves) in [
            ("now()", true),
            ("toDate(now64(3, 'UTC')) + 1", true),
            ("generateUUIDv7()", true),
            ("rand64() % 7", true),
            ("today() - 1", true),
            ("'now()'", false),
            ("hostName()", true),
            ("nowhere", false),
            ("concat(a, 'x')", false),
        ] {
            assert_eq!(is_unsteady(expression), moves, "{expression}");
        }
    }
}
