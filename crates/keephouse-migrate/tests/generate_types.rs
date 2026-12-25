//! `migrate make` sees no difference where ClickHouse only has its own spelling. A few big tables hold
//! every type, default, codec and TTL of the corpus.
#![allow(clippy::unwrap_used)]

#[path = "generate/corpus.rs"]
mod corpus;
#[path = "generate/place.rs"]
mod place;

use corpus::{BASE, NEWER, TYPES, VALUES};
use keephouse_migrate::generate::{Answers, Schema};
use place::{Place, run, schema, tables};
use serde_json::{Value, json};

const BASE_COLUMNS: [(&str, &str); 8] = [
    ("id", "UInt64"),
    ("s", "String"),
    ("n", "Int64"),
    ("d", "Date"),
    ("dt", "DateTime"),
    ("a", "Array(UInt8)"),
    ("m", "Map(String, String)"),
    ("ns", "Nullable(String)"),
];

/// A column of the corpus: its name, type, key in the JSON and value.
type Spelled = (String, &'static str, &'static str, &'static str);

fn columns() -> Vec<Spelled> {
    let version = run("SELECT version()");
    let mut parts = version.split('.').map(|p| p.parse::<u32>().unwrap());
    let version = (parts.next().unwrap(), parts.next().unwrap());
    let newer = NEWER.iter().filter(|(since, _)| version >= *since).map(|(_, kind)| kind);
    let plain = TYPES.iter().chain(newer).enumerate().map(|(i, kind)| (format!("c{i}"), *kind, "", ""));
    plain
        .chain(VALUES.iter().enumerate().map(|(i, (kind, key, value))| (format!("v{i}"), *kind, *key, *value)))
        .collect()
}

/// The columns of one table. The server takes long to drop many at once.
const MANY: usize = 30;

fn table(name: usize, more: impl Iterator<Item = Value>) -> Value {
    let base = BASE_COLUMNS.iter().map(|(name, kind)| json!({"name": name, "type": kind}));
    let columns: Vec<Value> = base.chain(more).collect();
    json!({"name": format!("t{name}"), "engine": "MergeTree", "order_by": ["id"], "columns": columns})
}

fn declared(columns: &[Spelled], with_all: bool) -> Schema {
    let column = |(name, kind, key, value): &Spelled| {
        let mut column = json!({"name": name, "type": kind});
        if !key.is_empty() {
            column[key] = json!(value);
        }
        column
    };
    let part =
        |part: &[Spelled]| -> Vec<Value> { if with_all { part.iter().map(column).collect() } else { Vec::new() } };
    let tables = columns.chunks(MANY).enumerate().map(|(i, c)| table(i, part(c).into_iter()));
    schema(&json!(tables.collect::<Vec<_>>()), &json!([]))
}

fn sql((name, kind, key, value): &Spelled) -> String {
    match *key {
        "" => format!("{name} {kind}"),
        "codec" => format!("{name} {kind} CODEC({value})"),
        _ => format!("{name} {kind} {} {value}", key.to_uppercase()),
    }
}

/// What the server makes of the corpus without keephouse.
fn plainly(database: &str, columns: &[Spelled]) -> Vec<String> {
    run(&format!("DROP DATABASE IF EXISTS {database}; CREATE DATABASE {database};"));
    for (i, columns) in columns.chunks(MANY).enumerate() {
        let columns: Vec<String> = columns.iter().map(sql).collect();
        run(&format!("CREATE TABLE {database}.t{i} ({BASE}, {}) ENGINE = MergeTree ORDER BY id;", columns.join(", ")));
    }
    tables(database)
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_new_table_is_what_the_schema_says() {
    let place = Place::new("fresh").await;
    let columns = columns();
    let expected = plainly("fresh_plain", &columns);
    place.step(&declared(&columns, true), &Answers::default()).await;
    place.apply().await;
    assert_eq!(place.live(), expected);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn columns_are_added_and_dropped_as_the_schema_says() {
    let place = Place::new("added").await;
    let columns = columns();
    let expected = plainly("added_plain", &columns);
    place.step(&declared(&columns, false), &Answers::default()).await;
    place.apply().await;
    let first = place.live();
    let text = place.step(&declared(&columns, true), &Answers::default()).await;
    assert!(text.contains("ADD COLUMN `c0` UInt8,"), "{text}");
    place.apply().await;
    // ClickHouse 26.3 cannot store the values of a default that is this word, so a file has the function.
    let word = "DEFAULT CURRENT_TIMESTAMP,";
    assert!(expected.iter().any(|table| table.contains(word)), "{expected:?}");
    let expected: Vec<String> = expected.iter().map(|table| table.replace(word, "DEFAULT now(),")).collect();
    assert_eq!(place.live(), expected);

    // The other way, by the `down` part and by a schema without them.
    place.revert("0002_change_t0_and_more").await;
    assert_eq!(place.live(), first);
    place.apply().await;
    place.step(&declared(&columns, false), &Answers::default()).await;
    place.apply().await;
    assert_eq!(place.live(), first);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_spelling_of_a_file_makes_no_difference() {
    let place = Place::new("spelled").await;
    let columns = columns();
    let mut file = String::new();
    for (i, columns) in columns.chunks(MANY).enumerate() {
        // An ALTER of ClickHouse 26.3 does not take `String NULL`.
        let (in_create, in_alter): (Vec<_>, Vec<_>) = columns.iter().partition(|(_, kind, ..)| kind.ends_with(" NULL"));
        let in_create: String = in_create.into_iter().map(|c| format!(", {}", sql(c))).collect();
        let in_alter: Vec<String> = in_alter.into_iter().map(|c| format!("ADD COLUMN {}", sql(c))).collect();
        file += &format!("CREATE TABLE t{i} ({BASE}{in_create}) ENGINE MergeTree() ORDER BY (id);\n");
        file += &format!("ALTER TABLE t{i} {};\n", in_alter.join(", "));
    }
    place.write("0001_t.sql", &file);
    let draft = place.make(&declared(&columns, true), &Answers::default()).await.unwrap();
    assert_eq!((draft.steps, draft.questions), (vec![], vec![]));

    // The same schema in the server's words, from another place than keephouse reads.
    plainly("spelled_plain", &columns);
    let rows =
        run("SELECT toJSONString(groupArray([table, name, type, default_kind, default_expression, compression_codec]))
         FROM (SELECT * FROM system.columns WHERE database = 'spelled_plain' ORDER BY table, position)
         WHERE name NOT IN ('id', 's', 'n', 'd', 'dt', 'a', 'm', 'ns')");
    let rows: Vec<[String; 6]> = serde_json::from_str(&rows).unwrap();
    let mut spelled = 0;
    let server = rows.iter().map(|[table, name, kind, word, value, codec]| {
        let mut column = json!({"name": name, "type": kind});
        if !word.is_empty() {
            column[word.to_lowercase()] = json!(value);
        }
        if let Some(codec) = codec.strip_prefix("CODEC(").and_then(|c| c.strip_suffix(')')) {
            column["codec"] = json!(codec);
        }
        if let Some((_, own, key, text)) = columns.iter().find(|(n, ..)| n == name) {
            if *key == "ttl" {
                column["ttl"] = json!(text);
            }
            spelled += usize::from(own != kind || !key.is_empty() && column[key] != json!(text));
        }
        (table, column)
    });
    let server: Vec<_> = server.collect();
    let count = columns.chunks(MANY).count();
    let part = |i: usize| server.iter().filter(move |(t, _)| **t == format!("t{i}")).map(|(_, c)| c.clone());
    let in_its_words: Vec<Value> = (0..count).map(|i| table(i, part(i))).collect();
    let draft = place.make(&schema(&json!(in_its_words), &json!([])), &Answers::default()).await.unwrap();
    assert_eq!((draft.steps, draft.questions), (vec![], vec![]));
    assert!(spelled > 100, "only {spelled} of the texts are spelled in another way by the server");
}
