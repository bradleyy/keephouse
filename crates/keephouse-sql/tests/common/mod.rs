//! The scripts in `tests/corpus`, shared by the test programs.

#[allow(dead_code, reason = "each test program compiles its own copy of this module")]
pub mod server;

use std::path::{Path, PathBuf};

#[allow(dead_code, reason = "each test program compiles its own copy of this module")]
pub const SCRIPTS: [&str; 7] = ["access", "alter", "create", "data", "drop", "other", "system"];

pub fn script(name: &str) -> String {
    let path: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/corpus").join(format!("{name}.sql"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// Whether a server knows the statement at `start`, also with `ON CLUSTER`. A `-- since 26.8` or
/// `-- until 26.8` comment right above the statement says so.
#[allow(dead_code, reason = "each test program compiles its own copy of this module")]
pub fn is_known(script: &str, start: usize, server: &str) -> bool {
    let above = script[..start].lines().last().unwrap_or_default();
    let bound = |word: &str| above.strip_prefix(word).map(parse_version);
    bound("-- since ").is_none_or(|first| first <= parse_version(server))
        && bound("-- until ").is_none_or(|last| parse_version(server) <= last)
}

/// INSERTs that take rows from the script if `FORMAT` follows. Each has a name that looks like a
/// keyword, or a clause that does not hold the query it seems to hold.
#[allow(dead_code, reason = "each test program compiles its own copy of this module")]
pub const BEFORE_ROWS: [&str; 37] = [
    "INSERT INTO mail SELECT * FROM input('a Int8') AS as",
    "INSERT INTO mail (from, to)",
    "INSERT INTO mail (from)",
    "INSERT INTO mail (to, with, select,)",
    "INSERT INTO mail (from.a, select.*)",
    "INSERT INTO select",
    "INSERT INTO shop.where (a)",
    "INSERT INTO by",
    "INSERT INTO returning",
    "INSERT INTO mail RETURNING (SELECT count() FROM mail)",
    "INSERT INTO mail (from) RETURNING (SELECT 1) SETTINGS async_insert = 0",
    "INSERT INTO mail SETTINGS select = 'a', order = 'a'",
    "INSERT INTO FUNCTION file('x') PARTITION BY from",
    "INSERT INTO FUNCTION file('x') PARTITION BY select",
    "INSERT INTO FUNCTION file('x') PARTITION BY values",
    "INSERT INTO FUNCTION file('x') PARTITION BY format",
    "INSERT INTO FUNCTION file('x') PARTITION BY a + format",
    "INSERT INTO FUNCTION file('x') PARTITION BY a * from",
    "INSERT INTO FUNCTION file('x') PARTITION BY a.select",
    "INSERT INTO FUNCTION file('x') PARTITION BY a AND b",
    "INSERT INTO FUNCTION file('x') PARTITION BY a AS select",
    "INSERT INTO FUNCTION file('x') PARTITION BY 1 (from, to)",
    "INSERT INTO FUNCTION file('x') PARTITION BY (SELECT 1) SETTINGS async_insert = 0",
    "INSERT INTO FUNCTION file('x') PARTITION BY a RETURNING (SELECT 1)",
    "WITH 1 AS select INSERT INTO mail",
    "WITH 1 AS insert INSERT INTO mail",
    "WITH 1 AS q, 2 AS from INSERT INTO mail (from)",
    "EXPLAIN INSERT INTO mail (from)",
    "EXPLAIN PLAN actions = 1, header = 1 INSERT INTO mail (from)",
    "INSERT INTO mail SELECT a FROM `input`('a String')",
    "INSERT INTO mail SELECT a FROM input('a String') AS by",
    "INSERT INTO mail SELECT a FROM input('a String') AS limit",
    "INSERT INTO mail SELECT a FROM input('a String') WHERE a = format",
    "INSERT INTO mail SELECT a FROM input('a String') WHERE a * format",
    "INSERT INTO mail FROM input('a String') SELECT *",
    "INSERT INTO mail SELECT i.* FROM (SELECT * FROM input('a String')) AS i",
    "INSERT INTO mail (a) SELECT * FROM remote('x', input('a String'))",
];

#[allow(dead_code, reason = "each test program compiles its own copy of this module")]
pub fn parse_version(text: &str) -> (u32, u32) {
    let (major, minor) = text.split_once('.').expect("a version such as 26.8");
    (major.parse().expect("a number"), minor.parse().expect("a number"))
}
