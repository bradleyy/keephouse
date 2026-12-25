//! Marks every statement as one of keephouse, and keeps the profile of the user out of what it asks.

use async_trait::async_trait;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Node, Result};

/// With other values in the profile of the user, some questions of this crate fail, and the errors do not say
/// that a setting is the reason. 25.8 knows all of these too: a server refuses a setting that it does not know.
const FOR_QUESTIONS: [(&str, &str); 5] = [
    ("enable_global_with_statement", "1"),
    ("join_algorithm", "hash"),
    ("output_format_json_map_as_array_of_tuples", "0"),
    ("transform_null_in", "0"),
    // It can be set to keep answers about system tables too, and an old one must not decide anything.
    ("use_query_cache", "0"),
];

/// The same connection, with a `log_comment` on what goes through it. Without one, whoever reads the
/// query log to find changes that were made by hand would find these.
pub(crate) struct Ours<'a>(pub &'a dyn Sql);

fn marked(query: &Query) -> Query {
    let mut query = query.clone();
    query.settings.entry("log_comment".into()).or_insert_with(|| "keephouse:schema".into());
    query
}

#[async_trait]
impl Sql for Ours<'_> {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        let mut query = marked(query);
        for (name, value) in FOR_QUESTIONS {
            query.settings.entry(name.into()).or_insert_with(|| value.into());
        }
        self.0.query(node, &query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.0.execute(node, &marked(query)).await
    }
}
