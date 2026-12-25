//! Reads `{"url", "database", "files": [sql], "schema"}` and prints what is missing between the files and the schema.
//!
//! This is the same judge as that of `kh migrate make`. It knows nothing of the Python package.

use std::error::Error;
use std::sync::Arc;

use keephouse_migrate::cluster::Target;
use keephouse_migrate::connect::by_address;
use keephouse_migrate::generate::{Answers, Schema};
use keephouse_migrate::{Engine, Options, Set, Source};
use keephouse_server::Credentials;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct Question {
    url: String,
    database: String,
    files: Vec<String>,
    schema: Schema,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let question: Question = serde_json::from_reader(std::io::stdin())?;
    let folder = tempfile::tempdir()?;
    for (number, sql) in question.files.iter().enumerate() {
        // The generator drops only what such files have created.
        let text = format!("-- Written by kh migrate make.\n{sql}\n");
        std::fs::write(folder.path().join(format!("{number:04}_file.sql")), text)?;
    }
    let set = Set::read(&[Source { scope: None, folder: folder.path().to_owned() }])?;
    let credentials = Credentials::new("default", None)?.in_database(&question.database)?;
    let target: Target = by_address(&[question.url], None, None, &credentials)?;
    let engine = Engine::connect(target, Options::default(), Arc::new(|_| ())).await?;
    let draft = engine.make(&set, None, &question.schema, &Answers::default()).await?;
    let steps: Vec<_> = draft.steps.iter().map(|step| &step.sql).collect();
    println!("{}", json!({ "steps": steps, "questions": draft.questions, "notes": draft.notes }));
    Ok(())
}
