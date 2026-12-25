//! What the documentation says, for tests that hold it to that.

/// The statements under a heading of docs/migrations.md, for a user of this name.
pub fn documented_grants(heading: &str, user: &str) -> Vec<String> {
    let text = include_str!("../../../../docs/migrations.md");
    let part = text.split_once(&format!("\n{heading}\n")).unwrap().1;
    let block = part.split_once("```sql\n").unwrap().1.split_once("```").unwrap().0;
    block.lines().map(|line| line.replace("migrator;", user)).collect()
}
