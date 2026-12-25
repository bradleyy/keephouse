//! rustango's own migration files, in the folder of the project.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use keephouse_core::{Error, Result};
use rustango::migrate::{discover_migration_dirs, project_root_of};
use serde::Deserialize;
use serde::de::IgnoredAny;

use crate::APP;

/// What a file says, as far as it matters here. The ledger keeps the same text.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Body {
    /// The files of the same app that it runs after.
    #[serde(default)]
    pub parents: Vec<String>,
    /// Files of any app that it runs after, as `app:id`.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// For the file of `dbmigrate adopt`: where the older engine left off.
    pub base: Option<IgnoredAny>,
    /// For the file of `dbmigrate squash`: the files whose place it takes.
    #[serde(default)]
    pub replaces: Vec<String>,
    #[serde(default)]
    pub operations: Vec<Operation>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Operation {
    op: String,
    id: Option<String>,
}

impl Operation {
    fn is_step(&self, id: &str) -> bool {
        self.op == "data_rust" && self.id.as_deref() == Some(id)
    }
}

impl Body {
    /// Whether it runs the data step `id`.
    pub fn runs(&self, id: &str) -> bool {
        self.operations.iter().any(|o| o.is_step(id))
    }

    /// Whether it does so before anything else.
    pub fn begins_with(&self, id: &str) -> bool {
        self.operations.first().is_some_and(|o| o.is_step(id))
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct File {
    #[serde(default)]
    engine: u64,
    #[serde(default)]
    pub app: String,
    #[serde(default)]
    pub id: String,
    #[serde(flatten)]
    pub body: Body,
    #[serde(skip)]
    pub path: PathBuf,
}

/// Every file that `dbmigrate` would read.
#[derive(Debug)]
pub(crate) struct Files(pub Vec<File>);

impl Files {
    /// `folder` is what the program gives to rustango's `migrations_dir`. The apps have theirs beside it.
    ///
    /// `None` if there are none: a program can carry them inside.
    ///
    /// # Errors
    /// When one of them cannot be read.
    pub fn read(folder: &Path) -> Result<Option<Self>> {
        let wrong = |path: &Path, error: &dyn std::fmt::Display| {
            Error::Config(format!("cannot read the rustango migration {}: {error}", path.display()))
        };
        let mut folders = discover_migration_dirs(project_root_of(folder));
        if folders.is_empty() && folder.is_dir() {
            folders.push(folder.to_owned());
        }
        let mut files = Vec::new();
        for folder in &folders {
            for entry in std::fs::read_dir(folder).map_err(|e| wrong(folder, &e))? {
                let path = entry.map_err(|e| wrong(folder, &e))?.path();
                if path.extension().is_none_or(|extension| extension != "json") {
                    continue;
                }
                let text = std::fs::read_to_string(&path).map_err(|e| wrong(&path, &e))?;
                let file: File = serde_json::from_str(&text).map_err(|e| wrong(&path, &e))?;
                // Files of rustango's older engine have no names that anybody could wait for.
                if file.engine == 2 {
                    files.push(File { path, ..file });
                }
            }
        }
        files.sort_by(|a, b| a.path.cmp(&b.path));
        Ok((!files.is_empty()).then_some(Self(files)))
    }

    /// The names of all, also of those that a squash has replaced.
    pub fn tokens(&self) -> BTreeSet<String> {
        let names = |file: &File| {
            let ids: Vec<&String> = std::iter::once(&file.id).chain(&file.body.replaces).collect();
            ids.into_iter().map(|id| APP.token(&file.app, id)).collect::<Vec<_>>()
        };
        self.0.iter().flat_map(names).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_finds_what_dbmigrate_finds() {
        let root = tempfile::tempdir().unwrap();
        let write = |path: &str, text: &str| {
            let path = root.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        let folder = root.path().join("migrations");
        assert!(Files::read(&folder).unwrap().is_none());
        write("clickhouse/0001_a.sql", "");
        write("shop/other/0001.json", "{}");
        write("old/migrations/0001_old.json", r#"{"name": "0001_old", "prev": null, "forward": []}"#);
        assert!(Files::read(&folder).unwrap().is_none());
        // rustango looks into none of these.
        write("target/migrations/0001_built.json", "no JSON");

        write("migrations/0001_initial.json", r#"{"engine": 2, "app": "project", "id": "0001_initial"}"#);
        write(
            "shop/migrations/0003_squash.json",
            r#"{"engine": 2, "app": "shop", "id": "0003_squash", "replaces": ["0001_a", "0002_b"],
                "operations": [{"op": "data_rust", "id": "x", "on_fresh": "skip"}, {"op": "create_table"}]}"#,
        );
        let files = Files::read(&folder).unwrap().unwrap();
        let all: Vec<String> = files.tokens().into_iter().collect();
        assert_eq!(
            all,
            [
                "rustango:project:0001_initial",
                "rustango:shop:0001_a",
                "rustango:shop:0002_b",
                "rustango:shop:0003_squash"
            ]
        );
        assert!(files.0[1].body.runs("x") && files.0[1].body.begins_with("x"));
        assert!(!files.0[1].body.runs("y"));

        // A folder with another name has no apps beside it.
        write("db/all/0001_only.json", r#"{"engine": 2, "app": "db", "id": "0001_only"}"#);
        let only = Files::read(&root.path().join("db/all")).unwrap().unwrap().tokens();
        assert_eq!(only.into_iter().collect::<Vec<_>>(), ["rustango:db:0001_only"]);

        write("migrations/0002_broken.json", "{");
        let error = Files::read(&folder).unwrap_err().to_string();
        assert!(error.contains("0002_broken.json"), "{error}");
    }
}
