//! What other crates tell people to type has to be here.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use clap::CommandFactory;

use super::*;

/// Other crates tell people to run commands of `kh`, also in the messages for Django, rustango and Cot. The compiler
/// does not see when one of them is misspelt, or gets another name here.
#[test]
fn every_command_in_a_message_exists() {
    fn sources(folder: &Path, texts: &mut Vec<String>) {
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                sources(&path, texts);
            } else if path.extension().is_some_and(|e| e == "rs" || e == "toml") {
                // A message may go on in the next line of the source.
                let text = fs::read_to_string(path).unwrap().replace("///", "").replace("//!", "").replace("\\\n", "");
                texts.push(text.split_whitespace().collect::<Vec<_>>().join(" "));
            }
        }
    }
    let mut texts = Vec::new();
    for part in fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("..")).unwrap() {
        for folder in [part.as_ref().unwrap().path().join("src"), part.unwrap().path().join("docs")] {
            if folder.is_dir() {
                sources(&folder, &mut texts);
            }
        }
    }
    let quoted = texts.iter().flat_map(|text| text.split('`'));
    let named = quoted.filter_map(|quoted| quoted.strip_prefix("kh "));
    let mut seen = 0;
    for line in named.filter(|line| line.len() < 100) {
        let mut command = Cli::command();
        command.build();
        for word in line.split(' ') {
            if let Some(flag) = word.strip_prefix("--") {
                let known = command.get_arguments().any(|a| a.get_long() == Some(flag));
                assert!(known, "`kh {line}`: no --{flag}");
            } else if command.has_subcommands() && !word.starts_with(['{', '…', '-']) {
                let next = command.find_subcommand(word).unwrap_or_else(|| panic!("`kh {line}`: no {word}")).clone();
                command = next;
            }
        }
        seen += 1;
    }
    assert!(seen > 20, "only {seen} found, so this looks in the wrong place");
}

/// Options of the programs that the libraries run on a node. They are for nobody to type.
const OF_OTHER_PROGRAMS: [&str; 11] = [
    "--config-file",
    "--disk",
    "--key",
    "--output-format",
    "--path",
    "--queries-file",
    "--query",
    "--quiet",
    "--recursive",
    "--try",
    "--value",
];

/// The commands that can meet what a file of the libraries says. The longest start of its path counts.
const PARTS: [(&str, &[&str]); 11] = [
    ("keephouse-core/src/guard.rs", &["node replace", "node remove"]),
    ("keephouse-ops/src/begin.rs", &["node replace", "node remove", "node add", "abandon", "backup create"]),
    ("keephouse-ops/src/begin/", &["abandon"]),
    ("keephouse-ops/src/observe", &["node replace", "node remove"]),
    ("keephouse-ops/src/steps/", &["node replace", "node remove"]),
    ("keephouse-ops/src/scale", &["node remove"]),
    ("keephouse-ops/src/replace", &["node replace"]),
    ("keephouse-ops/src/backup", &["backup restore"]),
    ("keephouse-ops/src/roll", &["restart", "upgrade"]),
    ("keephouse-ops/src/roll/upgrade.rs", &["upgrade"]),
    ("keephouse-ops/src/", &[]),
];

fn crates() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_owned()
}

fn sources(path: &Path, found: &mut Vec<PathBuf>) {
    let name = path.file_name().unwrap().to_str().unwrap();
    if path.is_dir() && name != "tests" {
        fs::read_dir(path).unwrap().for_each(|entry| sources(&entry.unwrap().path(), found));
    } else if name.ends_with(".rs") && name != "tests.rs" && name != "testing.rs" {
        found.push(path.to_owned());
    }
}

/// Everything in a file but comments and tests, with the texts that go on in the next line in one piece.
fn text(file: &Path) -> String {
    let text = fs::read_to_string(file).unwrap();
    let text = text.split("\n#[cfg(test)]\nmod tests {").next().unwrap();
    let text = text.lines().filter(|line| !line.trim_start().starts_with("//")).collect::<Vec<_>>().join("\n");
    text.replace("\\\n", "").split_whitespace().collect::<Vec<_>>().join(" ")
}

fn command(path: &str) -> clap::Command {
    let mut command = Cli::command();
    command.build();
    for name in path.split(' ') {
        command = command.find_subcommand(name).unwrap_or_else(|| panic!("there is no `kh {path}`")).clone();
    }
    command
}

fn has(command: &clap::Command, flag: &str) -> bool {
    command.get_arguments().any(|arg| arg.get_long().is_some_and(|long| flag == format!("--{long}")))
}

/// Words in `text` that begin with `start` and go on with letters and dashes.
fn words<'a>(text: &'a str, start: &'a str) -> BTreeSet<&'a str> {
    let after = |at: usize| {
        let rest = &text[at + start.len()..];
        &text[at..at + start.len() + rest.find(|c: char| c != '-' && !c.is_ascii_lowercase()).unwrap_or(rest.len())]
    };
    text.match_indices(start).map(|(at, _)| after(at)).filter(|word| word.len() > start.len()).collect()
}

#[test]
fn every_flag_that_a_library_names_exists() {
    let mut files = Vec::new();
    sources(&crates().join("keephouse-core/src/guard.rs"), &mut files);
    sources(&crates().join("keephouse-ops/src"), &mut files);
    let mut named = BTreeSet::new();
    let mut met = BTreeSet::new();
    for file in files {
        let path = file.strip_prefix(crates()).unwrap().to_str().unwrap();
        let (part, commands) =
            PARTS.iter().filter(|(start, _)| path.starts_with(start)).max_by_key(|p| p.0.len()).unwrap();
        met.insert(part);
        // Whole commands are looked at above, each with its own flags.
        let text = text(&file);
        let text = text.split('`').filter(|quoted| !quoted.starts_with("kh ")).collect::<Vec<_>>().join("`");
        let flags = words(&text, " --").into_iter().map(str::trim_start);
        for flag in flags.filter(|flag| !OF_OTHER_PROGRAMS.contains(flag)) {
            assert!(!commands.is_empty(), "{path} names {flag}. Say in PARTS which commands can meet that");
            for line in *commands {
                let known = has(&command(line), flag);
                assert!(known, "{path} names {flag}, and `kh {line}` does not have it. Or is it for a script?");
            }
            named.insert(flag.to_owned());
        }
    }
    assert_eq!(met.len(), PARTS.len(), "a part is gone: {met:?}");
    let flags = [
        "--accept-lost-parts",
        "--accept-outage",
        "--accept-unknown-parts",
        "--accept-unreplicated-loss",
        "--downgrade",
        "--into-tables-with-rows",
    ];
    for flag in flags {
        assert!(named.contains(flag), "no refusal names {flag}, so nobody hears of it: {named:?}");
    }
}
