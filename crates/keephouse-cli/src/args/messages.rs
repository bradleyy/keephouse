//! What other crates tell people to type has to be here.

use std::fs;
use std::path::Path;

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
