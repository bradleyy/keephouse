//! A program that was started, and how it ended.

use std::io::Read;
use std::process::{Child, Command};
use std::thread::JoinHandle;

use serde_json::Value;

#[derive(Debug)]
pub struct Done {
    pub code: i32,
    pub out: String,
    pub err: String,
}

impl Done {
    #[track_caller]
    pub fn ok(self) -> String {
        assert_eq!(self.code, 0, "{self:?}");
        self.out
    }

    /// It was refused before anything changed, and says this.
    #[track_caller]
    pub fn refused(self, says: &[&str]) -> String {
        assert_eq!(self.code, 65, "{self:?}");
        for text in says {
            assert!(self.err.contains(text), "no {text}: {self:?}");
        }
        self.err
    }

    /// What stands in backticks, such as the commands that it tells people to run.
    pub fn quoted(&self) -> impl Iterator<Item = &str> {
        self.err.split('`').skip(1).step_by(2)
    }

    /// The one object that it printed.
    #[track_caller]
    pub fn json(&self) -> Value {
        assert_eq!(self.out.lines().count(), 1, "{self:?}");
        serde_json::from_str(&self.out).unwrap()
    }

    #[track_caller]
    pub fn events(&self) -> Vec<Value> {
        self.out.lines().map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {self:?}"))).collect()
    }

    /// The last event. The first lines may be incomplete, if a test has read a part of them already.
    #[track_caller]
    pub fn last(&self) -> Value {
        serde_json::from_str(self.out.lines().last().unwrap()).unwrap_or_else(|e| panic!("{e}: {self:?}"))
    }

    /// The migrations of a run in the order in which they ran.
    #[track_caller]
    pub fn ran(&self) -> Vec<String> {
        let finished = |event: Value| match event["event"].as_str() {
            Some("migration-finished") => Some(event["migration"].as_str().unwrap().to_owned()),
            _ => None,
        };
        self.events().into_iter().filter_map(finished).collect()
    }
}

/// Read what a program writes until there is this text.
#[track_caller]
pub fn wait_until_it_says(output: &mut impl Read, text: &str) {
    let (mut seen, mut byte) = (Vec::new(), [0]);
    while !seen.ends_with(text.as_bytes()) {
        // One byte at a time, so that nothing behind the text is lost.
        let length = output.read(&mut byte).unwrap();
        assert_eq!(length, 1, "it ended before it said {text}: {}", String::from_utf8_lossy(&seen));
        seen.push(byte[0]);
    }
}

/// Wait for its end. Both pipes are read at once, so that none of them fills up.
pub fn end(mut child: Child) -> Done {
    let mut err = child.stderr.take().unwrap();
    let err = std::thread::spawn(move || {
        let mut text = String::new();
        err.read_to_string(&mut text).unwrap();
        text
    });
    ended(child, err)
}

/// The same for one whose standard error is being read already.
pub fn ended(mut child: Child, err: JoinHandle<String>) -> Done {
    let mut out = String::new();
    child.stdout.take().unwrap().read_to_string(&mut out).unwrap();
    let status = child.wait().unwrap();
    // A signal has no code.
    Done { code: status.code().unwrap_or(-1), out, err: err.join().unwrap() }
}

pub fn ask_to_stop(run: &Child) {
    assert!(Command::new("kill").arg(run.id().to_string()).status().unwrap().success());
}
