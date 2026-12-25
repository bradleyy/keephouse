//! What an integration calls things.

use std::io::Write;

use crate::command::Verb;

/// The names of one integration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct App {
    /// Stands before the names of the framework's migrations, as in `-- requires: cot:shop:m_0001_initial`.
    pub name: &'static str,
    /// What its users type in place of `kh migrate`.
    pub command: &'static str,
}

impl App {
    /// Fit for a terminal, and for the users of this integration.
    #[must_use]
    pub fn cleaned(&self, text: &str) -> String {
        // The engine names the commands of `kh`, which they need not have.
        let text = text.replace("kh migrate ", &format!("{} ", self.command));
        // Messages of a server can hold values that anybody has sent to the application.
        let clean = |c: char| if c.is_control() && !"\n\t".contains(c) { '\u{fffd}' } else { c };
        text.chars().map(clean).collect()
    }

    /// To the standard error, for people.
    pub fn warn(&self, text: &str) {
        self.write(&mut std::io::stderr().lock(), text);
    }

    /// A reader that has gone away must not end a run in its middle, so a failed write is no error.
    pub(crate) fn write(&self, out: &mut dyn Write, text: &str) {
        let _ = writeln!(out, "{}", self.cleaned(text));
    }

    /// What others read in the ledger about this program while it has the lock.
    pub(crate) fn place(&self, verb: Verb) -> String {
        format!("{} {}, process {}", self.name, verb.name(), std::process::id())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub const SHOP: App = App { name: "shop", command: "manage clickhouse" };

    fn written(text: &str) -> String {
        let mut out = Vec::new();
        SHOP.write(&mut out, text);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn a_value_from_a_server_cannot_control_the_terminal() {
        assert_eq!(written("part 'x\x1b[2Jy'\r\n\tnext"), "part 'x\u{fffd}[2Jy'\u{fffd}\n\tnext\n");
    }

    #[test]
    fn the_commands_have_our_names() {
        assert_eq!(written("Run `kh migrate make` and commit"), "Run `manage clickhouse make` and commit\n");
    }
}
