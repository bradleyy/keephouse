//! Whether somebody agreed to a run, and whether somebody asked it to stop.

use std::io::{IsTerminal as _, Write as _};
use std::sync::OnceLock;

use keephouse_core::plan::StopFlag;
use keephouse_core::{Error, ExitCode, Refusal, Result};

use crate::App;

const RULE: &str = "not-confirmed";

/// Ask, unless the flags have agreed. Data that cannot come back needs the name of its database.
///
/// # Errors
/// [`Error::Refused`] when nobody agrees.
pub(crate) fn consent(yes: bool, confirm: Option<&str>, json: bool, database: &str, destroys: bool) -> Result<()> {
    let can_ask = !json && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    let ask = || -> Result<String> {
        let question = if destroys {
            format!("A step cannot be undone. To go ahead, type {database}: ")
        } else {
            "Go ahead? Type yes: ".to_owned()
        };
        let mut out = std::io::stdout().lock();
        let _ = write!(out, "{question}").and_then(|()| out.flush());
        let mut answer = String::new();
        std::io::stdin().read_line(&mut answer).map_err(|e| Error::Other(e.into()))?;
        Ok(answer)
    };
    decide(yes, confirm, database, destroys, can_ask.then_some(ask))
}

/// Quote a name for the command that we suggest.
fn shell_word(name: &str) -> String {
    if name.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)) {
        name.to_owned()
    } else {
        format!("'{}'", name.replace('\'', r"'\''"))
    }
}

fn decide(
    yes: bool,
    confirm: Option<&str>,
    database: &str,
    destroys: bool,
    ask: Option<impl FnOnce() -> Result<String>>,
) -> Result<()> {
    if let Some(name) = confirm.filter(|name| *name != database) {
        let reason = format!("--confirm says `{name}`, but this is about the database `{database}`");
        return Err(Refusal::new(RULE, reason).with_fix("Check that this is the plan you meant").into());
    }
    if yes && (!destroys || confirm.is_some()) {
        return Ok(());
    }
    let Some(ask) = ask else {
        let nobody = "nobody can be asked here: the input or output is not a terminal, or --json is set";
        return Err(if destroys {
            Refusal::new(RULE, format!("a step cannot be undone, and {nobody}"))
                .with_fix(format!("Read the plan, then pass --yes --confirm {}", shell_word(database)))
        } else {
            Refusal::new(RULE, format!("this changes the servers, and {nobody}"))
                .with_fix("Read the plan, then pass --yes")
        }
        .into());
    };
    let answer = ask()?;
    let answer = answer.trim();
    let agreed = if destroys { answer == database } else { ["y", "yes"].contains(&answer.to_lowercase().as_str()) };
    if agreed { Ok(()) } else { Err(Refusal::new(RULE, "nobody agreed. Nothing was changed").into()) }
}

static STOP: OnceLock<StopFlag> = OnceLock::new();

/// Whether somebody has asked the program to stop. There is one for all: with `--all-tenants` of rustango the command runs
/// once for each tenant, and those that have not begun shall not begin then.
pub fn stop() -> StopFlag {
    STOP.get_or_init(StopFlag::default).clone()
}

/// The first Ctrl-C ends the run after its step, the second one at once. Not before somebody has agreed: at the
/// question Ctrl-C ends the program, as everywhere.
pub fn listen(app: App) {
    static ONCE: OnceLock<()> = OnceLock::new();
    let mut is_first = false;
    ONCE.get_or_init(|| is_first = true);
    if !is_first {
        return;
    }
    tokio::spawn(async move {
        if asked_to_stop().await.is_ok() {
            app.warn("Stopping after this step. Once more to leave at once");
            stop().stop();
            if asked_to_stop().await.is_ok() {
                std::process::exit(ExitCode::Resumable as i32);
            }
        }
    });
}

/// Ctrl-C, or the SIGTERM with which systemd, Docker and Kubernetes stop a program. Without it the lock would stay
/// until it expires.
async fn asked_to_stop() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            done = tokio::signal::ctrl_c() => done,
            _ = term.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `answer` is `None` where nobody can be asked.
    fn agreed(yes: bool, confirm: Option<&str>, destroys: bool, answer: Option<&str>) -> bool {
        let ask = answer.map(|answer| || Ok(answer.to_owned()));
        decide(yes, confirm, "shop", destroys, ask).is_ok()
    }

    #[test]
    fn flags_agree_where_nobody_can_be_asked() {
        for (yes, confirm, harmless, destroys) in [
            (false, None, false, false),
            (true, None, true, false),
            (false, Some("shop"), false, false),
            (true, Some("shop"), true, true),
            (true, Some("other"), false, false),
        ] {
            assert_eq!(agreed(yes, confirm, false, None), harmless, "{yes} {confirm:?}");
            assert_eq!(agreed(yes, confirm, true, None), destroys, "{yes} {confirm:?}");
        }
    }

    #[test]
    fn the_command_that_is_suggested_works_in_a_shell() {
        let suggested = |database: &str| {
            let nobody = None::<fn() -> Result<String>>;
            decide(true, None, database, true, nobody).unwrap_err().to_string()
        };
        assert!(suggested("shop_1").ends_with("--confirm shop_1"));
        assert!(suggested("it's; ls").ends_with(r"--confirm 'it'\''s; ls'"));
    }

    #[test]
    fn only_the_right_answer_agrees() {
        for (answer, harmless, destroys) in [
            ("yes\n", true, false),
            ("Y\n", true, false),
            ("\n", false, false),
            ("", false, false),
            ("shop\n", false, true),
        ] {
            assert_eq!(agreed(false, None, false, Some(answer)), harmless, "{answer:?}");
            assert_eq!(agreed(false, None, true, Some(answer)), destroys, "{answer:?}");
            assert_eq!(agreed(true, None, true, Some(answer)), destroys, "--yes does not cover it: {answer:?}");
        }
    }
}
