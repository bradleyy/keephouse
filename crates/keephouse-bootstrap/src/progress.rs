use keephouse_core::exec::{Output, Script};
use keephouse_core::{Error, Result};

/// Outcome of the last look at the data disk, in one line that starts with `ok:`, `refused (` or, as long
/// as the disk or its permit is missing, `waiting:`. The file is gone after a reboot, until the disk has been
/// looked at again.
pub const DISK_REPORT: &str = "/run/keephouse/data-volume";

/// How far a new machine has come.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    /// The user data has not run yet, or the machine is just starting again. A reboot in the middle needs
    /// no help: the installation goes on by itself.
    NotRunning,
    Running,
    /// Everything is installed and Keeper runs. The machine now looks for its data disk, and waits until
    /// the disk is attached and, when it is new, until the [`format_permit`](crate::format_permit) is there.
    /// Move the disk of an old node only when the new one has come this far.
    WaitingForDisk,
    /// Everything is installed and the services were started. Whether the node is healthy and has data
    /// is another question, and only ClickHouse can answer it.
    Done,
    /// It stopped, for example because the disk was refused, or it was killed. After the cause is gone,
    /// [`resume_script`] tries again. A machine whose image was made from another node also ends here, and
    /// there only a clean image helps.
    Failed(String),
}

/// Asks a machine for its [`Progress`].
#[must_use]
pub fn progress_script() -> Script {
    // The lock tells whether the installation still runs: when it was killed, it could not write that down.
    Script::new(
        "look at the bootstrap",
        "finished=/var/lib/keephouse/bootstrapped now=/run/keephouse/bootstrap lock=/run/keephouse/node-install.lock\n\
         look() {\n\
         \x20 if [ -e $finished ]; then\n\
         \x20   if [ \"$(cat $finished)\" = \"$(cat /var/lib/cloud/data/instance-id)\" ]; then echo done\n\
         \x20   else echo \"failed: this image was made from the node on $(cat $finished); launch from a clean image\"; fi\n\
         \x20 elif [ ! -e $now ]; then echo absent\n\
         \x20 elif grep -q '^failed: ' $now || [ ! -e $lock ] || ! flock -n $lock true; then cat $now\n\
         \x20 else return 1; fi\n\
         }\n\
         # It may have ended during the first look.\n\
         look || look || echo 'failed: it was killed, or crashed, before it could say why'\n",
    )
}

/// Runs what is left of the bootstrap, and does not wait for it: follow it with [`progress_script`].
/// Steps that are done are skipped, and running services are left alone. While the bootstrap runs, or
/// when it is done, this does nothing.
#[must_use]
pub fn resume_script() -> Script {
    Script::new("continue the bootstrap", "exec systemctl start keephouse-node-install\n")
}

impl Progress {
    /// Read the answer to [`progress_script`].
    ///
    /// # Errors
    /// When the output is not an answer, or was cut short. It is never taken for "done".
    pub fn parse(output: &Output) -> Result<Self> {
        if !output.success() {
            return Err(unclear(output));
        }
        let text = output.stdout.trim();
        // A reason may be cut short. It has already told that the bootstrap failed.
        if let Some(reason) = text.strip_prefix("failed: ") {
            return Ok(Self::Failed(reason.into()));
        }
        match text {
            _ if output.truncated => Err(unclear(output)),
            "absent" => Ok(Self::NotRunning),
            "running" => Ok(Self::Running),
            "waiting for the disk" => Ok(Self::WaitingForDisk),
            "done" => Ok(Self::Done),
            _ => Err(unclear(output)),
        }
    }
}

fn unclear(output: &Output) -> Error {
    Error::Other(
        format!(
            "cannot tell how far the bootstrap is: status {}, {:?}{}",
            output.status,
            output.stdout.trim(),
            if output.truncated { ", cut short" } else { "" }
        )
        .into(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn output(status: i32, stdout: &str) -> Output {
        Output { status, stdout: stdout.into(), stderr: String::new(), truncated: false }
    }

    #[test]
    fn only_a_clear_answer_counts() {
        assert_eq!(Progress::parse(&output(0, "done\n")).unwrap(), Progress::Done);
        assert_eq!(Progress::parse(&output(0, "waiting for the disk\n")).unwrap(), Progress::WaitingForDisk);
        assert_eq!(
            Progress::parse(&output(0, "failed: refused (12): x\ny\n")).unwrap(),
            Progress::Failed("refused (12): x\ny".into())
        );
        for unclear in [output(1, "done\n"), output(0, ""), output(0, "done done"), output(0, "failed")] {
            assert!(Progress::parse(&unclear).is_err(), "{unclear:?}");
        }
    }

    #[test]
    fn an_answer_that_was_cut_short_counts_only_for_a_failure() {
        let cut = |stdout: &str| Progress::parse(&Output { truncated: true, ..output(0, stdout) });
        for text in ["done", "waiting for the disk", "running", "absent"] {
            assert!(cut(text).unwrap_err().to_string().contains("cut short"), "{text}");
        }
        assert_eq!(cut("failed: refused (1").unwrap(), Progress::Failed("refused (1".into()));
    }
}
