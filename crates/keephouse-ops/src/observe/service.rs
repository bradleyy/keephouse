//! The ClickHouse and Keeper processes of a node, as systemd and the kernel see them.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::{Error, Node, Result, Role};

/// A process that keephouse stops and starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Service {
    Server,
    Keeper,
}

impl Service {
    /// Name of the systemd unit.
    #[must_use]
    pub fn unit(self) -> &'static str {
        match self {
            Self::Server => "clickhouse-server",
            Self::Keeper => "clickhouse-keeper",
        }
    }

    #[must_use]
    pub fn role(self) -> Role {
        match self {
            Self::Server => Role::Server,
            Self::Keeper => Role::Keeper,
        }
    }

    /// Where the operation that stops the service leaves a [`Note`]. It is in memory, so a reboot
    /// removes it.
    pub(crate) fn note_file(self) -> &'static str {
        match self {
            Self::Server => "/run/keephouse/clickhouse-server.stopped-by",
            Self::Keeper => "/run/keephouse/clickhouse-keeper.stopped-by",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activity {
    /// Up. For ClickHouse that means it accepts connections, not that it is healthy.
    Running,
    Starting,
    /// It was told to stop and finishes its queries. Telling it again would make it drop them.
    Stopping,
    /// Not running, whatever the reason.
    Stopped,
}

/// The first line of what an operation writes on the node before and after it stops a service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Note {
    /// The order was about to be sent.
    Stopping(String),
    Stopped(String),
}

impl Note {
    fn parse(line: &str) -> Option<Self> {
        match line.trim().split_once(' ')? {
            ("stopping", by) => Some(Self::Stopping(by.into())),
            ("stopped", by) => Some(Self::Stopped(by.into())),
            _ => None,
        }
    }
}

/// What else a stop leaves in that file, for those who decide later about the data of the node.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LastStop {
    /// Which start of the service it ended, as systemd counts.
    pub start: String,
    /// Right before the order the server had passed on everything, and what only it has was listed.
    pub emptied: bool,
    /// Its log shows that it wrote everything out before it ended.
    pub orderly: bool,
    /// What only this node has.
    pub holds: BTreeSet<String>,
    /// Tables that its peers have and it had not.
    pub lacks: BTreeSet<String>,
}

impl LastStop {
    fn parse<'a>(lines: impl Iterator<Item = &'a str>) -> Self {
        let mut stop = Self::default();
        for line in lines {
            match line.split_once(' ').unwrap_or((line, "")) {
                ("start", start) => stop.start = start.into(),
                ("emptied", _) => stop.emptied = true,
                ("orderly", _) => stop.orderly = true,
                ("holds", what) => drop(stop.holds.insert(what.into())),
                ("lacks", what) => drop(stop.lacks.insert(what.into())),
                _ => {}
            }
        }
        stop
    }

    /// The file with this note.
    pub fn with(&self, note: &Note) -> String {
        self.under(match note {
            Note::Stopping(by) => format!("stopping {by}"),
            Note::Stopped(by) => format!("stopped {by}"),
        })
    }

    /// The file for the machine that gets the disk of this one. Its own service was not stopped, so the
    /// first line is no [`Note`]. It still has to run the `ON CLUSTER` statements that were open, so only tables count
    /// as lacking, and only their names have a dot.
    pub fn for_successor(&self) -> String {
        let lacks = self.lacks.iter().filter(|name| name.contains('.')).cloned().collect();
        Self { lacks, ..Self::default() }.under("inherited".into())
    }

    fn under(&self, first: String) -> String {
        let mut lines = vec![first];
        lines.push(format!("start {}", self.start));
        lines.extend(self.emptied.then(|| "emptied".to_owned()));
        lines.extend(self.orderly.then(|| "orderly".to_owned()));
        // The name of a table may hold a line break.
        let one_line = |word: &'static str| move |name: &String| format!("{word} {}", name.replace(['\n', '\r'], " "));
        lines.extend(self.holds.iter().map(one_line("holds")));
        lines.extend(self.lacks.iter().map(one_line("lacks")));
        lines.join("\n") + "\n"
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceState {
    pub activity: Activity,
    pub(crate) note: Option<Note>,
    /// Changes with every start, and stays when the service stops.
    pub(crate) start: String,
    /// What the file with the note says besides.
    pub(crate) last_stop: LastStop,
}

impl ServiceState {
    /// This operation has told the service to stop. A process that runs nevertheless was started after
    /// that.
    #[must_use]
    pub fn was_stopped_by(&self, operation: &str) -> bool {
        match &self.note {
            Some(Note::Stopped(by)) => by == operation,
            // While it runs, the order has not arrived.
            Some(Note::Stopping(by)) => {
                by == operation && matches!(self.activity, Activity::Stopping | Activity::Stopped)
            }
            None => false,
        }
    }

    /// The run that ordered this stop has not seen the end of it.
    pub(crate) fn is_unfinished_stop(&self, operation: &str) -> bool {
        matches!(&self.note, Some(Note::Stopping(_))) && self.was_stopped_by(operation)
    }

    /// The stop by this operation that proves what is left on the node: the server was emptied right
    /// before it, ended in an orderly way and has not run since.
    pub(crate) fn proven_stop(&self, operation: &str) -> Option<&LastStop> {
        let stop = &self.last_stop;
        let is_it = self.activity == Activity::Stopped
            && self.note == Some(Note::Stopped(operation.to_owned()))
            && stop.start == self.start;
        (is_it && stop.emptied && stop.orderly).then_some(stop)
    }
}

const START: &str = "ActiveEnterTimestampMonotonic";

/// # Errors
/// When the machine cannot be asked, or systemd says something unknown.
pub async fn service_state(exec: &dyn NodeExec, node: &Node, service: Service) -> Result<ServiceState> {
    let (unit, file) = (service.unit(), service.note_file());
    let look = format!("systemctl is-active {unit}\nsystemctl show -p {START} {unit}\ncat {file}\nexit 0\n");
    let output = exec.run(node, &Script::new(format!("look at {unit}"), look)).await?;
    let (activity, rest) = output.stdout.split_once('\n').unwrap_or((&output.stdout, ""));
    let activity = match activity.trim() {
        "active" | "reloading" | "refreshing" => Activity::Running,
        "activating" => Activity::Starting,
        "deactivating" => Activity::Stopping,
        "inactive" | "failed" => Activity::Stopped,
        _ => {
            return Err(Error::Exec {
                node: node.name.clone(),
                status: output.status.to_string(),
                stderr: format!("systemctl does not say whether {unit} runs: {:?}", output.stdout.trim()),
            });
        }
    };
    let start = rest.strip_prefix(START).and_then(|rest| rest.strip_prefix('='));
    let (start, note) = start.map_or(("", rest), |rest| rest.split_once('\n').unwrap_or((rest, "")));
    let mut lines = note.lines();
    let note = lines.next().and_then(Note::parse);
    Ok(ServiceState { activity, note, start: start.to_owned(), last_stop: LastStop::parse(lines) })
}

/// The ports that clients use, from the server's configuration, and which ports are open.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listeners {
    pub native: Vec<u16>,
    pub http: Vec<u16>,
    pub open: BTreeSet<u16>,
    /// All other ports that clients can use, such as MySQL's and those under `<protocols>`, with their
    /// names.
    pub(crate) other: BTreeMap<u16, String>,
    /// Names under `<protocols>` that only this machine can reach.
    pub(crate) local: Vec<String>,
}

impl Listeners {
    /// Configured ports that nothing listens on.
    pub fn closed(&self) -> impl Iterator<Item = u16> {
        self.native.iter().chain(&self.http).copied().filter(|port| !self.open.contains(port))
    }

    /// Whether any of these ports is open.
    #[must_use]
    pub fn any_open(&self, ports: &[u16]) -> bool {
        ports.iter().any(|port| self.open.contains(port))
    }

    /// Open ports other than the usual ones, in words.
    pub(crate) fn other_open(&self) -> impl Iterator<Item = String> {
        self.other
            .iter()
            .filter(|(port, _)| self.open.contains(port))
            .map(|(port, name)| format!("port {port} ({name})"))
    }
}

/// Reads the ports without asking ClickHouse, so it also works when all of them are closed.
///
/// # Errors
/// When the machine cannot be asked or its answer makes no sense.
pub async fn listeners(exec: &dyn NodeExec, node: &Node) -> Result<Listeners> {
    let output = exec.run(node, &Script::new("look at the open ports", include_str!("listeners.sh"))).await?;
    let failed = |stderr: String| Error::Exec { node: node.name.clone(), status: output.status.to_string(), stderr };
    if !output.success() || output.truncated || output.stdout.lines().next_back() != Some("end") {
        return Err(failed(format!("cannot read the open ports: {}", output.stderr.trim())));
    }
    let mut found = Listeners::default();
    for line in output.stdout.lines() {
        let Some((key, value)) = line.split_once(' ').filter(|(_, value)| !value.is_empty()) else { continue };
        let number =
            |text: &str, radix| u16::from_str_radix(text, radix).map_err(|_| failed(format!("`{line}` is not a port")));
        match key {
            "open" => drop(found.open.insert(number(value, 16)?)),
            "tcp_port" | "tcp_port_secure" => found.native.push(number(value, 10)?),
            "http_port" | "https_port" => found.http.push(number(value, 10)?),
            "protocol" => match value.split(' ').collect::<Vec<_>>()[..] {
                [name, _, "127.0.0.1" | "::1" | "localhost"] => found.local.push(name.into()),
                [name, port, _] => drop(found.other.insert(number(port, 10)?, name.into())),
                _ => return Err(failed(format!("`{line}` is no protocol"))),
            },
            _ => drop(found.other.insert(number(value, 10)?, key.into())),
        }
    }
    if found.native.is_empty() && found.http.is_empty() {
        return Err(failed("the configuration names no port for clients".into()));
    }
    Ok(found)
}
