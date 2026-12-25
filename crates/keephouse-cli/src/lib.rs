//! The shell of the `kh` command: parse, plan, show, ask, run, report.
//!
//! [`run`] is the whole command. What it needs from outside comes in through [`Shell`], so a test can run any command
//! with a made-up cluster, terminal and Ctrl-C. The operations are a [`backend::Backend`].

mod args;
pub mod backend;
pub mod config;
mod consent;
mod failure;
mod inspect;
mod migrations;
pub mod operations;
mod ops;
mod plan;
mod progress;
pub mod reach;
mod render;
pub mod terminal;

use std::ffi::OsString;
use std::future::{Future, pending};
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, FromArgMatches};
use keephouse_core::check::Severity;
use keephouse_core::event::{Event, EventSink};
use keephouse_core::plan::StopFlag;
use keephouse_core::text::brief;
use keephouse_core::{ClusterName, Error, ExitCode, Refusal, Result as CoreResult};
use serde::Serialize;
use tokio::sync::mpsc::UnboundedReceiver;

use args::{
    At, BackupCommand, Cli, Command, Dir, Files, Global, LocalCommand, MigrateCommand, NodeCommand, Of, Patience,
};
use backend::backup::{Depth, Kind, Wanted};
use backend::local::Health;
use backend::migrate::{Answers, Comparison, FORMAT, Goal, Ruling, What};
use backend::{
    Backend, BackupPlace, Change, Live, Migrations, NewRoles, Prepared, Restart, Service, Target, Verdict, Wish,
};
use config::Environment;
use consent::{Decision, Given};
use failure::Failure;
use plan::Preview;
use progress::Progress;
use terminal::{Look, Terminal, reader_left};

const UNTOUCHED: &str = "Nothing was changed";
const MAYBE_LOCKED: &str = "Nothing was changed, but the next command may have to wait a minute for the lock";
const MAYBE_WRITTEN: &str = "The migration file may have been written";
const MAYBE_NOTED: &str = "The answer may have been noted, and the next run may have to wait a minute for the lock";

/// How long the last words may take once somebody pressed Ctrl-C. Usually they take no time, but their reader may have
/// stopped reading. Not shorter, because on a busy computer that would lose words somebody does read.
const A_MOMENT: Duration = Duration::from_secs(2);

/// Help is easier to read when its lines are not as long as a wide screen.
const HELP_WIDTH: usize = 100;

/// Everything `kh` needs from the world.
pub struct Shell<'a> {
    pub backend: &'a dyn Backend,
    pub terminal: Terminal,
    pub environment: Environment,
    /// One message for each Ctrl-C or SIGTERM.
    pub signals: UnboundedReceiver<()>,
}

/// Run one `kh` command. `args` starts with the program name.
pub async fn run(args: Vec<OsString>, shell: Shell<'_>) -> ExitCode {
    let Shell { backend, mut terminal, environment, mut signals } = shell;
    // Needed before clap has parsed anything, and also when it cannot.
    let given = |flag: &str| args.iter().take_while(|a| *a != "--").any(|a| a == flag);
    let json = given("--json");
    if given("--no-color") {
        terminal.out_look.color = false;
        terminal.err_look.color = false;
    }
    terminal.can_ask &= !json;
    let terminal = Arc::new(terminal);

    let result = match parse(args, &terminal, &mut signals).await {
        Ok(Some(cli)) => {
            start_log(cli.global.verbose, &terminal);
            let terminal = terminal.clone();
            let app =
                App { backend, terminal, environment, signals: &mut signals, global: cli.global, state: UNTOUCHED };
            app.run(cli.command).await
        }
        Ok(None) => Ok(ExitCode::Ok),
        Err(failure) => Err(failure),
    };

    let hurry = result.as_ref().is_err_and(Failure::on_request);
    let code = match result {
        Ok(code) => {
            // Events of a plan may still be on their way.
            last_words(&mut signals, hurry, terminal.out("")).await;
            code
        }
        Err(failure) => {
            // Even without --json this waits for what was printed before, so that the error comes last.
            let text = if json { failure.json() } else { String::new() };
            let printed = last_words(&mut signals, hurry, terminal.out(&text)).await;
            // With --json the reader follows standard output, so the error goes there. If that is gone, say it here.
            if !json || !matches!(printed, Some(Ok(()))) {
                let text = render::failure(&failure, terminal.err_look);
                last_words(&mut signals, hurry, terminal.err(&text)).await;
            }
            failure.code
        }
    };
    // So may log lines.
    last_words(&mut signals, hurry, terminal.err("")).await;
    code
}

/// Wait for `work` that a Ctrl-C may simply drop. `state` says how that leaves things.
async fn unless_stopped<T>(
    signals: &mut UnboundedReceiver<()>,
    state: &str,
    work: impl Future<Output = T>,
) -> Result<T, Failure> {
    tokio::select! {
        // A Ctrl-C that came first counts, even if the work is done by now.
        biased;
        Some(()) = signals.recv() => Err(Failure::interrupted(state)),
        done = work => Ok(done),
    }
}

/// Wait for the last things a command does: to print, and to give the lock back. They may take their time, but not that
/// of someone who pressed Ctrl-C, before (`hurry`) or now. `None` when time ran out.
async fn last_words<T>(signals: &mut UnboundedReceiver<()>, hurry: bool, work: impl Future<Output = T>) -> Option<T> {
    let out_of_time = async {
        if !hurry && signals.recv().await.is_none() {
            pending::<()>().await;
        }
        tokio::time::sleep(A_MOMENT).await;
    };
    tokio::select! {
        biased;
        done = work => Some(done),
        () = out_of_time => None,
    }
}

/// `None` when clap answered by itself, as for `--help`.
async fn parse(
    args: Vec<OsString>,
    terminal: &Terminal,
    signals: &mut UnboundedReceiver<()>,
) -> Result<Option<Cli>, Failure> {
    let width = terminal.out_look.width.unwrap_or(HELP_WIDTH).min(HELP_WIDTH);
    let parsed = Cli::command().term_width(width).try_get_matches_from(args).and_then(|m| Cli::from_arg_matches(&m));
    let error = match parsed {
        Ok(cli) => return Ok(Some(cli)),
        Err(error) => error,
    };
    match error.kind() {
        ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => {
            let text = error.render();
            let text = if terminal.out_look.color { text.ansi().to_string() } else { text.to_string() };
            print(terminal, signals, UNTOUCHED, &text).await?;
            Ok(None)
        }
        ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => {
            unless_stopped(signals, UNTOUCHED, terminal.err(&error.render().to_string())).await?;
            Err(Failure::usage("no command given"))
        }
        _ => {
            let text = error.render().to_string();
            let message = text.split("\n\nUsage:").next().unwrap_or(&text);
            let message = message.trim().trim_start_matches("error: ");
            Err(Failure { next: Some("Add --help to see what it takes.".into()), ..Failure::usage(message) })
        }
    }
}

fn start_log(verbose: bool, terminal: &Terminal) {
    // Libraries warn about what they then get over, or what ends in an error that says it better. The AWS library does so
    // for each place without a region.
    let filter = if verbose { "warn,keephouse=debug" } else { "off,keephouse=warn" };
    // Only a test runs several commands in one process, and there the first logger may stay.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(terminal.err_look.color)
        .with_target(verbose)
        .with_writer(terminal.log())
        .try_init();
}

/// Print a result. Output that is lost for another reason than a reader who left is a failure.
async fn print(
    terminal: &Terminal,
    signals: &mut UnboundedReceiver<()>,
    state: &str,
    text: &str,
) -> Result<(), Failure> {
    match unless_stopped(signals, state, terminal.out(text)).await? {
        Err(e) if !reader_left(&e) => Err(cannot_print(&e)),
        _ => Ok(()),
    }
}

fn cannot_print(error: &io::Error) -> Failure {
    Error::Other(format!("cannot write to standard output: {error}").into()).into()
}

struct App<'a> {
    backend: &'a dyn Backend,
    terminal: Arc<Terminal>,
    environment: Environment,
    signals: &'a mut UnboundedReceiver<()>,
    global: Global,
    /// How a Ctrl-C would leave things now.
    state: &'static str,
}

impl App<'_> {
    async fn run(mut self, command: Command) -> Result<ExitCode, Failure> {
        let backend = self.backend;
        match command {
            Command::Status => {
                let target = self.target()?;
                self.status(&target).await
            }
            Command::Doctor(args) if args.list => self.list_checks().await,
            Command::Doctor(args) => {
                let target = self.target()?;
                let report = self.reading(backend.doctor(&target, &args.checks)).await?;
                self.report(&report, |look| render::doctor::report(&report, look)).await?;
                Ok(report.exit_code(args.fail_on.into()))
            }
            Command::Node(command) => {
                let (change, consent) = match command {
                    NodeCommand::Replace { node, accept, consent } => {
                        (Change::ReplaceNode { node, policy: accept.into() }, consent)
                    }
                    NodeCommand::Add { shard, keeper, consent } => {
                        let roles = match (shard, keeper) {
                            (Some(shard), true) => NewRoles::Both { shard },
                            (Some(shard), false) => NewRoles::Server { shard },
                            (None, _) => NewRoles::Keeper,
                        };
                        (Change::AddNode(roles), consent)
                    }
                    NodeCommand::Remove { node, accept, consent } => {
                        (Change::RemoveNode { node, policy: accept.into() }, consent)
                    }
                };
                self.change(change, consent.confirm).await
            }
            Command::Abandon { consent } => self.change(Change::Abandon, consent.confirm).await,
            Command::Restart { node, keeper, outage, consent } => {
                let change = Restart { service: service(keeper), node, accept_outage: outage.accept_outage };
                self.change(Change::Restart(change), consent.confirm).await
            }
            Command::Upgrade { version, keeper, downgrade, finish: _, outage, consent } => {
                let accept_outage = outage.accept_outage;
                let change = match version {
                    Some(version) => Change::Upgrade { service: service(keeper), version, downgrade, accept_outage },
                    // Without a version clap has made sure of --finish.
                    None => Change::FinishUpgrade { accept_outage },
                };
                self.change(change, consent.confirm).await
            }
            Command::Backup(command) => self.backup(command).await,
            Command::Migrate(command) => self.migrate(command).await,
            Command::Local(command) => self.local(command).await,
            Command::Completions { shell } => {
                let mut script = Vec::new();
                clap_complete::generate(shell, &mut Cli::command(), "kh", &mut script);
                print(&self.terminal, self.signals, self.state, &String::from_utf8_lossy(&script)).await?;
                Ok(ExitCode::Ok)
            }
        }
    }

    async fn backup(&mut self, command: BackupCommand) -> Result<ExitCode, Failure> {
        #[derive(Serialize)]
        struct Backups<'a> {
            backups: Vec<render::backup::Saved<'a>>,
            unreadable: Vec<Unreadable<'a>>,
        }
        #[derive(Serialize)]
        struct Unreadable<'a> {
            name: &'a str,
            reason: &'a str,
        }
        #[derive(Serialize)]
        struct Verified<'a> {
            backup: render::backup::Saved<'a>,
            contents: bool,
            problems: &'a [String],
            tables_read: usize,
            not_read: &'a [String],
            proves: Vec<String>,
            does_not_prove: Vec<String>,
        }
        let backend = self.backend;
        let target = self.target()?;
        match command {
            BackupCommand::Create { incremental, at, consent } => {
                let kind = if incremental { Kind::Incremental } else { Kind::Full };
                let change = Change::CreateBackup { place: place(&target, at, None)?, kind };
                self.change_on(&target, change, consent.confirm).await
            }
            BackupCommand::List { at, of } => {
                let place = place(&target, at, Some(of))?;
                let catalogue = self.reading(backend.backups(&target, &place)).await?;
                let unreadable = catalogue.unreadable.iter().map(|(name, reason)| Unreadable { name, reason });
                let backups = catalogue.backups.iter().map(Into::into).collect();
                let backups = Backups { backups, unreadable: unreadable.collect() };
                self.report(&backups, |look| render::backup::catalogue(&catalogue, look)).await?;
                Ok(success_unless(!catalogue.unreadable.is_empty()))
            }
            BackupCommand::Verify { backup, contents, at, of } => {
                let place = place(&target, at, Some(of))?;
                let depth = if contents { Depth::Contents } else { Depth::Objects };
                let report = self.reading(backend.verify_backup(&target, &place, &backup, depth)).await?;
                let verified = Verified {
                    backup: (&report.backup).into(),
                    contents,
                    problems: &report.problems,
                    tables_read: report.read,
                    not_read: &report.not_read,
                    proves: report.proves(),
                    does_not_prove: report.does_not_prove(),
                };
                self.report(&verified, |look| render::backup::report(&report, look)).await?;
                // ClickHouse can never open its own tables in a backup, such as that of the users. If that counted, no
                // check of a whole backup would succeed.
                let is_unread = report.not_read.iter().any(|table| !table.starts_with("system."));
                Ok(if report.is_sound() { success_unless(is_unread) } else { ExitCode::Findings })
            }
            BackupCommand::Restore { backup, tables, into_tables_with_rows, at, of, consent } => {
                let wanted = Wanted { tables, into_tables_with_rows };
                let change = Change::RestoreBackup { place: place(&target, at, Some(of))?, backup, wanted };
                self.change_on(&target, change, consent.confirm).await
            }
            BackupCommand::Prune { keep, at, consent } => {
                let change = Change::PruneBackups { place: place(&target, at, None)?, keep };
                self.change_on(&target, change, consent.confirm).await
            }
        }
    }

    async fn migrate(&mut self, command: MigrateCommand) -> Result<ExitCode, Failure> {
        #[derive(Serialize)]
        struct Written<'a> {
            format: u32,
            file: &'a Path,
        }
        let backend = self.backend;
        match command {
            MigrateCommand::New { name, files } => {
                self.no_plan("migrate new")?;
                self.state = MAYBE_WRITTEN;
                let file = self.reading(async { migrations::new(&files.dir, &name) }).await?;
                let words = format!("Wrote {}", file.display());
                self.report(&Written { format: FORMAT, file: &file }, |look| render::note(&words, look)).await?;
                Ok(ExitCode::Ok)
            }
            MigrateCommand::Make { name, schema, renamed, dropped, check, files } => {
                self.no_plan("migrate make")?;
                let target = self.target()?;
                let schema = self.schema(&schema).await?;
                let answers =
                    Answers { renamed: renamed.into_iter().collect(), dropped: dropped.into_iter().collect() };
                let wish = Wish { schema, answers, name, check };
                if !check {
                    self.state = MAYBE_WRITTEN;
                }
                let files = migrations(&target, files, None);
                let made = async { backend.make_migration(&target, &files, &wish).await.map_err(with_the_flags) };
                let made = self.reading(made).await?;
                self.report(&made, |look| render::migrate::made(&made, look)).await?;
                Ok(ExitCode::Ok)
            }
            MigrateCommand::Plan { migration, files } => {
                self.global.plan = true;
                let target = self.target()?;
                self.run_migrations(&target, migrations(&target, files, None), up_to(migration), None).await
            }
            MigrateCommand::Apply { migration, files, patience, consent } => {
                let target = self.target()?;
                let files = migrations(&target, files, Some(patience));
                self.run_migrations(&target, files, up_to(migration), consent.confirm).await
            }
            MigrateCommand::Down { migration, files, patience, consent } => {
                let target = self.target()?;
                let files = migrations(&target, files, Some(patience));
                self.run_migrations(&target, files, Goal::Revert(migration), consent.confirm).await
            }
            MigrateCommand::Status { files } => {
                let target = self.target()?;
                let status = self.reading(backend.migrations(&target, &migrations(&target, files, None))).await?;
                self.report(&status, |look| render::migrate::status(&status, look)).await?;
                Ok(success_unless(!status.unchecked.is_empty()))
            }
            MigrateCommand::Check { files } => {
                let target = self.target()?;
                let report = self.reading(backend.check_migrations(&target, &migrations(&target, files, None))).await?;
                self.report(&report, |look| render::migrate::check(&report, look)).await?;
                Ok(if report.findings.iter().any(|finding| finding.severity > Severity::Info) {
                    ExitCode::Findings
                } else {
                    success_unless(!report.unchecked.is_empty())
                })
            }
            MigrateCommand::Repair { files, patience, consent } => {
                let target = self.target()?;
                let files = migrations(&target, files, Some(patience));
                if !self.global.plan {
                    self.change_on(&target, Change::RepairHosts(files.clone()), consent.confirm).await?;
                    return self.hosts_after_repair(&target, &files).await;
                }
                let comparison = self.reading(backend.compare_hosts(&target, &files)).await?;
                let heading = heading(&target, &Change::RepairHosts(files));
                self.report(&comparison, |look| render::migrate::comparison(&comparison, &heading, look)).await?;
                Ok(ExitCode::Ok)
            }
            MigrateCommand::Settle { migration, step, ruling, files, patience } => {
                #[derive(Serialize)]
                struct Settled<'a> {
                    format: u32,
                    migration: &'a str,
                    step: Option<usize>,
                    ruling: &'a str,
                }
                self.no_plan("migrate settle")?;
                let target = self.target()?;
                let (ruling, word) = if ruling.done { (Ruling::Done, "done") } else { (Ruling::NotRun, "not-run") };
                let verdict = Verdict { migration, step, ruling };
                self.state = MAYBE_NOTED;
                let files = migrations(&target, files, Some(patience));
                self.reading(backend.settle_migration(&target, &files, &verdict)).await?;
                let migration = verdict.migration;
                let what = step.map_or_else(|| migration.clone(), |step| format!("step {step} of {migration}"));
                let words = format!("Noted: {what} counts as {}.", if word == "done" { "done" } else { "not run" });
                let settled = Settled { format: FORMAT, migration: &migration, step, ruling: word };
                self.report(&settled, |look| render::note(&words, look)).await?;
                Ok(ExitCode::Ok)
            }
        }
    }

    /// Run what `goal` needs. With `--plan` it prints the engine's own plan, as the commands for Django, rustango and
    /// Cot do.
    async fn run_migrations(
        &mut self,
        target: &Target,
        files: Migrations,
        goal: Goal,
        confirm: Option<String>,
    ) -> Result<ExitCode, Failure> {
        if !self.global.plan {
            return self.change_on(target, Change::Migrate { files, goal }, confirm).await;
        }
        let plan = self.reading(self.backend.plan_migrations(target, &files, &goal)).await?;
        let heading = heading(target, &Change::Migrate { files, goal });
        self.report(&plan, |look| render::migrate::plan(&plan, &heading, look)).await?;
        match plan.refusals.is_empty() {
            true => Ok(ExitCode::Ok),
            // The object that was printed has them already.
            false if self.global.json => Ok(ExitCode::Refused),
            false => Err(Error::Refused(plan.refusals).into()),
        }
    }

    /// Every step can work and a host be behind all the same: one that went away meanwhile, or one that needs a person.
    async fn hosts_after_repair(&mut self, target: &Target, files: &Migrations) -> Result<ExitCode, Failure> {
        #[derive(Serialize)]
        struct Line<'a> {
            event: &'static str,
            #[serde(flatten)]
            now: &'a Comparison,
        }
        self.state = "Nobody looked at the hosts after the repair";
        let now = self.reading(self.backend.compare_hosts(target, files)).await.map_err(|failure| Failure {
            next: Some(
                "The repair itself is over. Run `kh migrate check` to see whether every host is up to date now.".into(),
            ),
            // Some errors have a code that says that nothing was changed.
            code: ExitCode::Failure,
            ..failure
        })?;
        self.report(&Line { event: "hosts", now: &now }, |look| render::migrate::hosts(&now, look)).await?;
        // An object that no migration made is only a remark.
        let open = now.gaps.iter().any(|gap| gap.what != What::Unmanaged);
        Ok(success_unless(open || !now.outstanding.is_empty()))
    }

    /// Read the declared schema from a file, or from standard input for `-`.
    async fn schema(&mut self, path: &Path) -> Result<String, Failure> {
        let failed = |e: io::Error| Error::Config(format!("cannot read the schema from {}: {e}", path.display()));
        if path != Path::new("-") {
            return Ok(std::fs::read_to_string(path).map_err(failed)?);
        }
        let terminal = self.terminal.clone();
        let read = async { blocking(move || terminal.read_all()).await?.map_err(failed) };
        self.reading(read).await
    }

    fn target(&self) -> CoreResult<Target> {
        self.environment.target(self.global.config.as_deref(), self.global.cluster.as_deref())
    }

    /// `--plan` promises that nothing happens.
    fn no_plan(&self, command: &str) -> Result<(), Failure> {
        if self.global.plan {
            return Err(Failure::usage(format!("`kh {command}` has no plan to show. Run it without --plan")));
        }
        Ok(())
    }

    async fn status(&mut self, target: &Target) -> Result<ExitCode, Failure> {
        let status = self.reading(self.backend.status(target)).await?;
        self.report(&status, |look| render::status::cluster(&status, look)).await?;
        Ok(success_unless(!render::status::all_answered(&status)))
    }

    /// The cluster in Docker is made to be thrown away, so there is no plan, no lock and no name to type.
    async fn local(&mut self, command: LocalCommand) -> Result<ExitCode, Failure> {
        #[derive(Serialize)]
        struct Gone<'a> {
            destroyed: &'a [&'a str],
        }
        let backend = self.backend;
        let target = config::local(self.global.cluster.as_deref());
        match command {
            LocalCommand::Status => return self.local_status(&target).await,
            LocalCommand::Up { shards, replicas, keepers, version } => {
                self.no_plan("local up")?;
                self.remark("Starting it in Docker. The first time this downloads ClickHouse.").await?;
                self.state = "It may be half started. Run `kh local up` again";
                let wanted = backend::local::Wanted { keepers, shards, replicas, version };
                self.reading(backend.local_up(&target, wanted)).await?;
                if self.global.json {
                    self.local_status(&target).await?;
                }
                self.say(&config::how_to_use(&target.cluster)?).await;
            }
            LocalCommand::Down => {
                self.no_plan("local down")?;
                let nodes = self.reading(backend.local_status(&target)).await?;
                let nodes: Vec<_> = nodes.iter().map(|local| local.node.name.as_str()).collect();
                // A run that was cut short can leave disks and networks without a node.
                let what = if nodes.is_empty() { "no node, but maybe disks".to_owned() } else { nodes.join(", ") };
                let cluster = &target.cluster;
                self.remark(&format!("This destroys the cluster `{cluster}` in Docker, with all its data: {what}."))
                    .await?;
                self.agree(consent::yes(self.global.yes, self.terminal.can_ask)).await?;
                self.state = "Some of it may be gone. Run `kh local down` again";
                self.reading(backend.local_down(&target)).await?;
                self.report(&Gone { destroyed: &nodes }, |look| render::note("It is gone.", look)).await?;
            }
        }
        Ok(ExitCode::Ok)
    }

    async fn local_status(&mut self, target: &Target) -> Result<ExitCode, Failure> {
        #[derive(Serialize)]
        struct Local<'a> {
            nodes: Vec<Node<'a>>,
        }
        #[derive(Serialize)]
        struct Node<'a> {
            node: &'a keephouse_core::Node,
            health: &'static str,
            reason: Option<&'a str>,
            http_port: Option<u16>,
            native_port: Option<u16>,
        }
        let nodes = self.reading(self.backend.local_status(target)).await?;
        let local = nodes.iter().map(|local| {
            let (health, reason) = match &local.health {
                Health::Healthy => ("healthy", None),
                Health::Unhealthy(why) => ("unhealthy", Some(why.as_str())),
                Health::Unknown(why) => ("unknown", Some(why.as_str())),
            };
            Node { node: &local.node, health, reason, http_port: local.http_port, native_port: local.native_port }
        });
        let name = target.cluster.as_str();
        self.report(&Local { nodes: local.collect() }, |look| render::local::nodes(name, &nodes, look)).await?;
        Ok(success_unless(nodes.is_empty() || nodes.iter().any(|local| local.health != Health::Healthy)))
    }

    async fn list_checks(&mut self) -> Result<ExitCode, Failure> {
        #[derive(Serialize)]
        struct Checks<'a> {
            checks: &'a [backend::doctor::Listed],
        }
        let checks = inspect::checks();
        self.report(&Checks { checks: &checks }, |look| render::doctor::checks(&checks, look)).await?;
        Ok(ExitCode::Ok)
    }

    async fn report<T: Serialize>(&mut self, value: &T, words: impl FnOnce(Look) -> String) -> Result<(), Failure> {
        let text = if self.global.json { render::json(value) } else { words(self.terminal.out_look) };
        print(&self.terminal, self.signals, self.state, &text).await
    }

    async fn reading<T>(&mut self, work: impl Future<Output = CoreResult<T>>) -> Result<T, Failure> {
        unless_stopped(self.signals, self.state, work).await?.map_err(Failure::from)
    }

    async fn change(&mut self, change: Change, confirm: Option<String>) -> Result<ExitCode, Failure> {
        let target = self.target()?;
        self.change_on(&target, change, confirm).await
    }

    async fn change_on(
        &mut self,
        target: &Target,
        change: Change,
        confirm: Option<String>,
    ) -> Result<ExitCode, Failure> {
        let backend = self.backend;
        config::check(target, &change)?;
        let progress = Arc::new(Progress::new(self.terminal.clone(), self.global.json));
        let live = Live { events: progress.clone(), stop: StopFlag::default() };
        let (prepared, preview) = self
            .reading(async {
                let prepared = backend.prepare(target, &change, live.clone()).await?;
                let preview = Preview::of(target, &change, &prepared).await?;
                Ok((prepared, preview))
            })
            .await?;
        self.show_plan(&preview).await?;
        if !preview.refusals.is_empty() {
            return Err(Error::Refused(preview.refusals).into());
        }
        if self.global.plan {
            self.say("Only the plan was asked for. Nothing was changed.").await;
            return Ok(ExitCode::Ok);
        }
        // An earlier run that died after its last step has left its lock behind. The next command would take that for a
        // sign of itself and find nothing to do either, so this one goes on and puts the lock away.
        if preview.nothing_to_do() && !preview.resumed {
            if self.global.json {
                progress.emit(Event::PlanFinished { operation: prepared.plan.operation });
            } else {
                self.say("Nothing to do.").await;
            }
            return Ok(ExitCode::Ok);
        }
        if !preview.nothing_to_do() {
            let given = Given { yes: self.global.yes, confirm };
            self.agree(consent::decide(&preview, &given, self.terminal.can_ask)).await?;
        }
        let operation = prepared.plan.operation.clone();
        let Some(prepared) = self.begin(target, &change, live, (&prepared, &preview), &progress).await? else {
            if self.global.json {
                progress.emit(Event::PlanFinished { operation });
            } else {
                self.say("Nothing is left to do: the earlier run had come to its end.").await;
            }
            return Ok(ExitCode::Ok);
        };
        let ended = execute(self.signals, &prepared, &progress).await;
        if !ended.as_ref().is_err_and(|failure| failure.left_a_step_alone) {
            let hurry = ended.as_ref().is_ok_and(|end| *end == End::CutShort);
            release(self.signals, hurry, &prepared, &progress).await;
        }
        ended.map(|_| ExitCode::Ok)
    }

    /// Take the lock and plan again. The cluster may have changed since the plan was shown, and nothing may run on a
    /// plan that nobody agreed to. `None` when an earlier run has done everything, which the provider may show late.
    async fn begin(
        &mut self,
        target: &Target,
        change: &Change,
        live: Live,
        (planned, shown): (&Prepared, &Preview),
        progress: &Progress,
    ) -> Result<Option<Prepared>, Failure> {
        let stop = live.stop.clone();
        let work = self.backend.begin(target, change, planned, live);
        tokio::pin!(work);
        // To drop the work could leave a lock behind that nobody gives back, so a first Ctrl-C waits for it.
        let begun = loop {
            tokio::select! {
                biased;
                Some(()) = self.signals.recv() => {
                    if stop.is_stopped() {
                        return Err(Failure::interrupted(MAYBE_LOCKED));
                    }
                    stop.stop();
                    let message = "stopping as soon as the lock is given back. Press Ctrl-C again to leave at once";
                    progress.emit(Event::Warning { message: message.into() });
                }
                begun = &mut work => break begun,
            }
        };
        let failure = match begun {
            Ok(prepared) if !stop.is_stopped() && !shown.nothing_to_do() && shown.is_still(&prepared) => {
                return Ok(Some(prepared));
            }
            Ok(prepared) => {
                // The plan of an operation that is over may read differently. To refuse it would send the operator to
                // run the command again, and that would do everything once more.
                let goes_on = !stop.is_stopped() && shown.resumed && prepared.resumed;
                let is_over = unless_stopped(self.signals, UNTOUCHED, async {
                    goes_on && plan::is_done(&prepared).await && prepared.cx.lease.finished().await.is_ok()
                });
                let is_over = is_over.await;
                release(self.signals, false, &prepared, progress).await;
                if is_over? {
                    return Ok(None);
                }
                plan::changed().into()
            }
            Err(error) => error,
        };
        Err(if stop.is_stopped() { Failure::interrupted(UNTOUCHED) } else { failure.into() })
    }

    /// Nothing may run on a plan that nobody could read, so here even a reader who left is a failure.
    async fn show_plan(&mut self, preview: &Preview) -> Result<(), Failure> {
        #[derive(Serialize)]
        struct Line<'a> {
            event: &'static str,
            #[serde(flatten)]
            preview: &'a Preview,
            confirm: Option<&'a str>,
        }
        let text = if self.global.json {
            render::json(&Line { event: "plan", preview, confirm: preview.name_to_confirm() })
        } else {
            render::plan(preview, self.terminal.out_look)
        };
        self.must_print(&text).await
    }

    async fn must_print(&mut self, text: &str) -> Result<(), Failure> {
        unless_stopped(self.signals, self.state, self.terminal.out(text)).await?.map_err(|e| cannot_print(&e))
    }

    /// What people have to know before it goes on.
    async fn remark(&mut self, text: &str) -> Result<(), Failure> {
        if self.global.json {
            return Ok(());
        }
        self.must_print(&render::note(text, self.terminal.out_look)).await
    }

    /// A closing remark for people. Losing it loses nothing.
    async fn say(&mut self, text: &str) {
        if !self.global.json {
            let text = format!("\n{}", render::note(text, self.terminal.out_look));
            last_words(self.signals, false, self.terminal.out(&text)).await;
        }
    }

    async fn agree(&mut self, decision: Result<Decision, Refusal>) -> Result<(), Failure> {
        let Decision::Ask(question) = decision.map_err(Error::from)? else { return Ok(()) };
        self.must_print(&format!("\n{}", question.prompt())).await?;
        let terminal = self.terminal.clone();
        let failed = |e| Error::Other(format!("cannot read the answer: {e}").into());
        let answer = self.reading(async { blocking(move || terminal.read_line()).await?.map_err(failed) }).await;
        if !matches!(answer, Ok(Some(_))) {
            // The prompt still holds the line.
            self.terminal.queue("\n");
        }
        question.accept(answer?.as_deref()).map_err(Error::from)?;
        Ok(())
    }
}

/// How a plan ended whose steps are all done.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// And its end was written down.
    Whole,
    /// Somebody pressed Ctrl-C twice and did not wait for that.
    CutShort,
}

/// Run the plan. The first Ctrl-C ends it after the running step, the second one at once.
async fn execute(
    signals: &mut UnboundedReceiver<()>,
    prepared: &Prepared,
    progress: &Progress,
) -> Result<End, Failure> {
    let Prepared { plan, cx, .. } = prepared;
    let work = plan.execute(cx);
    tokio::pin!(work);
    loop {
        tokio::select! {
            // Look for a Ctrl-C first, also before the plan begins.
            biased;
            Some(()) = signals.recv() => {
                let at_once = cx.stop.is_stopped();
                let reached = progress.reached();
                let message = match (progress.running(), plan.steps.get(reached)) {
                    (Some(step), _) if at_once => return Err(Failure::left(&step)),
                    (Some(step), _) => format!("stopping after this step: {step}"),
                    // Between two steps the plan only looks at the cluster, which can take minutes, so drop it.
                    (None, _) if reached == 0 => return Err(Failure::interrupted(UNTOUCHED)),
                    (None, Some(next)) => return Err(Error::Stopped { next: next.id().to_owned() }.into()),
                    // Nothing is left to continue. To run the command again would do everything once more.
                    (None, None) if at_once => {
                        let message = "the end of the operation could not be written down: stopped on request";
                        progress.emit(Event::Warning { message: message.into() });
                        progress.emit(Event::PlanFinished { operation: plan.operation.clone() });
                        return Ok(End::CutShort);
                    }
                    (None, None) => "all steps are done, and that is being written down".into(),
                };
                cx.stop.stop();
                progress.emit(Event::Warning { message: format!("{message}. Press Ctrl-C again to leave at once") });
            }
            result = &mut work => {
                return match result {
                    Ok(()) => Ok(End::Whole),
                    Err(error) => Err(Failure::while_running(&error, progress.step_failed())),
                };
            }
        }
    }
}

/// Give the lock back. If that fails the next command only has to wait, so it does not change how this one ended.
async fn release(signals: &mut UnboundedReceiver<()>, hurry: bool, prepared: &Prepared, progress: &Progress) {
    let why = match last_words(signals, hurry, prepared.cx.lease.release()).await {
        Some(Ok(())) => return,
        Some(Err(error)) => brief(error),
        None => "stopped on request".into(),
    };
    let message = format!("the lock could not be given back; the next command waits a minute for it ({why})");
    progress.emit(Event::Warning { message });
}

/// Doubt is not success.
fn success_unless(doubt: bool) -> ExitCode {
    if doubt { ExitCode::Failure } else { ExitCode::Ok }
}

/// Wait for something that would hold up everything else, such as a person.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> CoreResult<T> {
    tokio::task::spawn_blocking(work).await.map_err(|e| Error::Other(Box::new(e)))
}

fn heading(target: &Target, change: &Change) -> String {
    format!("Plan for cluster {}: {}", target.cluster, plan::title(change))
}

fn service(keeper: bool) -> Service {
    if keeper { Service::Keeper } else { Service::Server }
}

fn place(target: &Target, at: At, of: Option<Of>) -> CoreResult<BackupPlace> {
    let location = at.location.or_else(|| target.config.backups.clone());
    let location = location.ok_or_else(|| {
        let setting = config::setting(target, "backups");
        Error::Config(format!(
            "nothing says where the backups are: give --location s3://bucket/folder, or set {setting}"
        ))
    })?;
    let cluster = of.and_then(|of| of.from_cluster).map_or_else(|| target.cluster.clone(), ClusterName::new);
    Ok(BackupPlace { location, cluster })
}

fn migrations(target: &Target, files: Files, patience: Option<Patience>) -> Migrations {
    let Files { folder: Dir { dir }, database } = files;
    let database = database.or_else(|| target.config.database.clone());
    let (wait, leave_behind) = patience.map_or((None, vec![]), |p| (p.wait, p.leave_behind));
    Migrations { dir, database, wait: wait.map(Duration::from_secs), leave_behind }
}

fn up_to(migration: Option<String>) -> Goal {
    migration.map_or(Goal::Latest, Goal::Through)
}

/// The engine also works for Django, where the answer to a question is not a flag.
fn with_the_flags(error: Error) -> Error {
    let Error::Refused(mut refusals) = error else { return error };
    for refusal in refusals.iter_mut().filter(|refusal| refusal.rule == "question") {
        refusal.fix = refusal.fix.take().map(|fix| format!("{fix}, with --renamed or --dropped"));
    }
    Error::Refused(refusals)
}

#[cfg(test)]
extern crate self as keephouse_cli; // The made-up cluster calls this crate what the tests outside call it.

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;

    #[tokio::test]
    async fn a_ctrl_c_that_came_first_counts_even_if_the_work_is_done() {
        let (keyboard, mut signals) = unbounded_channel();
        assert_eq!(unless_stopped(&mut signals, "x", async { 1 }).await, Ok(1));
        keyboard.send(()).unwrap();
        assert_eq!(unless_stopped(&mut signals, "x", async { 1 }).await, Err(Failure::interrupted("x")));
    }

    /// The operator can press it after the plan was printed and before the first step. No wait falls between the two, so
    /// only a test from inside can hit that moment.
    #[tokio::test]
    async fn a_ctrl_c_just_before_the_first_step_counts() {
        let backend = common::FakeBackend::replacement();
        let terminal = Terminal::new(Box::new(io::empty()), Box::new(io::sink()), Box::new(io::sink()));
        let progress = Arc::new(Progress::new(Arc::new(terminal), false));
        let live = Live { events: progress.clone(), stop: StopFlag::default() };
        let prepared = backend.prepare(&config::local(None), &Change::Abandon, live).await.unwrap();
        let (keyboard, mut signals) = unbounded_channel();
        keyboard.send(()).unwrap();
        let failure = execute(&mut signals, &prepared, &progress).await.unwrap_err();
        assert_eq!(failure, Failure::interrupted(UNTOUCHED));
        assert!(backend.ran().is_empty(), "{:?}", backend.ran());
    }
}
