//! What a change will do, and what it will not, worked out before anyone is asked to agree.

use keephouse_core::plan::{Danger, StepState};
use keephouse_core::{Node, Refusal, Result};
use serde::Serialize;

use crate::backend::migrate::{Gap, Goal, Plan};
use crate::backend::nodes::{NewRoles, Restart, Service};
use crate::backend::{Change, Details, Prepared, Target};

/// A plan as it is shown, before anything ran.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Preview {
    pub cluster: String,
    /// Two files can both define a cluster with this name, so show which one was read.
    pub config_file: Option<String>,
    pub change: String,
    pub node: Option<Node>,
    /// It goes on where an earlier run stopped.
    pub resumed: bool,
    pub steps: Vec<StepPreview>,
    pub details: Option<Details>,
    pub will_not: Vec<String>,
    /// Losses the operator accepted with a flag.
    pub accepted: Vec<String>,
    /// Why the first step cannot start.
    pub refusals: Vec<Refusal>,
    /// What the operator types to agree to a step that cannot be undone.
    #[serde(skip)]
    pub subject: String,
    /// It ends another operation, wherever that has stopped.
    #[serde(skip)]
    pub gives_up: bool,
    /// What all steps together take away for good, although none of them alone destroys anything.
    #[serde(skip)]
    pub no_way_back: Option<&'static str>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StepPreview {
    pub id: String,
    pub title: String,
    pub danger: Danger,
    pub state: StepOutlook,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum StepOutlook {
    Done,
    Ready,
    Blocked,
    /// Depends on the steps before it, so its state now says nothing.
    Later,
}

impl Preview {
    /// Ask the steps, in order, whether they are done. Stop at the first that is not: a later step may look done or
    /// blocked only because the ones before it have not run.
    pub async fn of(target: &Target, change: &Change, prepared: &Prepared) -> Result<Self> {
        let mut steps = Vec::with_capacity(prepared.plan.steps.len());
        let mut refusals = Vec::new();
        let mut looking = true;
        for step in &prepared.plan.steps {
            let state = if looking {
                match step.state(&prepared.cx).await? {
                    StepState::Done => StepOutlook::Done,
                    StepState::Ready => StepOutlook::Ready,
                    StepState::Blocked(why) => {
                        refusals = why;
                        StepOutlook::Blocked
                    }
                }
            } else {
                StepOutlook::Later
            };
            looking = state == StepOutlook::Done;
            steps.push(StepPreview { id: step.id().to_owned(), title: step.title(), danger: step.danger(), state });
        }
        Ok(Self {
            cluster: target.cluster.to_string(),
            config_file: target.config_file.as_ref().map(|path| path.display().to_string()),
            change: title(change),
            node: prepared.node.clone(),
            resumed: prepared.resumed,
            steps,
            details: prepared.details.clone(),
            will_not: prepared.plan.will_not.clone(),
            accepted: accepted(change),
            refusals,
            subject: subject(target, change, prepared).to_owned(),
            gives_up: matches!(change, Change::Abandon),
            no_way_back: no_way_back(change),
        })
    }

    /// Whether `prepared` is the plan that was shown. What is done by now does not count: consent covers a step that
    /// has to run again, as [`Preview::danger`] says.
    ///
    /// When both go on where an earlier run stopped, or give it up, the provider may have shown only now what that run
    /// did last. Then steps that it has done may be missing, the checks may be others, because they change nothing, a
    /// machine that is gone is not described any more, and a title may say what is known now. Nothing may be there that
    /// was not shown, and a step that destroys something needs the same words, which say what that is.
    pub fn is_still(&self, prepared: &Prepared) -> bool {
        let about = |node: &Option<Node>| node.as_ref().map(|n| (n.id.clone(), n.name.clone()));
        let is_same = about(&self.node) == about(&prepared.node) && self.will_not == prepared.plan.will_not;
        let goes_on = self.resumed && prepared.resumed || self.gives_up;
        let is_same_name = self.node.iter().zip(&prepared.node).all(|(shown, now)| shown.name == now.name);
        let counts = |danger: Danger| !goes_on || danger != Danger::None;
        let words = |title: String, danger: Danger| (!goes_on || danger == Danger::Destructive).then_some(title);
        let shown = self.steps.iter().filter(|s| counts(s.danger));
        let shown: Vec<_> = shown.map(|s| (s.id.as_str(), words(s.title.clone(), s.danger), s.danger)).collect();
        let steps = prepared.plan.steps.iter().filter(|s| counts(s.danger()));
        let steps: Vec<_> = steps.map(|s| (s.id(), words(s.title(), s.danger()), s.danger())).collect();
        let mut left = shown.iter();
        (is_same && steps.len() == shown.len() || goes_on && is_same_name)
            && same_statements(self.details.as_ref(), prepared.details.as_ref())
            && steps.iter().all(|step| left.any(|shown| shown == step))
    }

    pub fn nothing_to_do(&self) -> bool {
        self.steps.iter().all(|s| s.state == StepOutlook::Done)
    }

    /// The worst step in the plan, or what all of them do together. Steps that are done count too: the cluster can
    /// change while someone reads the plan, and then such a step would run after all.
    pub fn danger(&self) -> Danger {
        match self.steps.iter().map(|s| s.danger).max().unwrap_or(Danger::None) {
            Danger::None => Danger::None,
            _ if self.no_way_back.is_some() => Danger::Destructive,
            danger => danger,
        }
    }

    /// The value `--confirm` needs, when the plan needs one.
    pub fn name_to_confirm(&self) -> Option<&str> {
        (self.danger() == Danger::Destructive).then_some(self.subject.as_str())
    }
}

/// Whether nothing of a plan is left. When a step cannot say, something may be.
pub async fn is_done(prepared: &Prepared) -> bool {
    for step in &prepared.plan.steps {
        if !matches!(step.state(&prepared.cx).await, Ok(StepState::Done)) {
            return false;
        }
    }
    true
}

fn no_way_back(change: &Change) -> Option<&'static str> {
    match change {
        Change::FinishUpgrade { .. } => Some("there is no way back to the old version after this"),
        // An older one cannot read what a newer one has written, and it writes from its first moment on.
        Change::Upgrade { service: Service::Keeper, .. } => {
            Some("there is no way back to an older version of Keeper after this")
        }
        _ => None,
    }
}

/// What a change is about, as [`Prepared::node`] says.
fn subject<'a>(target: &'a Target, change: &'a Change, prepared: &'a Prepared) -> &'a str {
    match (&prepared.node, &prepared.details, change) {
        (Some(node), ..) => name(node),
        (None, Some(Details::Migrations(plan)), _) => &plan.database,
        (None, Some(Details::Hosts(comparison)), _) => &comparison.database,
        (None, _, Change::RemoveNode { node, .. }) => node,
        (None, ..) => target.cluster.as_str(),
    }
}

/// A machine may have no name.
fn name(node: &Node) -> &str {
    if node.name.is_empty() { node.id.as_str() } else { &node.name }
}

/// Whether two looks at the migrations would run the same. The titles of the steps do not show every change of a file,
/// and what something costs may change without making another plan of it.
fn same_statements(shown: Option<&Details>, now: Option<&Details>) -> bool {
    let steps = |plan: &Plan| -> Vec<_> {
        let steps = plan.migrations.iter().flat_map(|m| m.steps.iter().map(move |s| (&m.id, s.step, &s.fingerprint)));
        steps.map(|(id, step, fingerprint)| (id.clone(), step, fingerprint.clone())).collect()
    };
    match (shown, now) {
        (None, None) => true,
        (Some(Details::Backup { name: shown }), Some(Details::Backup { name: now })) => shown == now,
        (Some(Details::Version { version: shown }), Some(Details::Version { version: now })) => shown == now,
        (Some(Details::Migrations(shown)), Some(Details::Migrations(now))) => {
            (shown.direction, &shown.database) == (now.direction, &now.database) && steps(shown) == steps(now)
        }
        (Some(Details::Hosts(shown)), Some(Details::Hosts(now))) => {
            let repair = |gap: &Gap| (gap.host.clone(), gap.object.clone(), gap.remedy.clone());
            shown.database == now.database && shown.gaps.iter().map(repair).eq(now.gaps.iter().map(repair))
        }
        _ => false,
    }
}

/// Nothing may run on a plan that nobody agreed to.
pub fn changed() -> Refusal {
    let reason = "the cluster changed after the plan was shown, and the plan with it. Nothing was changed";
    Refusal::new("plan-changed", reason).with_fix("Run the command again to see the new plan")
}

/// The change in a few words, to follow "Plan for cluster prod:".
pub fn title(change: &Change) -> String {
    match change {
        Change::ReplaceNode { node, .. } => format!("replace node {node}"),
        Change::AddNode(NewRoles::Server { shard }) => format!("add a replica to shard {shard}"),
        Change::AddNode(NewRoles::Keeper) => "add a member to Keeper".into(),
        Change::AddNode(NewRoles::Both { shard }) => {
            format!("add a node that is a replica of shard {shard} and a member of Keeper")
        }
        Change::RemoveNode { node, .. } => format!("remove node {node}"),
        Change::Restart(Restart { service, node: Some(node), .. }) => format!("restart {} on {node}", word(*service)),
        Change::Restart(Restart { service, node: None, .. }) => format!("restart {} on every node", word(*service)),
        Change::Upgrade { service, version, downgrade: false, .. } => {
            format!("upgrade {} to {version}", word(*service))
        }
        Change::Upgrade { service, version, downgrade: true, .. } => {
            format!("take {} back to {version}", word(*service))
        }
        Change::FinishUpgrade { .. } => "finish the upgrade of ClickHouse".into(),
        Change::Abandon => "give up the operation that is not finished".into(),
        Change::CreateBackup { place, kind } => format!("make a backup, {kind}, in {}", place.location),
        Change::RestoreBackup { place, backup, wanted } => {
            let tables: Vec<_> = wanted.tables.iter().map(|(database, table)| format!("{database}.{table}")).collect();
            let what = if tables.is_empty() { backup.clone() } else { format!("{} of {backup}", tables.join(", ")) };
            format!("restore {what} from the backups of {} in {}", place.cluster, place.location)
        }
        Change::PruneBackups { place, keep } => {
            format!("delete all but the {keep} newest full backups in {}", place.location)
        }
        Change::Migrate { files, goal } => match goal {
            Goal::Latest => format!("run the pending migrations in {}", files.dir.display()),
            Goal::Through(id) => format!("run the pending migrations in {} up to {id}", files.dir.display()),
            Goal::Revert(id) => format!("take back {id} and what needs it"),
        },
        Change::RepairHosts(files) => {
            format!("bring hosts up to date with the migrations in {}", files.dir.display())
        }
        Change::LocalUp(wanted) => {
            let given = [
                wanted.shards.map(|n| format!(" --shards {n}")),
                wanted.replicas.map(|n| format!(" --replicas {n}")),
                wanted.keepers.map(|n| format!(" --keepers {n}")),
                wanted.version.as_ref().map(|v| format!(" --version {v}")),
            ];
            let given: String = given.into_iter().flatten().collect();
            format!("start it in Docker{}{given}", if given.is_empty() { "" } else { " with" })
        }
        Change::LocalDown => "destroy it and its data in Docker".into(),
    }
}

fn word(service: Service) -> &'static str {
    match service {
        Service::Server => "ClickHouse",
        Service::Keeper => "Keeper",
    }
}

fn accepted(change: &Change) -> Vec<String> {
    let mut accepted = Vec::new();
    match change {
        Change::ReplaceNode { node, policy } | Change::RemoveNode { node, policy } => {
            if policy.accept_unknown_parts {
                accepted.push(format!("{node} may hold data that no other replica has. If so, it is lost."));
            }
            if policy.accept_lost_parts > 0 {
                let parts = policy.accept_lost_parts;
                accepted.push(format!("Up to {parts} data part(s) that the other replicas still wait for are lost."));
            }
            if policy.accept_unreplicated_loss {
                accepted.push(format!("Tables that only {node} has are lost."));
            }
        }
        Change::Restart(Restart { accept_outage, .. }) | Change::FinishUpgrade { accept_outage } if *accept_outage => {
            accepted.push(OUTAGE.into());
        }
        Change::Upgrade { downgrade, accept_outage, .. } => {
            if *downgrade {
                accepted.push("The older version may not read everything that the newer one wrote.".into());
            }
            if *accept_outage {
                accepted.push(OUTAGE.into());
            }
        }
        Change::RestoreBackup { wanted, .. } if wanted.into_tables_with_rows => {
            accepted.push("Rows that are in the backup and in a table already are there twice.".into());
        }
        Change::Migrate { files, .. } | Change::RepairHosts(files) => {
            accepted.extend(
                files.leave_behind.iter().map(|host| {
                    format!("{host} misses this. `kh migrate repair` brings it up to date when it is back.")
                }),
            );
        }
        _ => {}
    }
    accepted
}

const OUTAGE: &str = "Nobody can read rows that are on one server only while it restarts.";
