//! What the migrations of the framework and those of ClickHouse need of each other. A migration of the framework is known
//! by its token, `<framework>:<app>:<name>`, and one of ClickHouse by the name of its file, which holds no `:`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use keephouse_core::Refusal;
use keephouse_core::check::{Finding, Severity};
use keephouse_migrate::Set;
use keephouse_migrate::report::{Plan, Wait};

use crate::App;

/// The rule of the engine for what is applied outside of ClickHouse.
const WAITS: &str = "waits-for-outside";

impl App {
    #[must_use]
    pub fn token(&self, app: &str, migration: &str) -> String {
        format!("{}:{app}:{migration}", self.name)
    }

    fn is_ours(&self, token: &str) -> bool {
        token.split_once(':').is_some_and(|(name, _)| name == self.name)
    }

    /// The requirements that are about migrations of the framework.
    pub fn ours<'a>(&self, waits_for: &'a [String]) -> impl Iterator<Item = &'a String> {
        waits_for.iter().filter(|token| self.is_ours(token))
    }

    /// Whether any ClickHouse migration waits for one of the framework's.
    #[must_use]
    pub fn is_wanted(&self, set: &Set) -> bool {
        set.migrations.iter().any(|m| self.ours(&m.waits_for).next().is_some())
    }

    /// What files wait for and is not among the `known` tokens.
    #[must_use]
    pub fn not_there(&self, set: &Set, known: &BTreeSet<String>) -> BTreeSet<String> {
        set.migrations.iter().flat_map(|m| self.ours(&m.waits_for)).filter(|t| !known.contains(*t)).cloned().collect()
    }

    /// The same as refusals.
    #[must_use]
    pub fn unknown(&self, set: &Set, known: &BTreeSet<String>) -> Vec<Refusal> {
        let refuse = |token: String| {
            let app = token.rsplit_once(':').map_or("", |(app, _)| app).to_owned() + ":";
            let mut near: Vec<&str> = known.iter().map(String::as_str).filter(|name| name.starts_with(&app)).collect();
            if near.is_empty() {
                near = known.iter().map(String::as_str).collect();
            }
            Refusal::new("missing-requirement", format!("this project has no migration {token}"))
                .with_fix(format!("There are {}", near.join(", ")))
        };
        self.not_there(set, known).into_iter().map(refuse).collect()
    }

    /// Which of the ClickHouse migrations `ids` need one of the framework's that is not among the `applied`.
    pub fn waits<'a>(
        &self,
        set: &Set,
        ids: impl IntoIterator<Item = &'a String>,
        applied: &BTreeSet<String>,
    ) -> Vec<Wait> {
        let migrations = ids.into_iter().filter_map(|id| set.find(id));
        let wait = |id: &String, token: &String| Wait { migration: id.clone(), requires: token.clone() };
        migrations
            .flat_map(|m| self.ours(&m.waits_for).filter(|t| !applied.contains(*t)).map(|t| wait(&m.id, t)))
            .collect()
    }

    /// The engine only knows that nobody has said that a requirement is met. For one of ours the ledger of the framework
    /// was read, and `refuse` says what to do.
    pub fn explain(&self, plan: &mut Plan, refuse: impl Fn(&Plan, &Wait) -> Refusal) {
        // The engine says one for each, in this order.
        let mut waits = plan.waits.iter();
        let explained = |refusal: &Refusal| {
            let wait = if refusal.rule == WAITS { waits.next() } else { None };
            wait.filter(|wait| self.is_ours(&wait.requires)).map_or_else(|| refusal.clone(), |wait| refuse(plan, wait))
        };
        plan.refusals = plan.refusals.iter().map(explained).collect();
    }
}

/// `where_` says where it is not applied, if that is not everywhere.
#[must_use]
pub fn waiting(wait: &Wait, where_: &str, fix: String) -> Refusal {
    let reason = format!("{} requires {}, which is not applied{where_}", wait.migration, wait.requires);
    Refusal::new(WAITS, reason).with_fix(fix)
}

/// A migration that is applied without what it needs from the other side.
#[must_use]
pub fn gone(severity: Severity, subject: &str, needed: &str, fix: String) -> Finding {
    Finding {
        check: "migrations/requirement-gone".into(),
        severity,
        subject: subject.to_owned(),
        message: format!("{subject} is applied, and {needed}, which it needs, is not"),
        evidence: Vec::new(),
        fix: Some(fix),
    }
}

/// From one migration to one that has to run before it.
#[derive(Debug, Clone)]
pub struct Step {
    pub how: &'static str,
    pub to: String,
}

/// Migrations that wait for each other, also with others of both sides in between. `gated` are the tokens of those with
/// a gate, and `before` says what has to run before a migration of either side.
pub fn circles(gated: impl IntoIterator<Item = String>, before: impl Fn(&str) -> Vec<Step>) -> Vec<Refusal> {
    let mut known = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    for token in gated {
        let Some(circle) = circle(&token, &before, &mut known) else { continue };
        // Every gate in it finds the same one.
        if seen.insert(circle.iter().map(|step| step.to.clone()).collect::<BTreeSet<_>>()) {
            let steps = circle.iter().map(|step| format!("{} {}", step.how, step.to)).collect::<Vec<_>>();
            let reason = format!("{token} {}", steps.join(", which "));
            found.push(Refusal::new("circle", reason).with_fix("Take one of these requirements away"));
        }
    }
    found
}

/// The shortest way from `start` back to itself.
fn circle(
    start: &str,
    before: &impl Fn(&str) -> Vec<Step>,
    known: &mut BTreeMap<String, Vec<Step>>,
) -> Option<Vec<Step>> {
    let mut open = VecDeque::from([(start.to_owned(), Vec::new())]);
    let mut seen = BTreeSet::new();
    while let Some((at, way)) = open.pop_front() {
        for step in known.entry(at.clone()).or_insert_with(|| before(&at)) {
            let further = || way.iter().chain([&*step]).cloned().collect::<Vec<Step>>();
            if step.to == start {
                return Some(further());
            }
            if seen.insert(step.to.clone()) {
                open.push_back((step.to.clone(), further()));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use keephouse_migrate::Source;

    use super::*;
    use crate::app::tests::SHOP;

    fn set(files: &[(&str, &str)]) -> Set {
        let folder = tempfile::tempdir().unwrap();
        for (name, requires) in files {
            let text = format!("-- requires: {requires}\nCREATE TABLE t{name} (a UInt8) ENGINE = Memory;");
            std::fs::write(folder.path().join(format!("{name}.sql")), text).unwrap();
        }
        Set::read(&[Source { scope: None, folder: folder.path().to_owned() }]).unwrap()
    }

    #[test]
    fn requirements_of_other_programs_are_not_ours() {
        let app = |name| App { name, ..SHOP };
        let files = set(&[("1_a", "cot:shop:1, rustango:shop:2")]);
        let none = BTreeSet::new();
        assert!(app("cot").is_wanted(&files) && app("rustango").is_wanted(&files) && !app("shop").is_wanted(&files));
        assert_eq!(app("cot").not_there(&files, &none), ["cot:shop:1".to_owned()].into());
        let waits = app("rustango").waits(&files, [&"1_a".to_owned(), &"2_b".to_owned()], &none);
        assert_eq!(waits, [Wait { migration: "1_a".into(), requires: "rustango:shop:2".into() }]);
        assert_eq!(app("rustango").waits(&files, [&"1_a".to_owned()], &["rustango:shop:2".to_owned()].into()), []);
    }

    #[test]
    fn a_name_that_nobody_has_is_refused_with_those_of_its_app() {
        let app = App { name: "cot", ..SHOP };
        let known = ["cot:audit:1", "cot:shop:1", "cot:shop:2"].map(str::to_owned).into();
        let text = |requires: &str| {
            let found = app.unknown(&set(&[("1_a", requires)]), &known);
            found.iter().map(ToString::to_string).collect::<Vec<_>>()
        };
        assert_eq!(text("cot:shop:2"), [""; 0]);
        let says = "this project has no migration cot:shop:3 [missing-requirement]. There are cot:shop:1, cot:shop:2";
        assert_eq!(text("cot:shop:3"), [says]);
        assert!(text("cot:crm:1")[0].ends_with("There are cot:audit:1, cot:shop:1, cot:shop:2"));
    }

    #[test]
    fn only_our_requirements_are_explained_and_each_gets_its_own_text() {
        let engine = |id: &str, token: &str| {
            Refusal::new(WAITS, format!("{id} requires {token}, and nobody has said that it is applied"))
        };
        let wait = |id: &str, token: &str| Wait { migration: id.into(), requires: token.into() };
        let pairs = [("2_b", "rustango:shop:1"), ("2_b", "cot:shop:1"), ("3_c", "cot:shop:2")];
        let mut plan = Plan {
            format: 1,
            cluster: None,
            database: "shop".into(),
            hosts: Vec::new(),
            direction: keephouse_migrate::Direction::Up,
            migrations: Vec::new(),
            refusals: vec![Refusal::new("out-of-order", "2_b comes before 3_c")],
            waits: pairs.map(|(id, token)| wait(id, token)).into(),
            warnings: Vec::new(),
        };
        plan.refusals.extend(pairs.map(|(id, token)| engine(id, token)));
        App { name: "cot", ..SHOP }.explain(&mut plan, |_, wait| waiting(wait, " for big", "Run it".into()));
        let all: Vec<String> = plan.refusals.iter().map(|refusal| refusal.reason.clone()).collect();
        assert_eq!(
            all,
            [
                "2_b comes before 3_c",
                "2_b requires rustango:shop:1, and nobody has said that it is applied",
                "2_b requires cot:shop:1, which is not applied for big",
                "3_c requires cot:shop:2, which is not applied for big",
            ]
        );
    }

    #[test]
    fn the_shortest_circle_is_found_and_said_once() {
        let steps = |name: &str| -> Vec<Step> {
            let to: &[&str] = match name {
                "a" => &["b", "x"],
                "b" => &["c"],
                "c" => &["d"],
                "d" | "x" => &["a"],
                "lonely" => &["a"],
                _ => &[],
            };
            to.iter().map(|to| Step { how: "waits for", to: (*to).to_owned() }).collect()
        };
        let found = circles(["a", "x", "lonely"].map(str::to_owned), steps);
        let found: Vec<String> = found.iter().map(ToString::to_string).collect();
        assert_eq!(found, ["a waits for x, which waits for a [circle]. Take one of these requirements away"]);
    }
}
