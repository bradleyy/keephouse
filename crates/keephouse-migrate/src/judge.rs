//! What became of a statement, from what the servers show. Nothing here asks or changes anything.

use std::collections::{BTreeMap, BTreeSet};

use crate::action::{Action, Change, Name, Reach};
use crate::changes::Net;
use crate::cluster::{Host, Task};
use crate::facts::{Before, Facts, Object, Trace, failing, server_problem};
use crate::report::{How, Problem};
use crate::route::{Route, label};

/// What came back when the statement was sent to a host.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum Reply {
    /// Nothing. Or it was an earlier run that sent it.
    #[default]
    None,
    Yes,
    No(Problem),
}

pub(crate) struct Case<'a> {
    pub action: &'a Action,
    pub route: &'a Route,
    pub before: &'a [Before],
    /// Sending it again does no harm.
    pub harmless: bool,
    pub tag: &'a str,
    pub hosts: &'a [Host],
    /// By host, in the same order.
    pub now: &'a [Result<Facts, String>],
    /// What the queue of ON CLUSTER has, by `host:port`. Empty if the statement is not there.
    pub tasks: &'a BTreeMap<String, Task>,
    /// By host. For [`Route::Once`] and [`Route::Queue`] all hosts have the same.
    pub replies: &'a [Reply],
    /// A statement whose reply was lost could still be on its way to a server.
    pub in_flight: bool,
    /// It may have gone to a host that is left behind now: an earlier run sent it, or a load balancer.
    pub sent_anywhere: bool,
    /// By host: mutations of this step that were seen at work and not seen to end.
    pub unfinished: &'a [BTreeSet<String>],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    Done {
        how: How,
        unchecked: Vec<String>,
    },
    /// `working` when a server says that it is at work on it. Otherwise patience has an end.
    Wait {
        why: String,
        working: bool,
    },
    /// A mutation fails again and again.
    Failing(Problem),
    /// It changed nothing on any host, and the server's reason if it gave one.
    NotRun(Option<Problem>),
    /// Some hosts have it and these do not.
    Partly {
        lacking: Vec<usize>,
        problem: Option<Problem>,
    },
    /// The query log is needed.
    Trace,
    Unclear(Problem),
}

/// What one host shows.
enum Effect {
    Yes(How),
    No(Option<Problem>),
    Wait { why: String, working: bool },
    Failing(Problem),
    Trace,
    Unclear(Problem),
}

impl Case<'_> {
    pub fn judge(&self) -> Verdict {
        let names: Vec<String> = self.hosts.iter().map(label).collect();
        let answered = || self.now.iter().zip(&names).filter_map(|(now, name)| Some((now.as_ref().ok()?, name)));
        if let Some((_, name)) = answered().find(|(facts, _)| facts.running) {
            return Verdict::Wait { why: format!("{name} is at work on it"), working: true };
        }
        let silent: Vec<&str> = (self.hosts.iter().zip(self.now).zip(&names))
            .filter(|((host, now), _)| !host.left_behind && now.is_err())
            .map(|(_, name)| name.as_str())
            .collect();

        let mut effects = Vec::new();
        if self.shows() || *self.route == Route::Queue {
            for (index, host) in self.hosts.iter().enumerate() {
                if let (false, Ok(facts)) = (host.left_behind, &self.now[index]) {
                    effects.push((index, self.on_host(index, facts)));
                }
            }
        } else if let Route::Hosts { hosts } = self.route {
            for index in (0..names.len()).filter(|index| hosts.contains(&names[*index])) {
                if let Ok(facts) = &self.now[index] {
                    effects.push((index, self.by_evidence(&[facts], &self.replies[index])));
                }
            }
        } else {
            let all: Vec<&Facts> = answered().map(|(facts, _)| facts).collect();
            let reply = self.replies.first().unwrap_or(&Reply::None);
            // The one host that is away may be the one that ran it.
            if silent.is_empty() || matches!(reply, Reply::Yes) {
                effects.push((0, self.by_evidence(&all, reply)));
            }
        }
        self.combine(effects, &names, &silent)
    }

    fn combine(&self, effects: Vec<(usize, Effect)>, names: &[String], silent: &[&str]) -> Verdict {
        let mut lacking = Vec::new();
        let (mut how, mut problem, mut wait, mut unclear, mut trace) = (None, None, None, None, false);
        for (index, effect) in effects {
            let named = |why: String| if self.hosts.len() == 1 { why } else { format!("{}: {why}", names[index]) };
            match effect {
                Effect::Failing(problem) => return Verdict::Failing(problem),
                Effect::Yes(this) => how = Some(this),
                Effect::No(why) => {
                    lacking.push(index);
                    problem = problem.or(why);
                }
                // Work in progress says more than a host that is merely silent about it.
                Effect::Wait { why, working } => {
                    if wait.as_ref().is_none_or(|(_, before)| working && !before) {
                        wait = Some((named(why), working));
                    }
                }
                Effect::Trace => trace = true,
                Effect::Unclear(why) => unclear = Some(why),
            }
        }
        if let Some((why, working)) = wait {
            return Verdict::Wait { why, working };
        }
        if !silent.is_empty() {
            return Verdict::Wait { why: format!("no answer from {}", silent.join(", ")), working: false };
        }
        if trace {
            return Verdict::Trace;
        }
        if let Some(why) = unclear {
            return Verdict::Unclear(why);
        }
        let nothing = how.is_none() && problem.is_none();
        if let Some(host) = self.away().filter(|_| nothing || matches!(self.route, Route::Hosts { .. })) {
            // Harmless, so it can start anew with the hosts that are there.
            return if self.harmless {
                Verdict::NotRun(None)
            } else {
                Verdict::Unclear(unknown(&format!("{host} was left behind, and it may have run the statement")))
            };
        }
        if self.in_flight && problem.is_none() && (how.is_none() || !lacking.is_empty()) {
            let why = "the connection broke, and the statement may still be on its way".into();
            return Verdict::Wait { why, working: true };
        }
        match how {
            Some(how) if lacking.is_empty() => {
                let left = self.hosts.iter().zip(names).filter(|(host, _)| host.left_behind);
                Verdict::Done { how, unchecked: left.map(|(_, name)| name.clone()).collect() }
            }
            Some(_) => Verdict::Partly { lacking, problem },
            None => Verdict::NotRun(problem),
        }
    }

    /// A host that is left behind and may have run a statement that nothing else shows.
    fn away(&self) -> Option<String> {
        let given = |host: &Host| match self.route {
            Route::Queue => false,
            Route::Once => self.sent_anywhere,
            Route::Hosts { hosts } => hosts.contains(&label(host)),
        };
        self.hosts.iter().find(|host| !self.shows() && host.left_behind && given(host)).map(label)
    }

    /// The live state shows whether it happened.
    fn shows(&self) -> bool {
        !matches!(self.action, Action::Insert { .. } | Action::Run { .. } | Action::Rebuild { .. })
    }

    fn on_host(&self, index: usize, now: &Facts) -> Effect {
        let label = label(&self.hosts[index]);
        let reply = self.reply(index, &label);
        if let Reply::None = reply
            && self.tasks.get(&label) == Some(&Task::Waiting)
        {
            return Effect::Wait { why: "it is in the queue".into(), working: true };
        }
        if !self.shows() {
            return match reply {
                Reply::Yes => Effect::Yes(How::Reply),
                Reply::No(problem) => Effect::No(Some(problem)),
                Reply::None => Effect::No(None),
            };
        }
        let before = self.before.iter().find(|b| b.host == label);
        match self.action {
            Action::Mutate { table } => self.mutation(table, now, reply),
            Action::Rework { table, command } => {
                let known = before.map(|b| b.mutations.as_slice()).unwrap_or_default();
                self.stopped(index, now).unwrap_or_else(|| self.rework(table, command, known, now, reply))
            }
            _ => self.definition(index, before, now, reply),
        }
    }

    /// What this host said, as far as anybody heard.
    fn reply(&self, index: usize, label: &str) -> Reply {
        match self.route {
            Route::Queue => match self.tasks.get(label) {
                Some(Task::Finished) => self.failed_for(index).map_or(Reply::Yes, Reply::No),
                Some(Task::Failed(code, text)) => Reply::No(server_problem(*code, text)),
                Some(Task::Waiting) => Reply::None,
                // The server's yes only means that the statement is in the queue.
                None => match &self.replies[index] {
                    Reply::Yes => Reply::None,
                    other => other.clone(),
                },
            },
            Route::Once => self.replies[index].clone(),
            Route::Hosts { hosts } => {
                // A replicated table has it from the replica that was told.
                let shard = self.hosts[index].shard;
                let told = |h: &Host| h.shard == shard && hosts.contains(&crate::route::label(h));
                let source = if told(&self.hosts[index]) { Some(index) } else { self.hosts.iter().position(told) };
                source.map(|s| self.replies[s].clone()).unwrap_or_default()
            }
        }
    }

    /// One replica runs an ALTER for its shard. When it fails there, the others still report success.
    fn failed_for(&self, index: usize) -> Option<Problem> {
        let by_one = match self.action {
            Action::Alter { every_host, .. } => !every_host,
            Action::Run { reach, .. } => matches!(reach, Reach::Table | Reach::Parts),
            action => matches!(action, Action::Rework { .. }),
        };
        let shard = self.hosts.iter().filter(|h| by_one && h.shard == self.hosts[index].shard);
        shard.filter_map(|h| self.tasks.get(&label(h))).find_map(|task| match task {
            Task::Failed(code, text) => Some(server_problem(*code, text)),
            _ => None,
        })
    }

    fn not_shown(&self, reply: Reply, now: &Facts) -> Effect {
        match reply {
            _ if now.behind => {
                Effect::Wait { why: "it has not caught up with the other replicas".into(), working: true }
            }
            Reply::Yes => Effect::Wait { why: "it took the statement and does not show it yet".into(), working: false },
            Reply::No(problem) => Effect::No(Some(problem)),
            Reply::None => Effect::No(None),
        }
    }

    /// A change that the definition or the name of an object shows.
    fn definition(&self, index: usize, before: Option<&Before>, now: &Facts, reply: Reply) -> Effect {
        let id = |object: &Option<Object>| object.as_ref().map(|o| o.id.clone());
        let none = Before::default();
        let known = before.is_some();
        let before = before.unwrap_or(&none);
        if !known && !matches!(self.action, Action::Create { .. } | Action::Drop { .. }) {
            return Effect::Unclear(Problem::new(
                "outcome-unknown",
                "a host answers now that did not answer when the statement was sent, so nobody knows what it had before",
            ));
        }
        let changed = |place: usize| {
            let definition = |o: &Option<Object>| o.as_ref().map(|o| o.definition.clone());
            definition(&now.objects[place]) != definition(&before.objects[place])
        };
        let mut may_be_same = false;
        let happened = match self.action {
            Action::Create { .. } => now.objects[0].is_some(),
            Action::Drop { .. } => now.objects[0].is_none() || (known && id(&now.objects[0]) != id(&before.objects[0])),
            Action::Rename { .. } => {
                now.objects[1].is_some()
                    && id(&now.objects[1]) == id(&before.objects[0])
                    && id(&now.objects[0]) != id(&before.objects[0])
            }
            Action::Exchange { .. } => {
                let (first, second) = (id(&now.objects[0]), id(&now.objects[1]));
                if first == id(&before.objects[1]) && second == id(&before.objects[0]) {
                    true
                } else if first == id(&before.objects[0]) && second == id(&before.objects[1]) {
                    false
                } else {
                    return Effect::Unclear(Problem::new(
                        "outcome-unknown",
                        "neither table is the one it was before the exchange, nor the other one",
                    ));
                }
            }
            Action::Replace { .. } => now.objects[0].is_some() && now.objects[0] != before.objects[0],
            Action::Alter { changes, .. } => {
                if now.objects[0].is_none() {
                    return Effect::Unclear(Problem::new("outcome-unknown", "the table is gone"));
                }
                let net = Net::of(changes);
                let holds = net.holds(now);
                // `MODIFY SETTING` to the value it has, for example.
                may_be_same = holds && !net.proves();
                if let Reply::No(problem) = &reply
                    && may_be_same
                    && changed(0)
                    && !now.behind
                {
                    let why = format!("the server refused it, and yet the table changed: {}", problem.message);
                    return Effect::Unclear(unknown(&why));
                }
                // An ALTER does all of it or nothing, so one name that is new proves the rest.
                holds && (net.proves() || changed(0))
            }
            _ => false,
        };
        // A function has nothing that differs when it is replaced by the same one.
        may_be_same |=
            matches!(self.action, Action::Replace { .. }) && now.objects[0].as_ref().is_some_and(|o| o.id.is_empty());
        if !happened {
            return if may_be_same && reply == Reply::Yes && !now.behind {
                Effect::Yes(How::Unchanged)
            } else {
                self.not_shown(reply, now)
            };
        }
        match self.action {
            Action::Alter { changes, .. } if !changes.iter().all(|c| matches!(c, Change::Add { .. })) => self
                .finished(&before.mutations, now)
                .or_else(|| self.stopped(index, now))
                .unwrap_or(Effect::Yes(How::Seen)),
            _ => Effect::Yes(How::Seen),
        }
    }

    /// A mutation of this step that is gone without having ended, because somebody stopped it. Mutations
    /// that ended are listed for a while, so one that ended between two looks is still there.
    fn stopped(&self, index: usize, now: &Facts) -> Option<Effect> {
        let gone = self.unfinished[index].iter().find(|id| !now.mutations.contains_key(*id));
        let why = match (gone, now.stale.first()) {
            (Some(id), _) => format!("mutation {id} is gone and was not seen to end, so somebody stopped it"),
            (None, Some(column)) => format!(
                "the table has its new definition, but it has parts with the old column {column} and no mutation \
                 that changes them, so somebody stopped it"
            ),
            (None, None) => return None,
        };
        Some(Effect::Unclear(unknown(&format!("{why}. Some parts may not have the change"))))
    }

    /// `None` when every mutation since then is done on this host.
    fn finished(&self, before: &[String], now: &Facts) -> Option<Effect> {
        let table = self.action.object();
        let new = now.known.iter().chain(now.mutations.keys()).filter(|id| !before.contains(*id));
        for id in new {
            match now.mutations.get(id) {
                Some(mutation) => {
                    if let Some(problem) = table.and_then(|t| failing(t, id, mutation)) {
                        return Some(Effect::Failing(problem));
                    }
                    if !mutation.done {
                        return Some(Effect::Wait { why: "its parts are being written again".into(), working: true });
                    }
                }
                None => {
                    return Some(Effect::Wait { why: "it does not know of the mutation yet".into(), working: true });
                }
            }
        }
        None
    }

    fn mutation(&self, table: &Name, now: &Facts, reply: Reply) -> Effect {
        let Some((id, found)) = now.mutations.iter().find(|(_, m)| m.command.contains(self.tag)) else {
            if now.behind || now.known.iter().any(|id| !now.mutations.contains_key(id)) {
                return Effect::Wait { why: "it does not know of the mutation yet".into(), working: true };
            }
            let gone = "the statement ran, but its mutation is not listed any more. Either it finished long ago, or \
                        somebody stopped it";
            return match (reply, now.trace) {
                (Reply::Yes, _) => Effect::Wait { why: "its mutation is not listed".into(), working: false },
                (Reply::No(problem), _) => Effect::No(Some(problem)),
                (Reply::None, _) if self.harmless => Effect::No(None),
                (_, None) => Effect::Trace,
                (_, Some(Trace::NotStarted | Trace::Stopped)) => Effect::No(None),
                (_, Some(Trace::Finished)) => Effect::Unclear(unknown(gone)),
                (_, Some(Trace::Unknown)) => Effect::Unclear(unknown(
                    "the reply was lost, and nobody knows whether the statement reached the server",
                )),
            };
        };
        if let Some(problem) = failing(table, id, found) {
            return Effect::Failing(problem);
        }
        if found.done {
            Effect::Yes(How::Seen)
        } else {
            Effect::Wait { why: "its parts are being written again".into(), working: true }
        }
    }

    fn rework(&self, table: &Name, command: &str, before: &[String], now: &Facts, reply: Reply) -> Effect {
        let new = |id: &&String| !before.contains(*id);
        let ours = now.mutations.iter().filter(|(id, m)| new(id) && m.command.contains(command));
        let mut seen = false;
        for (id, mutation) in ours {
            seen = true;
            if let Some(problem) = failing(table, id, mutation) {
                return Effect::Failing(problem);
            }
            if !mutation.done {
                return Effect::Wait { why: "its parts are being written again".into(), working: true };
            }
        }
        if seen {
            return Effect::Yes(How::Seen);
        }
        if now.behind || now.known.iter().filter(new).any(|id| !now.mutations.contains_key(id)) {
            return Effect::Wait { why: "it does not know of the mutation yet".into(), working: true };
        }
        match reply {
            Reply::Yes => Effect::Yes(How::Reply),
            Reply::No(problem) => Effect::No(Some(problem)),
            Reply::None => Effect::No(None),
        }
    }

    /// For what no table shows: the probe, the reply and the query log. A probe can be true for other
    /// reasons, so it counts only as long as neither the reply nor the log says otherwise.
    fn by_evidence(&self, hosts: &[&Facts], reply: &Reply) -> Effect {
        let probes: Vec<&Result<bool, String>> = hosts.iter().filter_map(|f| f.probe.as_ref()).collect();
        let doubt = probes.iter().find_map(|probe| match probe {
            Ok(true) => None,
            Ok(false) => Some("the server took it, but the probe says no".to_owned()),
            Err(why) => Some(format!("the probe cannot be asked: {why}")),
        });
        let sure = !probes.is_empty() && doubt.is_none();
        let done = |how| match &doubt {
            None => Effect::Yes(if sure { How::Probe } else { how }),
            Some(why) => Effect::Wait { why: why.clone(), working: false },
        };
        let problem = match reply {
            // A `Replicated` database says yes before the other hosts have run it.
            Reply::Yes if hosts.iter().any(|f| f.behind) => {
                let why = "a host has not carried out everything in the log of its database".into();
                return Effect::Wait { why, working: true };
            }
            Reply::Yes => return done(How::Reply),
            Reply::No(problem) => Some(problem.clone()),
            Reply::None => None,
        };
        if self.harmless && !sure {
            return Effect::No(problem);
        }
        let because = problem.as_ref().map(|p| format!(". The server said: {}", p.message)).unwrap_or_default();
        // The worst that any host says: all of them have to say that it never started.
        let trace = hosts.iter().map(|f| f.trace);
        if trace.clone().any(|t| t.is_none()) {
            return Effect::Trace;
        }
        match trace.flatten().max().unwrap_or(Trace::Unknown) {
            Trace::Finished => done(How::Log),
            Trace::Unknown if sure && problem.is_none() => Effect::Yes(How::Probe),
            _ if self.harmless => Effect::No(problem),
            // The probe said no before the statement was sent, and one host cannot be asked.
            Trace::NotStarted if sure && problem.is_none() && self.away().is_some() => Effect::Yes(How::Probe),
            Trace::NotStarted if sure && problem.is_none() => {
                Effect::Unclear(unknown("the probe says yes, but no server has seen the statement"))
            }
            Trace::NotStarted => Effect::No(problem),
            Trace::Stopped => Effect::Unclear(unknown(&format!(
                "the statement began and did not end well, so a part of it may have taken effect{because}"
            ))),
            Trace::Unknown => Effect::Unclear(unknown(&format!(
                "the reply was lost, and the server's query log does not say what became of the statement{because}"
            ))),
        }
    }
}

fn unknown(message: &str) -> Problem {
    Problem::new("outcome-unknown", message).with_fix(
        "Look at the data, then say with `kh migrate settle` whether the step is done. Putting `-- idempotent` or a \
         `-- probe:` above such a statement helps keephouse to decide",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::action::{Part, Thing};
    use crate::facts::Mutation;

    fn name(name: &str) -> Name {
        Name { database: Some("d".into()), name: name.into() }
    }

    fn host(number: u32, shard: u32) -> Host {
        Host::fake(&format!("ch{number}"), shard, number)
    }

    fn object(id: &str) -> Option<Object> {
        Some(Object { id: id.into(), engine: "MergeTree".into(), definition: id.into() })
    }

    fn objects(first: &str, second: &str) -> Facts {
        Facts { objects: [object(first), object(second)], ..Facts::default() }
    }

    /// Two replicas, `before` the statement and now.
    fn judge(action: &Action, route: &Route, before: &Facts, now: [Result<Facts, String>; 2], reply: Reply) -> Verdict {
        judge_queued(action, route, before, now, reply, &BTreeMap::new())
    }

    fn judge_queued(
        action: &Action,
        route: &Route,
        before: &Facts,
        now: [Result<Facts, String>; 2],
        reply: Reply,
        tasks: &BTreeMap<String, Task>,
    ) -> Verdict {
        judge_with(action, route, before, now, reply, More { tasks: Some(tasks), ..More::default() })
    }

    /// What else there is to say about a case.
    #[derive(Default)]
    struct More<'a> {
        tasks: Option<&'a BTreeMap<String, Task>>,
        before: Option<&'a [Before]>,
        unfinished: Option<&'a [BTreeSet<String>]>,
        harmless: Option<bool>,
        in_flight: bool,
        sent_anywhere: bool,
    }

    fn judge_with(
        action: &Action,
        route: &Route,
        before: &Facts,
        now: [Result<Facts, String>; 2],
        reply: Reply,
        more: More<'_>,
    ) -> Verdict {
        judge_hosts(action, route, before, (&[host(1, 1), host(2, 1)], &now), reply, more)
    }

    fn judge_hosts(
        action: &Action,
        route: &Route,
        before: &Facts,
        (hosts, now): (&[Host], &[Result<Facts, String>]),
        reply: Reply,
        more: More<'_>,
    ) -> Verdict {
        let before: Vec<Before> = hosts.iter().map(|h| before.before(&label(h))).collect();
        Case {
            action,
            route,
            before: more.before.unwrap_or(&before),
            harmless: more.harmless.unwrap_or(action.harmless()),
            tag: "tag.",
            hosts,
            now,
            tasks: more.tasks.unwrap_or(&BTreeMap::new()),
            replies: &vec![reply; hosts.len()],
            in_flight: more.in_flight,
            sent_anywhere: more.sent_anywhere,
            unfinished: more.unfinished.unwrap_or(&vec![BTreeSet::new(); hosts.len()]),
        }
        .judge()
    }

    fn no() -> Reply {
        Reply::No(Problem::new("statement-failed", "no"))
    }

    #[test]
    fn an_exchange_is_judged_by_the_tables_and_not_by_the_reply() {
        let action = Action::Exchange { first: name("a"), second: name("b") };
        let route = Route::Hosts { hosts: vec!["ch1:9000".into(), "ch2:9000".into()] };
        let (old, new) = (objects("1", "2"), objects("2", "1"));
        let judge = |now: [&Facts; 2], reply| judge(&action, &route, &old, now.map(|f| Ok(f.clone())), reply);
        for reply in [Reply::Yes, Reply::None, no()] {
            assert_eq!(judge([&new, &new], reply), Verdict::Done { how: How::Seen, unchecked: vec![] });
        }
        assert_eq!(judge([&new, &old], Reply::None), Verdict::Partly { lacking: vec![1], problem: None });
        assert_eq!(judge([&old, &old], Reply::None), Verdict::NotRun(None));
        assert!(matches!(judge([&old, &old], Reply::Yes), Verdict::Wait { working: false, .. }));
        assert!(matches!(judge([&objects("3", "1"), &new], Reply::Yes), Verdict::Unclear(_)));
        let running = Facts { running: true, ..old.clone() };
        assert!(matches!(judge([&new, &running], Reply::None), Verdict::Wait { working: true, .. }));
    }

    #[test]
    fn a_silent_host_is_never_taken_for_done() {
        let action = Action::Create { thing: Thing::Table, name: name("a"), engine: None, if_absent: false };
        let there = || Ok(objects("1", "2"));
        let verdict = judge(&action, &Route::Queue, &Facts::default(), [there(), Err("down".into())], Reply::Yes);
        assert_eq!(verdict, Verdict::Wait { why: "no answer from ch2:9000".into(), working: false });
    }

    #[test]
    fn what_nothing_shows_is_judged_by_the_reply_and_the_log() {
        let action = Action::Insert { table: Some(name("a")) };
        let judge = |traces: [Option<Trace>; 2], reply| {
            let now = traces.map(|trace| Ok(Facts { trace, ..Facts::default() }));
            judge(&action, &Route::Once, &Facts::default(), now, reply)
        };
        let both = |trace| [Some(trace), Some(Trace::NotStarted)];
        assert_eq!(judge([None, None], Reply::Yes), Verdict::Done { how: How::Reply, unchecked: vec![] });
        assert_eq!(judge([None, None], Reply::None), Verdict::Trace);
        // The server's yes to a TRUNCATE in a `Replicated` database comes before the other hosts ran it.
        let now = [Ok(Facts::default()), Ok(Facts { behind: true, ..Facts::default() })];
        let early = tests::judge(&action, &Route::Once, &Facts::default(), now, Reply::Yes);
        assert!(matches!(early, Verdict::Wait { working: true, .. }));
        assert_eq!(judge(both(Trace::Finished), Reply::None), Verdict::Done { how: How::Log, unchecked: vec![] });
        assert_eq!(judge(both(Trace::NotStarted), Reply::None), Verdict::NotRun(None));
        assert!(matches!(judge(both(Trace::NotStarted), no()), Verdict::NotRun(Some(_))));
        // An error after some blocks were written looks like any other error.
        assert!(matches!(judge(both(Trace::Stopped), no()), Verdict::Unclear(_)));
        assert!(matches!(judge(both(Trace::Unknown), Reply::None), Verdict::Unclear(_)));
    }

    #[test]
    fn a_mutation_is_found_by_its_tag_on_every_host() {
        let action = Action::Mutate { table: name("a") };
        let with = |command: &str, done| {
            let mutation = Mutation { command: command.into(), done, failure: None };
            let mutations = BTreeMap::from([("0".to_owned(), mutation)]);
            Facts { mutations, known: ["0".to_owned()].into(), ..objects("1", "2") }
        };
        let judge = |now: [Facts; 2], reply| judge(&action, &Route::Once, &objects("1", "2"), now.map(Ok), reply);
        let ours = || with("(UPDATE x WHERE 'tag.' != '')", true);
        assert_eq!(judge([ours(), ours()], Reply::None), Verdict::Done { how: How::Seen, unchecked: vec![] });
        // This replica has not heard of it yet, which only Keeper can tell.
        let late = Facts { known: ["0".to_owned()].into(), ..objects("1", "2") };
        assert!(matches!(judge([ours(), late], Reply::None), Verdict::Wait { working: true, .. }));
        assert_eq!(judge([with("other", true), with("other", true)], Reply::None), Verdict::Trace);
        let mut failing = with("(UPDATE x WHERE 'tag.' != '')", false);
        failing.mutations.get_mut("0").unwrap().failure = Some(("all_0_0_0".into(), "bad".into(), "X".into()));
        assert!(matches!(judge([ours(), failing], Reply::Yes), Verdict::Failing(_)));
    }

    #[test]
    fn the_queue_reports_what_the_reply_hides() {
        let action = Action::Drop { thing: Thing::Table, name: name("a"), if_present: false };
        let judge = |ends: [Option<i32>; 2]| {
            let there = |code: Option<i32>| if code == Some(0) { Facts::default() } else { objects("1", "2") };
            let task = |code: Option<i32>| match code {
                None => Task::Waiting,
                Some(0) => Task::Finished,
                Some(code) => Task::Failed(Some(code), "DB::Exception: no".into()),
            };
            let tasks = [("ch1:9000".to_owned(), task(ends[0])), ("ch2:9000".to_owned(), task(ends[1]))].into();
            let now = ends.map(|code| Ok(there(code)));
            judge_queued(&action, &Route::Queue, &objects("1", "2"), now, Reply::Yes, &tasks)
        };
        assert_eq!(judge([Some(0), Some(0)]), Verdict::Done { how: How::Seen, unchecked: vec![] });
        assert!(matches!(judge([Some(48), Some(48)]), Verdict::NotRun(Some(p)) if p.clickhouse_code == Some(48)));
        assert!(matches!(judge([Some(0), Some(48)]), Verdict::Partly { lacking, .. } if lacking == [1]));
        assert!(matches!(judge([Some(0), None]), Verdict::Wait { working: true, .. }));
    }

    /// Seen on 26.12: ch2 tried and failed, and ch1 reports success because ch2 dealt with it.
    #[test]
    fn a_failed_alter_failed_for_the_whole_shard() {
        let action = Action::Alter { table: name("a"), changes: vec![Change::Redefine], every_host: false };
        let failed = Task::Failed(Some(10), "Wrong column".into());
        let tasks = [("ch1:9000".to_owned(), Task::Finished), ("ch2:9000".to_owned(), failed)].into();
        let same = || objects("1", "2");
        let verdict = judge_queued(&action, &Route::Queue, &same(), [Ok(same()), Ok(same())], Reply::Yes, &tasks);
        assert!(matches!(verdict, Verdict::NotRun(Some(p)) if p.message == "Wrong column"));
    }

    fn table(definition: &str, columns: &[&str]) -> Facts {
        let mut facts = Facts { objects: [object("1"), None], ..Facts::default() };
        facts.objects[0].as_mut().unwrap().definition = definition.into();
        columns.iter().for_each(|column| facts.parts.add(Part::Column, column));
        facts
    }

    /// `ADD COLUMN IF NOT EXISTS s ..., MODIFY COLUMN ...`, where `s` is there already.
    #[test]
    fn what_was_so_before_does_not_prove_an_alter() {
        let add = |if_needed| Change::Add { part: Part::Column, name: "s".into(), if_needed };
        let alter = |changes| Action::Alter { table: name("a"), changes, every_host: false };
        let before = table("old", &["id", "s"]);
        let judge = |changes: Vec<Change>, now: Facts, reply| {
            judge(&alter(changes), &Route::Queue, &before, [Ok(now.clone()), Ok(now)], reply)
        };
        let mixed = || vec![add(true), Change::Redefine];
        assert!(matches!(judge(mixed(), before.clone(), no()), Verdict::NotRun(Some(_))));
        assert_eq!(judge(mixed(), before.clone(), Reply::None), Verdict::NotRun(None));
        let done = |how| Verdict::Done { how, unchecked: vec![] };
        assert_eq!(judge(mixed(), table("new", &["id", "s"]), Reply::None), done(How::Seen));
        // Nobody can say who changed it.
        assert!(matches!(judge(mixed(), table("new", &["id", "s"]), no()), Verdict::Unclear(_)));
        // A name that is new shows it whatever the server says.
        let plain = Change::Add { part: Part::Column, name: "t".into(), if_needed: false };
        assert_eq!(judge(vec![plain], table("new", &["id", "s", "t"]), no()), done(How::Seen));
    }

    #[test]
    fn a_probe_decides_only_what_nothing_else_does() {
        let action = Action::Insert { table: Some(name("a")) };
        let judge = |probe: bool, trace: Trace, reply| {
            let now = [Trace::NotStarted, trace];
            let now = now.map(|trace| Ok(Facts { probe: Some(Ok(probe)), trace: Some(trace), ..Facts::default() }));
            judge(&action, &Route::Once, &Facts::default(), now, reply)
        };
        let done = Verdict::Done { how: How::Probe, unchecked: vec![] };
        assert_eq!(judge(true, Trace::Finished, Reply::None), done);
        assert_eq!(judge(true, Trace::Unknown, Reply::None), done);
        assert!(matches!(judge(true, Trace::Stopped, Reply::None), Verdict::Unclear(_)));
        assert!(matches!(judge(true, Trace::NotStarted, Reply::None), Verdict::Unclear(_)));
        // The server's error is heard.
        assert!(matches!(judge(true, Trace::NotStarted, no()), Verdict::NotRun(Some(_))));
        assert!(matches!(judge(true, Trace::Stopped, no()), Verdict::Unclear(_)));
        assert!(matches!(judge(false, Trace::Finished, Reply::None), Verdict::Wait { working: false, .. }));
    }

    #[test]
    fn a_host_that_is_left_behind_may_have_run_it() {
        let mut away = host(1, 1);
        away.left_behind = true;
        let hosts = [away, host(2, 1)];
        let trace = |probe| Facts { trace: Some(Trace::NotStarted), probe, ..Facts::default() };
        let judge = |action: &Action, route: &Route, probe, sent_anywhere, harmless: bool| {
            let now = [Err("left behind".into()), Ok(trace(probe))];
            let more = More { sent_anywhere, harmless: Some(harmless), ..More::default() };
            judge_hosts(action, route, &Facts::default(), (&hosts, &now), Reply::None, more)
        };
        let insert = Action::Insert { table: Some(name("a")) };
        assert!(matches!(judge(&insert, &Route::Once, None, true, false), Verdict::Unclear(_)));
        assert_eq!(judge(&insert, &Route::Once, None, true, true), Verdict::NotRun(None));
        // This run sent it, and not to that host.
        assert_eq!(judge(&insert, &Route::Once, None, false, false), Verdict::NotRun(None));
        let done = |how| Verdict::Done { how, unchecked: vec!["ch1:9000".into()] };
        assert_eq!(judge(&insert, &Route::Once, Some(Ok(true)), true, false), done(How::Probe));
        // The host that was to do it for its shard.
        let part = Action::Run { table: Some(name("a")), reach: Reach::Parts, harmless: false, known: true };
        let route = Route::Hosts { hosts: vec!["ch1:9000".into()] };
        assert!(matches!(judge(&part, &route, None, true, false), Verdict::Unclear(_)));
    }

    #[test]
    fn a_statement_on_its_way_is_waited_for() {
        let action = Action::Insert { table: Some(name("a")) };
        let now = || [0, 1].map(|_| Ok(Facts { trace: Some(Trace::NotStarted), ..Facts::default() }));
        let judge = |reply, in_flight| {
            let more = More { in_flight, ..More::default() };
            judge_with(&action, &Route::Once, &Facts::default(), now(), reply, more)
        };
        assert!(matches!(judge(Reply::None, true), Verdict::Wait { working: true, .. }));
        assert_eq!(judge(Reply::None, false), Verdict::NotRun(None));
        assert!(matches!(judge(no(), true), Verdict::NotRun(Some(_))));
    }

    #[test]
    fn a_type_change_is_done_when_its_mutation_is() {
        let action = Action::Alter { table: name("a"), changes: vec![Change::Redefine], every_host: false };
        let (before, mut after) = (table("old", &["s"]), table("new", &["s"]));
        after.known.insert("7".into());
        let with = |done| {
            let mutation = Mutation { command: "(MODIFY COLUMN s UInt64)".into(), done, failure: None };
            Facts { mutations: [("7".to_owned(), mutation)].into(), ..after.clone() }
        };
        let judge = |now: Facts, seen: &[&str]| {
            let unfinished = [seen.iter().map(ToString::to_string).collect(), BTreeSet::new()];
            let now = [Ok(now.clone()), Ok(now)];
            let more = More { unfinished: Some(&unfinished), ..More::default() };
            judge_with(&action, &Route::Queue, &before, now, Reply::None, more)
        };
        assert!(matches!(judge(with(false), &[]), Verdict::Wait { working: true, .. }));
        assert!(matches!(judge(after.clone(), &[]), Verdict::Wait { working: true, .. }), "not heard of it yet");
        assert_eq!(judge(with(true), &["7"]), Verdict::Done { how: How::Seen, unchecked: vec![] });
        // KILL MUTATION takes it out of the list, and out of Keeper.
        let gone = Facts { known: BTreeSet::new(), ..after.clone() };
        assert!(matches!(judge(gone.clone(), &["7"]), Verdict::Unclear(_)));
        assert!(matches!(judge(Facts { stale: vec!["s".into()], ..gone }, &[]), Verdict::Unclear(_)));
    }

    #[test]
    fn a_host_that_nobody_knew_before_is_not_judged() {
        let action = Action::Alter { table: name("a"), changes: vec![Change::Redefine], every_host: false };
        let (before, now) = (table("old", &[]), table("new", &[]));
        let known = [before.before("ch1:9000")];
        let more = More { before: Some(&known), ..More::default() };
        let verdict = judge_with(&action, &Route::Queue, &before, [Ok(now.clone()), Ok(now)], Reply::Yes, more);
        assert!(matches!(verdict, Verdict::Unclear(p) if p.message.contains("nobody knows what it had before")));
    }
}
