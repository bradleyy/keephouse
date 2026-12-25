//! Whole commands, run in this process against a made-up cluster, terminal and Ctrl-C.

#![allow(clippy::unwrap_used)]

mod common;
#[path = "common/harness.rs"]
mod harness;

use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{Does, FakeBackend, gap, node, planned, plans};
use harness::{Kh, NobodyThere, SCREEN, Silent, Stream, keyboard};
use keephouse_cli::backend::migrate::{Remedy, Undo};
use keephouse_cli::backend::{Details, Made, local};
use keephouse_cli::terminal::Look;
use keephouse_core::lease::lock_path;
use keephouse_core::plan::Danger;
use keephouse_core::{ExitCode, NodeId, Refusal};
use keephouse_testkit::SimCluster;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

// Plans and consent

#[tokio::test]
async fn a_plan_at_80_columns() {
    let backend = FakeBackend::replacement().already(&["check"]);
    let ran = Kh { look: SCREEN, ..Kh::new(&backend) }.run("node replace ch-1-2 --plan").await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert!(ran.out.lines().all(|l| l.chars().count() <= 80));
    insta::assert_snapshot!(ran.out);
    assert_eq!(ran.err, "");
    assert!(backend.ran().is_empty());
}

#[tokio::test]
async fn a_plan_as_json() {
    let backend = FakeBackend::replacement();
    let ran = Kh::new(&backend).run("node replace ch-1-2 --plan --json --accept-unknown-parts").await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert_eq!(ran.out.lines().count(), 1, "one object");
    let plan: serde_json::Value = serde_json::from_str(&ran.out).unwrap();
    // Another crate of the workspace can make serde_json keep the order in which keys were added.
    insta::with_settings!({ sort_maps => true }, { insta::assert_json_snapshot!(plan) });
    assert!(backend.ran().is_empty());
}

#[tokio::test]
async fn colour_adds_nothing_that_words_do_not_say() {
    let backend = FakeBackend::replacement();
    let look = Look { color: true, width: Some(80) };
    let coloured = Kh { look, ..Kh::new(&backend) }.run("node replace ch-1-2 --plan").await.out;
    let plain = Kh { look, ..Kh::new(&backend) }.run("node replace ch-1-2 --plan --no-color").await.out;
    assert!(coloured.contains("\u{1b}[31m"));
    assert!(!plain.contains('\u{1b}'));
    assert_eq!(console::strip_ansi_codes(&coloured), plain);
    assert!(plain.contains("CANNOT BE UNDONE"));
    for (flag, coloured) in [("", true), ("--no-color", false)] {
        let ran = Kh { look, ..Kh::new(&FakeBackend::default()) }.run(&format!("status {flag}")).await;
        assert_eq!(ran.err.contains('\u{1b}'), coloured, "{:?}", ran.err);
    }
}

#[tokio::test]
async fn plan_wins_over_yes() {
    let backend = FakeBackend::replacement();
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes --confirm ch-1-2 --plan").await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert!(backend.ran().is_empty());
}

#[tokio::test]
async fn a_blocked_plan_is_refused_without_a_question() {
    let backend = FakeBackend::replacement().but("check", Does::Refuses);
    for flags in ["--yes --confirm ch-1-2", "--plan"] {
        let ran = Kh { look: SCREEN, ..Kh::new(&backend) }.run(&format!("node replace ch-1-2 {flags}")).await;
        assert_eq!(ran.code, ExitCode::Refused);
        assert!(backend.ran().is_empty());
        insta::allow_duplicates! {
            insta::assert_snapshot!(ran.err, @"
            Refused:
              - only 0 other healthy replica(s) would remain [last-healthy-replica]
                Fix: Add or repair a replica of this shard first
            ");
        }
    }
}

#[tokio::test]
async fn typing_the_name_runs_a_plan_that_cannot_be_undone() {
    let backend = FakeBackend::replacement();
    let ran = Kh::new(&backend).typing("ch-1-2\n").run("node replace ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Ok, "{}", ran.err);
    assert_eq!(backend.ran(), ["check", "launch", "copy", "detach", "destroy"]);
    insta::assert_snapshot!(ran.out);
}

#[tokio::test]
async fn any_other_answer_changes_nothing() {
    for answer in ["yes\n", "\n", "ch-1-1\n", ""] {
        let backend = FakeBackend::replacement();
        let ran = Kh::new(&backend).typing(answer).run("node replace ch-1-2 --yes").await;
        assert_eq!(ran.code, ExitCode::Refused, "{answer:?}");
        assert!(backend.ran().is_empty(), "{answer:?}");
        assert!(ran.err.contains("you did not type `ch-1-2`"), "{}", ran.err);
    }
}

#[tokio::test]
async fn a_change_that_can_be_undone_needs_only_a_yes() {
    for (answer, flags, code) in
        [("yes\n", "", ExitCode::Ok), ("no\n", "", ExitCode::Refused), ("", "--yes", ExitCode::Ok)]
    {
        let backend = FakeBackend::default().step("a", "Restart ch-1-1", Danger::Disruptive, Does::Works);
        let ran = Kh::new(&backend).typing(answer).run(&format!("restart {flags}")).await;
        assert_eq!(ran.code, code, "{answer:?} {flags}");
        assert_eq!(backend.ran().len(), usize::from(code == ExitCode::Ok));
        assert_eq!(ran.out.contains("Go ahead?"), flags.is_empty());
    }
}

/// No step of these destroys anything, and yet nobody can go back afterwards.
#[tokio::test]
async fn an_upgrade_without_a_way_back_needs_the_name_typed() {
    needs_the_name("upgrade --finish", "there is no way back to the old version after this").await;
    needs_the_name("upgrade 26.8.74.6 --keeper", "there is no way back to an older version of Keeper after this").await;
    // The servers have one, until somebody finishes the upgrade.
    let backend = FakeBackend::default().step("a", "Restart ch-1-1", Danger::Disruptive, Does::Works);
    assert_eq!(Kh::new(&backend).run("upgrade 26.8.74.6 --yes").await.code, ExitCode::Ok);
}

async fn needs_the_name(line: &str, why: &str) {
    let restart = |danger| FakeBackend::default().step("a", "Restart ch-1-1", danger, Does::Works);
    let backend = restart(Danger::Disruptive);
    for (answer, flags, code) in [
        ("prod\n", "", ExitCode::Ok),
        ("yes\n", "", ExitCode::Refused),
        ("", "--yes", ExitCode::Refused),
        ("", "--yes --confirm prod", ExitCode::Ok),
    ] {
        let backend = restart(Danger::Disruptive);
        let ran = Kh::new(&backend).typing(answer).run(&format!("{line} {flags}")).await;
        assert_eq!(ran.code, code, "{answer:?} {flags}: {}", ran.err);
        assert_eq!(backend.ran().len(), usize::from(code == ExitCode::Ok));
        let asked = format!("T{}. To go ahead, type prod: ", &why[1..]);
        assert_eq!(ran.out.contains(&asked), !flags.contains("--confirm"), "{}", ran.out);
    }
    let ran = Kh::new(&backend).run(&format!("{line} --yes")).await;
    assert!(ran.err.contains(&format!("{why}, and nobody can be asked")), "{}", ran.err);
    assert!(ran.err.contains("--yes --confirm prod"), "{}", ran.err);
    let ran = Kh::new(&backend).run(&format!("{line} --plan --json")).await;
    assert!(ran.out.contains(r#""confirm":"prod""#), "{}", ran.out);
    // Only a look.
    assert_eq!(Kh::new(&restart(Danger::None)).run(line).await.code, ExitCode::Ok);
}

#[tokio::test]
async fn without_a_terminal_or_flags_kh_refuses_and_says_which_flags() {
    let backend = FakeBackend::replacement();
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes").await;
    assert_eq!(ran.code, ExitCode::Refused);
    assert!(ran.err.contains("--yes --confirm ch-1-2"), "{}", ran.err);
    assert!(ran.out.starts_with("Plan for"), "the plan is still shown");
    assert!(backend.ran().is_empty());
}

/// Every command that changes something.
const CHANGES: [&str; 15] = [
    "node replace a",
    "node add --shard 1",
    "node remove a",
    "restart",
    "restart --node a",
    "restart --keeper",
    "upgrade 26.8",
    "upgrade --finish",
    "abandon",
    "backup create --location x",
    "backup restore old --location x",
    "backup prune --keep 1 --location x",
    "migrate apply",
    "migrate down a",
    "migrate repair",
];

#[tokio::test]
async fn no_command_destroys_anything_without_the_right_name() {
    for line in CHANGES {
        for on_a_node in [true, false] {
            let name = match line {
                _ if on_a_node => "ch-1-2",
                // The provider has forgotten its machine, so only the operator knows the name.
                "node remove a" => "a",
                _ => "prod",
            };
            for (flags, code) in [
                (String::new(), ExitCode::Refused),
                ("--yes".into(), ExitCode::Refused),
                (format!("--confirm {name}"), ExitCode::Refused),
                ("--yes --confirm b".into(), ExitCode::Refused),
                (format!("--yes --confirm {name}"), ExitCode::Ok),
            ] {
                let node = on_a_node.then(|| node("ch-1-2", "1"));
                let comparison = Some(common::comparison(vec![]));
                let backend = FakeBackend { node, comparison, ..FakeBackend::default() };
                let backend = backend.step("destroy", "Destroy it", Danger::Destructive, Does::Works);
                let ran = Kh::new(&backend).run(&format!("{line} {flags}")).await;
                assert_eq!(ran.code, code, "{line} {flags}: {}", ran.err);
                assert_eq!(backend.ran().len(), usize::from(code == ExitCode::Ok), "{line} {flags}");
            }
        }
    }
}

#[tokio::test]
async fn a_finished_step_that_cannot_be_undone_still_needs_the_name_and_the_plan_says_why() {
    let backend = FakeBackend { node: Some(node("ch-1-2", "1")), ..FakeBackend::default() }
        .step("destroy", "Destroy the old machine", Danger::Destructive, Does::Works)
        .step("attach", "Send clients to the new machine", Danger::Reversible, Does::Works)
        .already(&["destroy"]);
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes").await;
    assert_eq!(ran.code, ExitCode::Refused);
    let words = "1. Destroy the old machine (already done; CANNOT BE UNDONE if it has to run again)";
    assert!(ran.out.contains(words), "{}", ran.out);
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert_eq!(backend.ran(), ["attach"]);
}

#[tokio::test]
async fn a_name_from_outside_cannot_add_lines_to_the_plan_or_the_prompt() {
    let mut evil = node("ch-1-2", "1");
    evil.name = "ch-1-2 (i-0good)\n\n  1. Restart ClickHouse on ch-1-2 (can be undone)\n\nNot part of the plan:".into();
    let will_not = vec!["Destroy ch-1-2\n  3. Go on".into()];
    let backend = FakeBackend { node: Some(evil), will_not, ..FakeBackend::default() }.step(
        "destroy",
        "Destroy it\n  2. Go on",
        Danger::Destructive,
        Does::Works,
    );
    let ran = Kh::new(&backend).typing("ch-1-2\n").run("node replace ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Refused);
    let steps = (ran.out + &ran.err).lines().filter(|l| l.trim_start().starts_with(|c: char| c.is_numeric())).count();
    assert_eq!(steps, 1);
    assert!(backend.ran().is_empty());
}

#[tokio::test]
async fn a_question_that_cannot_be_shown_is_not_asked() {
    let backend = FakeBackend::replacement();
    let out = Stream::breaking_after(1, io::ErrorKind::BrokenPipe);
    let kh = Kh { input: Some(Box::new(NobodyThere)), out, ..Kh::new(&backend) };
    let ran = kh.run("node replace ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.err.contains("cannot write to standard output"), "{}", ran.err);
    assert!(backend.ran().is_empty());
}

/// Which promises hold depends on what runs on the node, and only the operation knows its rules.
#[tokio::test]
async fn the_plan_promises_what_the_operation_does_and_nothing_else() {
    use keephouse_core::Role::{Keeper, Server};
    for promised in [vec![], vec!["Destroy n while it still votes in Keeper", "Leave Keeper without a majority"]] {
        // The plan of a migration is the engine's own, see tests/reports.rs.
        let lines = CHANGES.iter().filter(|line| !line.starts_with("migrate"));
        for (line, roles) in lines.flat_map(|line| [&[Server][..], &[Keeper], &[]].map(|roles| (line, roles))) {
            let mut node = node("n", "1");
            node.roles = roles.iter().copied().collect();
            let will_not = promised.iter().map(ToString::to_string).collect();
            let backend = FakeBackend { node: Some(node), will_not, ..FakeBackend::default() };
            let ran = Kh::new(&backend).run(&format!("{line} --plan")).await;
            let shown: Vec<_> = ran.out.lines().filter_map(|l| l.strip_prefix("  - ")).collect();
            assert_eq!(shown, promised, "{line} {roles:?}: {}", ran.out);
            assert_eq!(ran.out.contains("It will not"), !promised.is_empty(), "{line}: {}", ran.out);
        }
    }
}

#[tokio::test]
async fn what_follows_two_dashes_is_not_a_flag() {
    let backend = FakeBackend::replacement();
    let ran = Kh::new(&backend).run("node replace -- --json").await;
    assert_eq!(ran.code, ExitCode::Refused);
    assert!(ran.out.starts_with("Plan for cluster prod: replace node --json"), "{}", ran.out);
    assert!(ran.err.starts_with("Refused:"), "the error is for people too: {}{}", ran.out, ran.err);
}

#[tokio::test]
async fn json_never_asks_even_at_a_terminal() {
    let backend = FakeBackend::replacement();
    let kh = Kh { input: Some(Box::new(NobodyThere)), ..Kh::new(&backend) };
    let ran = kh.run("node replace ch-1-2 --json").await;
    assert_eq!(ran.code, ExitCode::Refused);
    let last: serde_json::Value = serde_json::from_str(ran.out.lines().last().unwrap()).unwrap();
    assert_eq!((&last["event"], &last["exit_code"]), (&"error".into(), &65.into()));
    assert_eq!(ran.err, "");
}

#[tokio::test]
async fn nothing_to_do_is_said_and_needs_no_consent() {
    let all = ["check", "launch", "copy", "detach", "destroy"];
    let backend = FakeBackend::replacement().already(&all);
    let ran = Kh::new(&backend).run("node replace ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert!(ran.out.contains("Nothing to do"));
    let json = Kh::new(&backend).run("node replace ch-1-2 --json").await.out;
    assert_eq!(json.lines().last(), Some(r#"{"event":"plan-finished","operation":"fake"}"#));
}

#[tokio::test]
async fn a_plan_nobody_can_read_does_not_run() {
    let backend = FakeBackend::replacement();
    let out = Stream::breaking_after(0, io::ErrorKind::BrokenPipe);
    let ran = Kh { out, ..Kh::new(&backend) }.run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(backend.ran().is_empty());
}

// Running

#[tokio::test]
async fn events_as_json_lines() {
    let backend = FakeBackend::replacement().already(&["check"]).but("copy", Does::Fails);
    let ran = Kh::new(&backend).run("node replace ch-1-2 --json --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Failure);
    for line in ran.out.lines() {
        let value: serde_json::Value = serde_json::from_str(line).unwrap();
        assert!(value["event"].is_string(), "{line}");
    }
    let after_the_plan = ran.out.lines().skip(1).collect::<Vec<_>>().join("\n");
    insta::assert_snapshot!(after_the_plan);
    assert_eq!(ran.err, "");
}

#[tokio::test]
async fn a_failure_says_how_to_go_on_and_the_next_run_does() {
    let backend = FakeBackend::replacement().but("copy", Does::Fails);
    let line = "node replace ch-1-2 --yes --confirm ch-1-2";
    let ran = Kh { look: SCREEN, ..Kh::new(&backend) }.run(line).await;
    assert_eq!(ran.code, ExitCode::Failure);
    insta::assert_snapshot!(ran.err, @"
    Error: command on ch-1-2 failed (exit 1): disk is full
    Fix the cause, then run the same command again: finished steps are skipped.
    ");
    assert_eq!(backend.ran(), ["check", "launch", "copy"]);

    let backend = backend.but("copy", Does::Works);
    let ran = Kh::new(&backend).run(line).await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert!(ran.out.contains("[2/5] Already done: Launch a machine like ch-1-2"), "{}", ran.out);
    assert_eq!(backend.ran()[3..], ["copy", "detach", "destroy"]);
}

#[tokio::test]
async fn a_refusal_half_way_does_not_claim_that_nothing_changed() {
    let backend = FakeBackend::replacement().but("destroy", Does::Refuses);
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Resumable);
    assert!(ran.err.contains("Earlier steps are done"), "{}", ran.err);

    let backend = FakeBackend::replacement().but("destroy", Does::Refuses);
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes --confirm ch-1-2 --json").await;
    let error: serde_json::Value = serde_json::from_str(ran.out.lines().last().unwrap()).unwrap();
    assert!(error.to_string().contains("\"halted\""), "{error}");
}

#[tokio::test]
async fn an_accepted_loss_is_shown_before_the_question() {
    let backend = FakeBackend::replacement();
    let shown = async |flags: &str| Kh::new(&backend).run(&format!("node replace ch-1-2 --plan {flags}")).await.out;
    let plain = shown("").await;
    assert!(!plain.contains("lost"), "{plain}");
    assert!(shown("--accept-lost-parts 3").await.contains("Up to 3 data part(s) that the other replicas still wait"));
    assert!(shown("--accept-unknown-parts").await.contains("may hold data that no other replica has"));
    assert!(shown("--accept-unreplicated-loss").await.contains("Tables that only ch-1-2 has are lost"));
}

#[tokio::test]
async fn a_refusal_before_any_change_is_not_a_reason_to_try_again() {
    // "check" only looks, so after it nothing has changed yet.
    for step in ["check", "launch"] {
        let backend = FakeBackend::replacement().but(step, Does::RefusesWhenRun);
        let ran = Kh::new(&backend).run("node replace ch-1-2 --yes --confirm ch-1-2").await;
        assert_eq!(ran.code, ExitCode::Refused, "{step}");
        assert!(!ran.err.contains("Earlier steps"), "{}", ran.err);
    }
    let backend = FakeBackend::replacement().but("copy", Does::RefusesWhenRun);
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Resumable, "the machine was launched");
    assert!(ran.err.contains("Earlier steps are done"), "{}", ran.err);
}

#[tokio::test]
async fn a_lock_held_by_someone_else_has_its_own_code() {
    let backend = FakeBackend::replacement().but("check", Does::LosesTheLock);
    let ran = Kh::new(&backend).run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Locked);
    assert!(ran.err.contains("kh on host b") && ran.err.contains("Wait for it to finish"), "{}", ran.err);
}

#[tokio::test]
async fn kh_does_not_end_before_a_slow_reader_has_everything() {
    let nothing_to_do = ["check", "launch", "copy", "detach", "destroy"];
    for (done, flags, last) in [
        (&[][..], "", "All steps are done.\n"),
        (&[], "--json", "{\"event\":\"plan-finished\",\"operation\":\"fake\"}\n"),
        (&nothing_to_do, "--json", "{\"event\":\"plan-finished\",\"operation\":\"fake\"}\n"),
    ] {
        let backend = FakeBackend::replacement().already(done);
        let out = Stream { slow: Duration::from_millis(5), ..Stream::new() };
        let line = format!("node replace ch-1-2 --yes --confirm ch-1-2 {flags}");
        let ran = Kh { out, ..Kh::new(&backend) }.run(&line).await;
        assert_eq!(ran.code, ExitCode::Ok);
        assert!(ran.out.ends_with(last), "{}", ran.out);
    }
    // The error comes after what was printed before it, although it goes to another stream.
    let backend = FakeBackend::replacement().but("launch", Does::Fails);
    let out = Stream { slow: Duration::from_millis(5), ..Stream::new() };
    let ran = Kh { out, ..Kh::new(&backend) }.run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert!(ran.out.ends_with("      Failed.\n") && ran.err.starts_with("Error: "), "{}{}", ran.out, ran.err);
}

#[tokio::test]
async fn a_closed_pipe_does_not_stop_a_running_plan() {
    let backend = FakeBackend::replacement();
    let out = Stream::breaking_after(3, io::ErrorKind::BrokenPipe);
    let ran = Kh { out, ..Kh::new(&backend) }.run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert_eq!(backend.ran().len(), 5);
}

// Ctrl-C

#[tokio::test]
async fn the_first_ctrl_c_finishes_the_step() {
    let (sender, signals) = keyboard();
    let backend = FakeBackend::replacement().but("launch", Does::PressesCtrlC(sender));
    let line = "node replace ch-1-2 --yes --confirm ch-1-2";
    let ran = Kh { signals, ..Kh::new(&backend) }.run(line).await;
    assert_eq!(ran.code, ExitCode::Resumable);
    assert!(ran.out.contains("Warning: stopping after this step: Launch a machine like ch-1-2."), "{}", ran.out);
    assert!(ran.err.contains("stopped before `copy`; run the same command again"), "{}", ran.err);
    assert!(backend.cluster.done.lock().unwrap().contains("launch"), "the step was finished");
    assert_eq!(backend.ran(), ["check", "launch"]);
}

#[tokio::test]
async fn the_second_ctrl_c_leaves_at_once_and_is_honest_about_it() {
    let (sender, signals) = keyboard();
    let backend = FakeBackend::replacement().but("launch", Does::PressesCtrlCTwice(sender));
    let line = "node replace ch-1-2 --yes --confirm ch-1-2 --json";
    let ran = Kh { signals, ..Kh::new(&backend) }.run(line).await;
    assert_eq!(ran.code, ExitCode::Resumable);
    let last: serde_json::Value = serde_json::from_str(ran.out.lines().last().unwrap()).unwrap();
    assert_eq!(last["kind"], "left");
    let message = last["message"].as_str().unwrap();
    assert!(message.contains("Launch a machine") && message.contains("may be half done"), "{message}");
}

#[tokio::test]
async fn ctrl_c_while_the_plan_is_printed_stops_everything() {
    // The same moment for each: the plan is on its way to the screen, and nobody will be asked.
    for line in ["node replace ch-1-2 --yes --confirm ch-1-2", "node replace ch-1-2 --yes --confirm ch-1-2 --json"] {
        let (sender, signals) = keyboard();
        let backend = FakeBackend::replacement();
        let out = Stream { ctrl_c_at: Some(("replace node", sender)), ..Stream::new() };
        let ran = Kh { out, signals, ..Kh::new(&backend) }.run(line).await;
        assert_eq!(ran.code, ExitCode::Failure);
        assert!((ran.out + &ran.err).contains("stopped on request. Nothing was changed"));
        assert!(backend.ran().is_empty(), "{:?}", backend.ran());
    }
}

#[tokio::test]
async fn ctrl_c_between_two_steps_does_not_start_the_next() {
    let (sender, signals) = keyboard();
    let backend = FakeBackend::replacement().but("destroy", Does::PressesCtrlCWhileLooking(sender));
    let ran = Kh { signals, ..Kh::new(&backend) }.run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Resumable);
    assert!(ran.err.contains("stopped before `destroy`; run the same command again"), "{}", ran.err);
    assert_eq!(backend.ran(), ["check", "launch", "copy", "detach"]);
}

/// Whoever is told to run it again starts another operation: one more machine, or one more restart of every node.
#[tokio::test]
async fn ctrl_c_after_the_last_step_does_not_make_it_unfinished() {
    let said = "Warning: all steps are done, and that is being written down. Press Ctrl-C again to leave at once";
    let cut_short = "Warning: the end of the operation could not be written down: stopped on request";
    for (does, words) in [
        (Does::PressesCtrlC as fn(UnboundedSender<()>) -> Does, &[said][..]),
        (Does::PressesCtrlCTwice, &[said, cut_short]),
    ] {
        let (sender, signals) = keyboard();
        let (backend, keeper) = with_a_lock(FakeBackend { finishing: does(sender), ..FakeBackend::replacement() });
        let ran = Kh { signals, ..Kh::new(&backend) }.run(REPLACE).await;
        assert_eq!((ran.code, ran.err.as_str()), (ExitCode::Ok, ""), "{}", ran.out);
        assert!(words.iter().all(|words| ran.out.contains(words)), "{}", ran.out);
        assert!(ran.out.ends_with("All steps are done.\n"), "{}", ran.out);
        assert!(is_free(&keeper).await);
    }

    // "At once" holds for the lock too.
    let (sender, signals) = keyboard();
    let finishing = Does::PressesCtrlCTwice(sender);
    let backend = FakeBackend { finishing, locking: Does::Hangs, ..FakeBackend::replacement() };
    let ran = Kh { signals, ..Kh::new(&backend) }.run(&format!("{REPLACE} --json")).await;
    assert_eq!(ran.code, ExitCode::Ok);
    let events: Vec<serde_json::Value> = ran.out.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    assert!(events.iter().any(|event| event["event"] == "plan-finished"), "{}", ran.out);
    assert!(ran.out.contains("the lock could not be given back"), "{}", ran.out);
}

#[tokio::test]
async fn ctrl_c_as_the_first_step_is_looked_at_changes_nothing() {
    let (sender, signals) = keyboard();
    // The plan is printed after the first look and before the second, so this comes with the second.
    let looks = Does::PressesCtrlCOnTheSecondLook(sender, Arc::default());
    let backend = FakeBackend::replacement().but("check", looks);
    let ran = Kh { signals, ..Kh::new(&backend) }.run("node replace ch-1-2 --yes --confirm ch-1-2").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.out.contains("Running 5 steps."), "{}", ran.out);
    assert!(ran.err.contains("stopped on request. Nothing was changed"), "{}", ran.err);
    assert!(backend.ran().is_empty());
}

#[tokio::test]
async fn ctrl_c_while_a_migration_file_is_written_does_not_claim_that_nothing_changed() {
    let dir = tempfile::tempdir().unwrap();
    for command in [format!("migrate new x --dir {}", dir.path().display()), "migrate make --schema /dev/null".into()] {
        // While the backend writes the file, and while its name is printed.
        for hangs in [true, false] {
            let (sender, signals) = keyboard();
            let mut out = Stream::new();
            if hangs {
                sender.send(()).unwrap()
            } else {
                out.ctrl_c_at = Some(("Wrote", sender))
            }
            let made = Made { draft: common::draft(), file: Some("0003_x.sql".into()) };
            let backend = FakeBackend { hangs, made: Some(made), ..FakeBackend::default() };
            let ran = Kh { out, signals, ..Kh::new(&backend) }.run(&command).await;
            assert_eq!(ran.code, ExitCode::Failure);
            assert!(ran.err.contains("file may have been written"), "{command}: {}", ran.err);
        }
    }
}

#[tokio::test]
async fn ctrl_c_before_the_start_changes_nothing() {
    let backend = FakeBackend { hangs: true, ..FakeBackend::replacement() };
    for line in ["status", "node replace ch-1-2 --yes --confirm ch-1-2"] {
        let (sender, signals) = keyboard();
        sender.send(()).unwrap();
        let ran = Kh { signals, ..Kh::new(&backend) }.run(line).await;
        assert_eq!(ran.code, ExitCode::Failure, "{line}");
        assert!(ran.err.contains("stopped on request. Nothing was changed"), "{}", ran.err);
    }
    assert!(backend.ran().is_empty());
}

#[tokio::test]
async fn ctrl_c_at_the_prompt_changes_nothing() {
    let backend = FakeBackend::replacement();
    let (sender, signals) = keyboard();
    let (_person, silence) = std::sync::mpsc::channel();
    let kh =
        Kh { input: Some(Box::new(io::BufReader::new(Silent(silence)))), look: SCREEN, signals, ..Kh::new(&backend) };
    let out = kh.out.clone();
    let press = async {
        while !out.text().contains("type ch-1-2:") {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        sender.send(()).unwrap();
    };
    let (ran, pressed) =
        tokio::join!(kh.run("node replace ch-1-2"), tokio::time::timeout(Duration::from_secs(20), press));
    pressed.unwrap();
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.err.contains("Nothing was changed"), "{}", ran.err);
    assert!(ran.out.ends_with("type ch-1-2: \n"), "the error starts on a line of its own: {:?}", ran.out);
    assert!(backend.ran().is_empty());
}

// The lock

const REPLACE: &str = "node replace ch-1-2 --yes --confirm ch-1-2";

/// Whether another command can start now. If a run died with the lock, the next one waits a minute for it.
async fn is_free(keeper: &SimCluster) -> bool {
    tokio::time::timeout(Duration::from_secs(5), keeper.locked_cx("next")).await.is_ok_and(|taken| taken.is_ok())
}

fn with_a_lock(backend: FakeBackend) -> (FakeBackend, SimCluster) {
    let keeper = SimCluster::shape(1, 1).build();
    (FakeBackend { keeper: Some(keeper.clone()), ..backend }, keeper)
}

#[tokio::test]
async fn the_lock_is_not_taken_before_the_operator_agrees() {
    let refused = FakeBackend::replacement().but("check", Does::Refuses);
    let steps = ["check", "launch", "copy", "detach", "destroy"];
    for (backend, line, typed, code) in [
        (FakeBackend::replacement(), "node replace ch-1-2 --plan", None, ExitCode::Ok),
        (FakeBackend::replacement(), "node replace ch-1-2", Some("no\n"), ExitCode::Refused),
        (FakeBackend::replacement(), "node replace ch-1-2 --yes", None, ExitCode::Refused),
        (FakeBackend::replacement().already(&steps), REPLACE, None, ExitCode::Ok),
        (refused, REPLACE, None, ExitCode::Refused),
    ] {
        let kh = Kh::new(&backend);
        let ran = if let Some(typed) = typed { kh.typing(typed) } else { kh }.run(line).await;
        assert_eq!(ran.code, code, "{line}: {}{}", ran.out, ran.err);
        assert_eq!(backend.begun.load(Ordering::SeqCst), 0, "{line}");
    }
}

#[tokio::test]
async fn the_lock_is_given_back_however_the_plan_ends() {
    let but = |id, does| FakeBackend::replacement().but(id, does);
    let press = |does: fn(UnboundedSender<()>) -> Does, id| {
        let (sender, signals) = keyboard();
        (but(id, does(sender)), signals)
    };
    let nobody = |backend| (backend, unbounded_channel().1);
    for (what, (backend, signals), code) in [
        ("success", nobody(FakeBackend::replacement()), ExitCode::Ok),
        ("a step that fails", nobody(but("copy", Does::Fails)), ExitCode::Failure),
        ("a step that refuses", nobody(but("destroy", Does::RefusesWhenRun)), ExitCode::Resumable),
        ("Ctrl-C in a step", press(Does::PressesCtrlC, "launch"), ExitCode::Resumable),
        ("Ctrl-C between steps", press(Does::PressesCtrlCWhileLooking, "destroy"), ExitCode::Resumable),
        (
            "Ctrl-C before the first",
            press(|keyboard| Does::PressesCtrlCOnTheSecondLook(keyboard, Arc::default()), "check"),
            ExitCode::Failure,
        ),
    ] {
        let (backend, keeper) = with_a_lock(backend);
        let ran = Kh { signals, ..Kh::new(&backend) }.run(REPLACE).await;
        assert_eq!(ran.code, code, "{what}: {}{}", ran.out, ran.err);
        assert_eq!(backend.begun.load(Ordering::SeqCst), 1, "{what}");
        assert!(is_free(&keeper).await, "after {what}");
    }
}

#[tokio::test]
async fn only_the_plan_that_was_agreed_to_runs() {
    let same = || FakeBackend::replacement();
    let with = |change: &dyn Fn(&mut FakeBackend)| {
        let mut later = same();
        change(&mut later);
        later
    };
    for (what, later) in [
        ("one more step", same().step("wipe", "Destroy ch-1-1", Danger::Destructive, Does::Works)),
        ("one step less", with(&|later| _ = later.steps.pop())),
        ("another step", with(&|later| later.steps[3].id = "wipe")),
        ("another target", with(&|later| later.steps[4].title = "Destroy the old machine i-0ch-1-1".into())),
        ("another danger", with(&|later| later.steps[1].danger = Danger::Disruptive)),
        ("another machine", with(&|later| later.node.as_mut().unwrap().id = NodeId::new("i-0new"))),
        ("a promise less", with(&|later| _ = later.will_not.pop())),
    ] {
        let ran_later = later.cluster.clone();
        let (backend, keeper) = with_a_lock(FakeBackend { later: Some(later.into()), ..same() });
        let ran = Kh::new(&backend).run(REPLACE).await;
        assert_eq!(ran.code, ExitCode::Refused, "{what}: {}{}", ran.out, ran.err);
        assert!(ran.err.contains("the cluster changed after the plan was shown"), "{what}: {}", ran.err);
        assert!(ran_later.ran.lock().unwrap().is_empty(), "{what}");
        assert!(is_free(&keeper).await, "{what}");
    }

    let details = |details| Some(Box::new(FakeBackend { details: Some(details), ..same() }));
    let migration = |fingerprint: &str, warning: &str| {
        let mut plan = plans(vec![planned("0002_x", Undo::Down)]);
        plan.migrations[0].steps[0].fingerprint = fingerprint.into();
        plan.warnings = vec![warning.into()];
        Details::Migrations(plan)
    };
    let hosts = |statement: &str, message: &str| {
        let remedy = Remedy::Repair { statements: vec![statement.into()], destroys: false };
        Details::Hosts(common::comparison(vec![gap("ch-1-2:9000", message, remedy)]))
    };
    for (what, shown, later, code) in [
        ("another statement", migration("a", ""), details(migration("b", "")), ExitCode::Refused),
        ("another warning", migration("a", ""), details(migration("a", "x")), ExitCode::Ok),
        ("another repair", hosts("DROP a", ""), details(hosts("DROP b", "")), ExitCode::Refused),
        ("other words for a gap", hosts("DROP a", ""), details(hosts("DROP a", "x")), ExitCode::Ok),
        ("no details", migration("a", ""), Some(Box::new(same())), ExitCode::Refused),
    ] {
        let backend = FakeBackend { details: Some(shown), later, ..same() };
        assert_eq!(Kh::new(&backend).run(REPLACE).await.code, code, "{what}");
    }

    // The provider may show late what an earlier run has done. Then less is left, and nothing else.
    for (what, change, code) in [
        ("a step is done", (|later| drop(later.steps.remove(1))) as fn(&mut FakeBackend), ExitCode::Ok),
        ("a check has other words", |later| later.steps[0].title = "Check ch-1-1".into(), ExitCode::Ok),
        ("the machine is gone", |later| later.node = None, ExitCode::Ok),
        ("a step has other words", |later| later.steps[2].title = "Copy from ch-1-3".into(), ExitCode::Ok),
        ("a step does more harm", |later| later.steps[2].danger = Danger::Disruptive, ExitCode::Refused),
        ("one more step", |later| later.steps[2].id = "wipe", ExitCode::Refused),
        ("another machine goes", |later| later.steps[4].title = "Destroy i-0ch-1-1".into(), ExitCode::Refused),
        ("another order", |later| later.steps.swap(1, 3), ExitCode::Refused),
        ("another node", |later| later.node.as_mut().unwrap().name = "ch-1-1".into(), ExitCode::Refused),
        ("it is a new operation", |later| (later.resumed, _) = (false, later.steps.remove(1)), ExitCode::Refused),
    ] {
        let mut later = FakeBackend { resumed: true, ..same() };
        change(&mut later);
        let ran_later = later.cluster.clone();
        let backend = FakeBackend { resumed: true, later: Some(later.into()), ..same() };
        let ran = Kh::new(&backend).run(REPLACE).await;
        assert_eq!(ran.code, code, "{what}: {}{}", ran.out, ran.err);
        assert_eq!(ran_later.ran.lock().unwrap().is_empty(), code == ExitCode::Refused, "{what}");
    }

    // A step that somebody else has done in the meantime makes no other plan of it.
    let later = same().already(&["check", "launch"]);
    let ran_later = later.cluster.clone();
    let ran = Kh::new(&FakeBackend { later: Some(later.into()), ..same() }).run(REPLACE).await;
    assert_eq!(ran.code, ExitCode::Ok, "{}", ran.err);
    assert_eq!(*ran_later.ran.lock().unwrap(), ["copy", "detach", "destroy"]);
}

#[tokio::test]
async fn ctrl_c_while_the_lock_is_taken_gives_it_back() {
    let (sender, signals) = keyboard();
    let (backend, keeper) =
        with_a_lock(FakeBackend { locking: Does::PressesCtrlC(sender), ..FakeBackend::replacement() });
    let ran = Kh { signals, ..Kh::new(&backend) }.run(REPLACE).await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.err.ends_with("stopped on request. Nothing was changed\n"), "{}", ran.err);
    assert!(backend.ran().is_empty(), "{:?}", backend.ran());
    assert!(is_free(&keeper).await);
}

#[tokio::test]
async fn a_lock_that_stays_behind_is_said() {
    let (sender, signals) = keyboard();
    let backend = FakeBackend { locking: Does::PressesCtrlCTwice(sender), ..FakeBackend::replacement() };
    let ran = Kh { signals, ..Kh::new(&backend) }.run(REPLACE).await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.err.contains("may have to wait a minute for the lock"), "{}", ran.err);
    assert!(backend.ran().is_empty(), "{:?}", backend.ran());

    // The step may still be running, so nobody else may start yet.
    let (sender, signals) = keyboard();
    for (does, signals, code) in [
        (Does::PressesCtrlCTwice(sender), signals, ExitCode::Resumable),
        (Does::RunsOutOfTime, unbounded_channel().1, ExitCode::Failure),
    ] {
        let (backend, keeper) = with_a_lock(FakeBackend::replacement().but("launch", does));
        let ran = Kh { signals, ..Kh::new(&backend) }.run(REPLACE).await;
        assert_eq!(ran.code, code, "{}", ran.err);
        assert!(ran.err.contains("the lock that this run leaves behind"), "{}", ran.err);
        let lock = keeper.with(|state| state.keeper.keys.get(&lock_path("sim")).cloned());
        assert!(lock.is_some_and(|lock| lock.data.contains("launch")), "{}", ran.err);
    }

    let backend = FakeBackend { locking: Does::Fails, ..FakeBackend::replacement() };
    let ran = Kh::new(&backend).run(REPLACE).await;
    assert_eq!(ran.code, ExitCode::Ok, "the plan itself went well: {}", ran.err);
    assert!(ran.out.contains("Warning: the lock could not be given back"), "{}", ran.out);
}

// Commands reach the right operation

#[tokio::test]
async fn each_command_reaches_the_backend_with_its_values() {
    let backend =
        FakeBackend { comparison: Some(common::comparison(vec![])), local: Some(vec![]), ..FakeBackend::default() };
    for line in [
        "node replace a --accept-unknown-parts",
        "node remove a --accept-unreplicated-loss",
        "node add --shard 2",
        "node add --keeper",
        "node add --shard 2 --keeper",
        "restart",
        "restart --node a --accept-outage",
        "restart --keeper",
        "upgrade 26.8.74.6",
        "upgrade 26.3 --downgrade --accept-outage",
        "upgrade 26.8 --keeper",
        "upgrade --finish",
        "abandon",
        "backup create --location s3://b/x",
        "backup create --incremental --location s3://b/x",
        "backup restore old --location s3://b/x",
        "backup restore old --location s3://b/x --table a.b --table c.d.e --from-cluster old --into-tables-with-rows",
        "backup prune --keep 3 --location s3://b/x",
        "migrate apply",
        "migrate apply 0002_x --dir ch --database shop --wait 5 --leave-behind a:9000 --leave-behind b:9000",
        "migrate down 0002_x",
        "migrate repair",
        "migrate repair --plan",
        "local up",
        "local up --shards 2 --replicas 3 --keepers 3 --version 26.3",
        "local down --cluster prod --yes",
        "migrate settle 0002_x --step 3 --done",
        "migrate settle 0002_x --not-run --database shop",
    ] {
        let ran = Kh::new(&backend).run(line).await;
        assert_eq!(ran.code, ExitCode::Ok, "{line}: {}", ran.err);
    }
    // These only read, and nobody prepared an answer that is good news.
    for line in [
        "status",
        "doctor",
        "doctor node replication/lag",
        "backup list --location s3://b/x",
        "backup list --location s3://b/x --from-cluster old",
        "backup verify old --location s3://b/x",
        "backup verify old --location s3://b/x --contents",
        "migrate make --schema /dev/null",
        "migrate make x --schema /dev/null --renamed a=b --renamed c.d=e --dropped f --check",
        "migrate plan",
        "migrate plan 0002_x",
        "migrate apply 0002_x --plan",
        "migrate down 0002_x --plan",
        "migrate status",
        "migrate check",
        "local status",
    ] {
        assert_eq!(Kh::new(&backend).run(line).await.code, ExitCode::Failure, "{line}");
    }
    insta::assert_snapshot!(backend.asked.lock().unwrap().join("\n"));
}

#[tokio::test]
async fn migration_files() {
    let made = Made { draft: common::draft(), file: Some("migrations/0003_x.sql".into()) };
    let backend = FakeBackend { made: Some(made), ..FakeBackend::default() };
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().display();
    let new = async |line: &str| Kh::new(&backend).run(&format!("migrate new {line} --dir {dir}")).await.out;
    assert_eq!(new("a").await, format!("Wrote {dir}/0001_a.sql\n"));
    assert_eq!(new("b --json").await, format!("{{\"format\":1,\"file\":\"{dir}/0002_b.sql\"}}\n"));

    let ran = Kh { look: SCREEN, ..Kh::new(&backend) }.run("migrate make --schema /dev/null").await;
    insta::assert_snapshot!(ran.out);
    let json = Kh::new(&backend).run("migrate make --schema /dev/null --json").await.out;
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!((&json["name"], &json["file"]), (&"add_code".into(), &"migrations/0003_x.sql".into()));

    let mut nothing = Made { draft: common::draft(), file: None };
    nothing.draft.steps.clear();
    let same = FakeBackend { made: Some(nothing), ..FakeBackend::default() };
    let ran = Kh::new(&same).run("migrate make --schema /dev/null --check").await;
    assert_eq!((ran.code, ran.out.contains("Nothing to write")), (ExitCode::Ok, true), "{}", ran.out);

    for command in ["new x", "make --schema /dev/null", "settle x --done"] {
        let ran = Kh::new(&backend).run(&format!("migrate {command} --plan")).await;
        assert_eq!((ran.code, ran.out.as_str()), (ExitCode::Refused, ""), "--plan promises that nothing happens");
    }
}

#[tokio::test]
async fn the_schema_comes_from_a_file_or_standard_input() {
    let backend = FakeBackend::default();
    Kh::new(&backend).typing("{\"tables\":\n[]}").run("migrate make --schema -").await;
    assert_eq!(*backend.schema.lock().unwrap(), "{\"tables\":\n[]}");
    let ran = Kh::new(&backend).run("migrate make --schema gone.json").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.err.contains("cannot read the schema from gone.json: No such file"), "{}", ran.err);

    // Nobody types anything, and somebody gives up.
    let (sender, signals) = keyboard();
    sender.send(()).unwrap();
    let (_person, silence) = std::sync::mpsc::channel();
    let kh = Kh { input: Some(Box::new(io::BufReader::new(Silent(silence)))), signals, ..Kh::new(&backend) };
    let ran = kh.run("migrate make --schema -").await;
    assert!(ran.err.contains("stopped on request. Nothing was changed"), "{}", ran.err);
}

/// A schema holds the keys of the tables that read from S3 or from another database, and CI keeps what it saw.
#[tokio::test]
async fn the_keys_in_a_schema_are_not_printed() {
    const KEY: &str = "hunter2secret";
    let mut draft = common::draft();
    draft.steps[0].sql = format!("CREATE TABLE a (x Int8) ENGINE = S3('https://b/x', 'AKIA1', '{KEY}')");
    draft.contents = format!("{};\n", draft.steps[0].sql);
    let backend = FakeBackend { made: Some(Made { draft, file: Some("0003_x.sql".into()) }), ..FakeBackend::default() };
    for flags in ["", "--json", "--check", "--check --json"] {
        let line = format!("migrate make --schema - {flags}");
        let ran = Kh::new(&backend).typing(&format!("{{\"key\":\"{KEY}\"}}")).run(&line).await;
        assert!(ran.code == ExitCode::Ok && ran.out.contains("0003_x.sql"), "{flags}: {}", ran.err);
        assert!(!(ran.out + &ran.err).contains(KEY), "{flags}");
        assert!(backend.schema.lock().unwrap().contains(KEY), "the engine needs it");
        assert!(!backend.asked.lock().unwrap().join("").contains(KEY), "in Debug");
    }
}

/// The engine does not know the flags, and without them nobody can answer.
#[tokio::test]
async fn a_question_about_a_name_says_how_to_answer_it() {
    let question = Refusal::new("question", "events.sku is gone and events.code is new")
        .with_fix("Say whether events.sku is renamed (events.sku=code) or dropped");
    let backend = FakeBackend { question: Some(question), ..FakeBackend::default() };
    let ran = Kh::new(&backend).run("migrate make --schema /dev/null").await;
    assert_eq!(ran.code, ExitCode::Refused);
    assert!(ran.err.contains("(events.sku=code) or dropped, with --renamed or --dropped"), "{}", ran.err);
}

#[tokio::test]
async fn a_ruling_is_repeated() {
    let backend = FakeBackend::default();
    let run = async |line: &str| Kh::new(&backend).run(&format!("migrate settle {line}")).await.out;
    assert_eq!(run("0002_x --step 3 --done").await, "Noted: step 3 of 0002_x counts as done.\n");
    assert_eq!(run("0002_x --not-run").await, "Noted: 0002_x counts as not run.\n");
    let json = "{\"format\":1,\"migration\":\"0002_x\",\"step\":3,\"ruling\":\"not-run\"}\n";
    assert_eq!(run("0002_x --step 3 --not-run --json").await, json);
}

#[tokio::test]
async fn a_missing_setting_is_named() {
    let backend = FakeBackend::default();
    let backups = "`backups` for the cluster `prod` in /work/kh.toml";
    for (line, words) in [
        ("backup list", backups),
        ("backup verify a", backups),
        ("backup create", backups),
        ("backup restore a", backups),
        ("backup prune --keep 1", backups),
        ("node add --shard 1", "`new_nodes` for the cluster `prod` in /work/kh.toml"),
        ("node replace a --plan", "`new_nodes` for the cluster `prod` in /work/kh.toml"),
    ] {
        let ran = Kh { config: "", ..Kh::new(&backend) }.run(line).await;
        assert_eq!(ran.code, ExitCode::Failure, "{line}");
        assert!(ran.err.contains(words), "{line}: {}", ran.err);
    }
    assert!(backend.asked.lock().unwrap().is_empty(), "nobody looked at the cluster");

    let config = "backups = \"s3://from/config\"\n";
    Kh { config, ..Kh::new(&backend) }.run("backup list").await;
    Kh { config, ..Kh::new(&backend) }.run("backup list --location s3://from/flag").await;
    let asked = backend.asked.lock().unwrap().clone();
    assert!(asked[0].contains("s3://from/config") && asked[1].contains("s3://from/flag"), "{asked:?}");
}

/// Every command that works on migrations takes the database from the config, unless the command line names one.
#[tokio::test]
async fn the_database_of_migrations_comes_from_the_config() {
    let commands = [
        "migrate make --schema /dev/null",
        "migrate plan",
        "migrate apply",
        "migrate down 0001_x",
        "migrate status",
        "migrate check",
        "migrate repair",
        "migrate settle 0001_x --done",
    ];
    for line in commands {
        for (config, flag, wanted) in [
            ("database = \"from_config\"\n", "", "from_config"),
            ("database = \"from_config\"\n", " --database from_flag", "from_flag"),
            ("", "", "database: None"),
        ] {
            let backend = FakeBackend::default();
            Kh { config, ..Kh::new(&backend) }.run(&format!("{line}{flag}")).await;
            let asked = backend.asked.lock().unwrap().join("\n");
            assert!(asked.contains(wanted), "{line}{flag}, {config:?}: {asked}");
        }
    }
}

#[tokio::test]
async fn local_up_says_how_to_use_the_cluster() {
    let backend = FakeBackend::default();
    let ran = Kh { look: SCREEN, ..Kh::new(&backend) }.run("local up").await;
    assert_eq!(ran.code, ExitCode::Ok);
    insta::assert_snapshot!(ran.out);
}

#[tokio::test]
async fn a_local_cluster_goes_only_after_a_yes() {
    let local = |name| local::LocalNode {
        node: node(name, "1"),
        health: local::Health::Healthy,
        http_port: None,
        native_port: None,
    };
    let destroyed = r#"{"destroyed":["ch-1-1","ch-1-2"]}"#;
    for (flags, typed, code, words) in [
        ("", None, ExitCode::Refused, "then pass --yes"),
        ("--json", None, ExitCode::Refused, "then pass --yes"),
        ("", Some("no\n"), ExitCode::Refused, "you did not say yes"),
        ("--yes --plan", None, ExitCode::Refused, "`kh local down` has no plan to show"),
        ("", Some("yes\n"), ExitCode::Ok, "with all its data: ch-1-1, ch-1-2."),
        ("--yes", None, ExitCode::Ok, "with all its data: ch-1-1, ch-1-2."),
        ("--yes --json", None, ExitCode::Ok, destroyed),
    ] {
        let backend = FakeBackend { local: Some(vec![local("ch-1-1"), local("ch-1-2")]), ..FakeBackend::default() };
        let kh = Kh::new(&backend);
        let ran = if let Some(typed) = typed { kh.typing(typed) } else { kh }.run(&format!("local down {flags}")).await;
        assert_eq!(ran.code, code, "{flags} {typed:?}: {}", ran.err);
        let said = (ran.out + &ran.err).split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(said.contains(words), "{flags} {typed:?}: {said}");
        let gone = backend.asked.lock().unwrap().iter().any(|asked| asked.contains("local down"));
        assert_eq!(gone, code == ExitCode::Ok, "{flags} {typed:?}");
    }
    let ran = Kh::new(&FakeBackend::default()).run("local up --plan").await;
    assert_eq!(ran.code, ExitCode::Refused);
}
