//! Whether the operator agrees to a plan.

use keephouse_core::Refusal;
use keephouse_core::plan::Danger;

use crate::plan::Preview;

/// What the operator said on the command line.
#[derive(Debug, Clone, Default)]
pub struct Given {
    pub yes: bool,
    pub confirm: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Go,
    /// Ask, and go only on this kind of answer.
    Ask(Question),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Question {
    Yes,
    /// Type this name exactly, because of `why`.
    Name {
        name: String,
        why: &'static str,
    },
}

const RULE: &str = "not-confirmed";

/// # Errors
/// When the flags do not agree to the plan and nobody can be asked.
pub fn decide(preview: &Preview, given: &Given, can_ask: bool) -> Result<Decision, Refusal> {
    let subject = preview.subject.as_str();
    if let Some(name) = given.confirm.as_deref().filter(|name| *name != subject) {
        return Err(Refusal::new(RULE, format!("--confirm says `{name}`, but this plan is about `{subject}`"))
            .with_fix("Check that this is the plan you meant"));
    }
    let agreed = match preview.danger() {
        Danger::None => true,
        Danger::Reversible | Danger::Disruptive => given.yes,
        Danger::Destructive => given.yes && given.confirm.is_some(),
    };
    if agreed {
        return Ok(Decision::Go);
    }
    let destructive = preview.danger() == Danger::Destructive;
    let why = preview.no_way_back.unwrap_or("a step cannot be undone");
    if can_ask {
        return Ok(Decision::Ask(if destructive {
            Question::Name { name: subject.to_owned(), why }
        } else {
            Question::Yes
        }));
    }
    let nobody = "nobody can be asked here: the input or output is not a terminal, or --json is set";
    Err(if destructive {
        Refusal::new(RULE, format!("{why}, and {nobody}"))
            .with_fix(format!("Read the plan, then pass --yes --confirm {}", shell_word(subject)))
    } else {
        Refusal::new(RULE, format!("this changes the cluster, and {nobody}")).with_fix("Read the plan, then pass --yes")
    })
}

impl Question {
    pub fn prompt(&self) -> String {
        match self {
            Self::Yes => "Go ahead? Type yes: ".into(),
            Self::Name { name, why } => {
                let (first, rest) = why.split_at(1);
                let first = first.to_uppercase();
                format!("{first}{rest}. To go ahead, type {}: ", crate::render::clean(name))
            }
        }
    }

    /// # Errors
    /// When the answer is anything but agreement. `None` is the end of the input.
    pub fn accept(&self, answer: Option<&str>) -> Result<(), Refusal> {
        let answer = answer.unwrap_or_default().trim();
        let agreed = match self {
            Self::Yes => answer.eq_ignore_ascii_case("yes") || answer.eq_ignore_ascii_case("y"),
            Self::Name { name, .. } => !name.is_empty() && answer == name,
        };
        if agreed {
            return Ok(());
        }
        Err(Refusal::new(
            RULE,
            match self {
                Self::Yes => "you did not say yes. Nothing was changed".to_owned(),
                Self::Name { name, .. } => format!("you did not type `{name}`. Nothing was changed"),
            },
        ))
    }
}

/// Quote a name for the command we suggest. Node names come from tags, which anyone with access to the machine may set.
fn shell_word(name: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "-_.:/".contains(c);
    if !name.is_empty() && name.chars().all(plain) {
        name.to_owned()
    } else {
        format!("'{}'", name.replace('\'', r"'\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{StepOutlook, StepPreview};

    fn preview(dangers: &[Danger]) -> Preview {
        let step =
            |&danger: &Danger| StepPreview { id: "s".into(), title: "s".into(), danger, state: StepOutlook::Later };
        Preview {
            cluster: "prod".into(),
            config_file: None,
            change: "x".into(),
            node: None,
            resumed: false,
            details: None,
            steps: dangers.iter().map(step).collect(),
            will_not: vec![],
            accepted: vec![],
            refusals: vec![],
            subject: "prod".into(),
            gives_up: false,
            no_way_back: None,
        }
    }

    fn given(yes: bool, confirm: Option<&str>) -> Given {
        Given { yes, confirm: confirm.map(Into::into) }
    }

    /// `g` go, `y` ask for a yes, `n` ask for the name, `-` refuse.
    fn outcome(danger: Danger, given: &Given, can_ask: bool) -> char {
        match decide(&preview(&[Danger::None, danger, Danger::None]), given, can_ask) {
            Ok(Decision::Go) => 'g',
            Ok(Decision::Ask(Question::Yes)) => 'y',
            Ok(Decision::Ask(Question::Name { name, .. })) => {
                assert_eq!(name, "prod");
                'n'
            }
            Err(_) => '-',
        }
    }

    #[test]
    fn every_combination_of_flags() {
        use Danger::{Destructive, Disruptive, None as Harmless, Reversible};
        let flags = [given(false, None), given(true, None), given(false, Some("prod")), given(true, Some("prod"))];
        for (danger, at_a_terminal, elsewhere) in [
            (Harmless, "gggg", "gggg"),
            (Reversible, "ygyg", "-g-g"),
            (Disruptive, "ygyg", "-g-g"),
            (Destructive, "nnng", "---g"),
        ] {
            let run = |can_ask| flags.iter().map(|f| outcome(danger, f, can_ask)).collect::<String>();
            assert_eq!(run(true), at_a_terminal, "{danger:?} at a terminal");
            assert_eq!(run(false), elsewhere, "{danger:?} without a terminal");
        }
    }

    #[test]
    fn a_wrong_confirm_always_refuses() {
        for danger in [Danger::None, Danger::Reversible, Danger::Destructive] {
            for wrong in ["prod2", "PROD", " prod", "pro"] {
                assert_eq!(outcome(danger, &given(true, Some(wrong)), true), '-', "{danger:?} {wrong}");
            }
        }
    }

    #[test]
    fn only_the_right_answer_is_consent() {
        for (answer, ok) in
            [(Some("yes"), true), (Some("Y"), true), (Some(""), false), (Some("no"), false), (None, false)]
        {
            assert_eq!(Question::Yes.accept(answer).is_ok(), ok, "{answer:?}");
        }
        let name = Question::Name { name: "ch-1-2".into(), why: "a step cannot be undone" };
        for (answer, ok) in [
            (Some("ch-1-2"), true),
            (Some("ch-1-2 "), true),
            (Some("yes"), false),
            (Some("CH-1-2"), false),
            (None, false),
        ] {
            assert_eq!(name.accept(answer).is_ok(), ok, "{answer:?}");
        }
    }

    #[test]
    fn an_empty_name_is_never_enough() {
        let mut preview = preview(&[Danger::Destructive]);
        preview.subject = String::new();
        let Ok(Decision::Ask(question)) = decide(&preview, &given(false, None), true) else { panic!("must ask") };
        assert!(question.accept(Some("")).is_err());
    }

    #[test]
    fn a_suggested_command_is_safe_to_paste() {
        assert_eq!(shell_word("ch-1-2"), "ch-1-2");
        assert_eq!(shell_word("a; rm -rf ~"), "'a; rm -rf ~'");
        assert_eq!(shell_word("it's"), r"'it'\''s'");
    }
}
