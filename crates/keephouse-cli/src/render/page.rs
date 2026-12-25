//! Text for people: wrapped to the screen, coloured when wanted, and free of control characters from outside.

use comfy_table::{Attribute, Cell, Color, ContentArrangement, Table, presets};
use console::{Style, measure_text_width};

use crate::terminal::Look;

/// Below this, wrapping hurts more than it helps.
const NARROWEST: usize = 20;

/// Colour repeats what the words already say, so nothing is lost without it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Plain,
    Heading,
    Good,
    Quiet,
    Caution,
    Danger,
}

pub struct Page {
    look: Look,
    text: String,
}

impl Page {
    pub fn new(look: Look) -> Self {
        Self { look, text: String::new() }
    }

    pub fn finish(self) -> String {
        self.text
    }

    pub fn blank(&mut self) {
        self.text.push('\n');
    }

    pub fn line(&mut self, tone: Tone, text: &str) {
        self.item(tone, "", text);
    }

    /// Print `lead` and `text`, and indent what does not fit on the first line by the width of `lead`. A line break in
    /// `text` is shown and not followed: it may be part of a name, and what comes after it could pass for our words.
    pub fn item(&mut self, tone: Tone, lead: &str, text: &str) {
        let indent = measure_text_width(lead);
        let room = self.look.width.map(|w| w.saturating_sub(indent).max(NARROWEST));
        for (number, line) in wrap(&clean(text), room).into_iter().enumerate() {
            let line = if number == 0 { format!("{lead}{line}") } else { format!("{:indent$}{line}", "") };
            self.text.push_str(&self.paint(tone, line.trim_end()));
            self.text.push('\n');
        }
    }

    /// Print text that is known to have several lines, such as an error from a server or a statement. Every line but the
    /// first is indented further than `lead`, so that none can pass for our words.
    pub fn paragraph(&mut self, tone: Tone, lead: &str, text: &str) {
        let further = " ".repeat(lead.len() - lead.trim_start().len() + 2);
        for (number, line) in text.lines().enumerate() {
            match (number, line) {
                (0, _) => self.item(tone, lead, line),
                (_, "") => self.blank(),
                _ => self.item(tone, &further, line),
            }
        }
    }

    pub fn table(&mut self, header: &[&str], rows: &[Vec<(Tone, String)>]) {
        let mut table = Table::new();
        table.load_style(presets::NOTHING).force_no_tty();
        if self.look.color {
            table.enforce_styling();
        }
        match self.look.width {
            Some(width) => {
                table.set_content_arrangement(ContentArrangement::Dynamic);
                table.set_width(u16::try_from(width).unwrap_or(u16::MAX));
            }
            None => {
                table.set_content_arrangement(ContentArrangement::Disabled);
            }
        }
        table.set_header(header.iter().map(|h| Cell::new(h).add_attribute(Attribute::Bold)));
        for row in rows {
            table.add_row(row.iter().map(|(tone, text)| cell(*tone, &clean(text))));
        }
        for column in table.column_iter_mut() {
            column.set_padding((0, 2));
        }
        for line in table.lines() {
            self.text.push_str(line.trim_end());
            self.text.push('\n');
        }
    }

    fn paint(&self, tone: Tone, text: &str) -> String {
        let style = Style::new().force_styling(self.look.color);
        let style = match tone {
            Tone::Plain => return text.to_owned(),
            Tone::Heading => style.bold(),
            Tone::Good => style.green(),
            Tone::Quiet => style.dim(),
            Tone::Caution => style.yellow(),
            Tone::Danger => style.red().bold(),
        };
        style.apply_to(text).to_string()
    }
}

fn cell(tone: Tone, text: &str) -> Cell {
    let cell = Cell::new(text);
    match tone {
        Tone::Plain => cell,
        Tone::Heading => cell.add_attribute(Attribute::Bold),
        Tone::Good => cell.fg(Color::DarkGreen),
        Tone::Quiet => cell.add_attribute(Attribute::Dim),
        Tone::Caution => cell.fg(Color::DarkYellow),
        Tone::Danger => cell.fg(Color::DarkRed).add_attribute(Attribute::Bold),
    }
}

/// Make control characters and line breaks visible. A node's name or a server's error message could otherwise move the
/// cursor, or add lines to the plan someone is about to agree to. The ranges are characters that have no width, break
/// the line or turn text around.
pub fn clean(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        let hidden = c.is_control()
            || matches!(c, '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}');
        if c == '\t' {
            out.push(' ');
        } else if hidden {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out
}

/// Break one line at spaces. A word that is too long stays whole, so that a path or a command can still be copied.
fn wrap(text: &str, room: Option<usize>) -> Vec<String> {
    let Some(room) = room.filter(|room| measure_text_width(text) > *room) else {
        return vec![text.to_owned()];
    };
    let mut lines = Vec::new();
    let mut line = String::new();
    for word in text.split_whitespace() {
        if !line.is_empty() && measure_text_width(&line) + 1 + measure_text_width(word) > room {
            lines.push(std::mem::take(&mut line));
        }
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(word);
    }
    lines.push(line);
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(width: Option<usize>, color: bool, fill: impl Fn(&mut Page)) -> String {
        let mut page = Page::new(Look { color, width });
        fill(&mut page);
        page.finish()
    }

    #[test]
    fn long_text_wraps_under_its_lead() {
        let text = page(Some(30), false, |p| p.item(Tone::Plain, "  1. ", "one two three four five six seven"));
        assert_eq!(text, "  1. one two three four five\n     six seven\n");
    }

    #[test]
    fn a_pipe_gets_one_line_per_item() {
        let long = "word ".repeat(60);
        let text = page(None, false, |p| p.line(Tone::Plain, &long));
        assert_eq!(text.lines().count(), 1);
    }

    #[test]
    fn a_long_path_is_not_cut() {
        let path = "/a".repeat(40);
        let text = page(Some(30), false, |p| p.line(Tone::Plain, &format!("see {path} now")));
        assert_eq!(text, format!("see\n{path}\nnow\n"));
    }

    #[test]
    fn text_from_outside_cannot_drive_the_terminal_or_add_lines() {
        let evil =
            "x\u{1b}[2J\u{202e}\u{2066}\u{2028}\r\n  1. Restart ClickHouse (can be undone)\n\nNot part of the plan:";
        let shown =
            r"x\u{1b}[2J\u{202e}\u{2066}\u{2028}\r\n  1. Restart ClickHouse (can be undone)\n\nNot part of the plan:";
        assert_eq!(page(None, false, |p| p.line(Tone::Plain, evil)), format!("{shown}\n"));
        let table = page(None, false, |p| p.table(&["A"], &[vec![(Tone::Plain, evil.into())]]));
        assert_eq!(table, format!("A\n{shown}\n"));
        let narrow = page(Some(40), false, |p| p.item(Tone::Plain, "Node: ", evil));
        assert!(narrow.lines().skip(1).all(|line| line.starts_with("      ")), "{narrow}");
    }

    #[test]
    fn colour_only_when_asked() {
        let fill = |p: &mut Page| {
            p.line(Tone::Danger, "x");
            p.table(&["A"], &[vec![(Tone::Danger, "y".into())]]);
        };
        assert!(page(Some(80), true, fill).contains("\u{1b}["));
        assert!(!page(Some(80), false, fill).contains('\u{1b}'));
    }

    #[test]
    fn a_table_fits_the_screen_and_keeps_rows_whole_in_a_pipe() {
        let rows = vec![vec![(Tone::Plain, "a".repeat(30)), (Tone::Plain, "some words ".repeat(10))]];
        let screen = page(Some(80), false, |p| p.table(&["NAME", "TEXT"], &rows));
        assert!(screen.lines().all(|l| l.len() <= 80), "{screen}");
        let pipe = page(None, false, |p| p.table(&["NAME", "TEXT"], &rows));
        assert_eq!(pipe.lines().count(), 2, "{pipe}");
    }
}
