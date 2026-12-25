//! Standard input and output, as real streams or as buffers in a test.

use std::io::{self, BufRead, BufReader, ErrorKind, IsTerminal, Write};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Mutex, PoisonError};
use std::thread;

use console::Term;
use keephouse_core::{Error, Result as CoreResult};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::oneshot;

/// How text may look on one stream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Look {
    pub color: bool,
    /// `None` when nobody reads it on a screen: then nothing is wrapped, and each table row is one line.
    pub width: Option<usize>,
}

pub struct Terminal {
    out: Writer,
    err: Writer,
    input: Mutex<Box<dyn BufRead + Send>>,
    pub out_look: Look,
    pub err_look: Look,
    /// Somebody sees standard output and can answer. False when either end is a pipe or a file, because then a
    /// question could hang, or could be answered by someone who never saw the plan.
    pub can_ask: bool,
}

impl Terminal {
    #[must_use]
    pub fn new(input: Box<dyn BufRead + Send>, out: Box<dyn Write + Send>, err: Box<dyn Write + Send>) -> Self {
        Self {
            out: Writer::new(out),
            err: Writer::new(err),
            input: Mutex::new(input),
            out_look: Look::default(),
            err_look: Look::default(),
            can_ask: false,
        }
    }

    /// The streams of this process.
    #[must_use]
    pub fn process() -> Self {
        let look = |term: &Term| Look {
            color: term.features().colors_supported(), // This also looks at NO_COLOR and TERM.
            width: term.size_checked().filter(|_| term.is_term()).map(|(_, columns)| usize::from(columns)),
        };
        Self {
            out_look: look(&Term::stdout()),
            err_look: look(&Term::stderr()),
            can_ask: io::stdin().is_terminal() && io::stdout().is_terminal(),
            ..Self::new(Box::new(BufReader::new(io::stdin())), Box::new(io::stdout()), Box::new(io::stderr()))
        }
    }

    /// Print `text` after everything that was printed before it, and wait until it is written. That can take forever:
    /// a pager may have stopped reading.
    ///
    /// # Errors
    /// When the text could not be written.
    pub async fn out(&self, text: &str) -> io::Result<()> {
        self.out.write(text).await
    }

    /// Print `text` without waiting for it. For events of a running plan: a reader who stopped reading must not stop a
    /// node replacement half way.
    pub fn queue(&self, text: &str) {
        drop(self.out.send(text));
    }

    /// Print to standard error. When that fails there is nowhere left to say so.
    pub async fn err(&self, text: &str) {
        let _ = self.err.write(text).await;
    }

    /// Where log lines go.
    pub(crate) fn log(&self) -> impl Fn() -> Writer + Send + Sync + 'static {
        let err = self.err.clone();
        move || err.clone()
    }

    /// Read one line. `None` at the end of the input.
    ///
    /// # Errors
    /// When reading fails.
    pub fn read_line(&self) -> io::Result<Option<String>> {
        let mut line = String::new();
        let read = self.input.lock().unwrap_or_else(PoisonError::into_inner).read_line(&mut line)?;
        Ok((read > 0).then(|| line.trim_end_matches(['\r', '\n']).to_owned()))
    }

    /// Read all of the input.
    ///
    /// # Errors
    /// When reading fails, or what is there is no text.
    pub fn read_all(&self) -> io::Result<String> {
        let mut text = String::new();
        self.input.lock().unwrap_or_else(PoisonError::into_inner).read_to_string(&mut text)?;
        Ok(text)
    }
}

/// A stream with a thread of its own. When its reader stops reading, that thread waits, and the task that listens for
/// Ctrl-C does not.
#[derive(Clone)]
pub(crate) struct Writer(Sender<(String, oneshot::Sender<io::Result<()>>)>);

impl Writer {
    fn new(mut stream: Box<dyn Write + Send>) -> Self {
        let (sender, texts) = channel::<(String, oneshot::Sender<io::Result<()>>)>();
        // Without a thread nobody holds `texts`, and then every write fails and says so.
        let _ = thread::Builder::new().name("kh-output".into()).spawn(move || {
            for (text, done) in texts {
                let result = stream.write_all(text.as_bytes()).and_then(|()| stream.flush());
                let _ = done.send(result);
            }
        });
        Self(sender)
    }

    fn send(&self, text: &str) -> oneshot::Receiver<io::Result<()>> {
        let (done, written) = oneshot::channel();
        // If this fails, `done` is dropped, and whoever waits for `written` learns it.
        let _ = self.0.send((text.to_owned(), done));
        written
    }

    async fn write(&self, text: &str) -> io::Result<()> {
        self.send(text).await.unwrap_or_else(|_| Err(io::Error::other("the output is closed")))
    }
}

/// For log lines. Each one comes whole.
impl Write for Writer {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        drop(self.send(&String::from_utf8_lossy(line)));
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Listen for Ctrl-C and SIGTERM from now on. Each one arrives as a message instead of ending the process.
///
/// # Errors
/// When the system refuses to install the handler.
pub fn signals() -> CoreResult<UnboundedReceiver<()>> {
    let (sender, receiver) = unbounded_channel();
    for kind in [SignalKind::interrupt(), SignalKind::terminate()] {
        let mut stream =
            signal(kind).map_err(|e| Error::Other(format!("cannot listen for Ctrl-C and SIGTERM: {e}").into()))?;
        let sender = sender.clone();
        tokio::spawn(async move { while stream.recv().await.is_some() && sender.send(()).is_ok() {} });
    }
    Ok(receiver)
}

/// Whether the reader went away, as `head` does. That is their choice and no failure.
#[must_use]
pub fn reader_left(error: &io::Error) -> bool {
    error.kind() == ErrorKind::BrokenPipe
}
