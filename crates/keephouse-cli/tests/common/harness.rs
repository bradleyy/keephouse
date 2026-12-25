//! Runs whole commands in this process, with a made-up terminal and Ctrl-C.

#![allow(dead_code, clippy::unwrap_used)] // Each test file uses its own part of this.

use std::io::{self, BufRead, Cursor, Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use keephouse_cli::backend::Backend;
use keephouse_cli::config::Environment;
use keephouse_cli::terminal::{Look, Terminal};
use keephouse_cli::{Shell, run};
use keephouse_core::ExitCode;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::common::NEW_NODES;

pub const SCREEN: Look = Look { color: false, width: Some(80) };
pub const PIPE: Look = Look { color: false, width: None };

/// A stream that keeps what is written, and can break after some writes.
#[derive(Clone)]
pub struct Stream {
    pub text: Arc<Mutex<Vec<u8>>>,
    pub writes_left: Arc<AtomicUsize>,
    pub then: io::ErrorKind,
    /// Presses Ctrl-C when it has this text.
    pub ctrl_c_at: Option<(&'static str, UnboundedSender<()>)>,
    /// Takes this long for each write.
    pub slow: Duration,
}

impl Stream {
    pub fn new() -> Self {
        Self::breaking_after(usize::MAX, io::ErrorKind::BrokenPipe)
    }
    pub fn breaking_after(writes: usize, then: io::ErrorKind) -> Self {
        Self { text: Arc::default(), writes_left: Arc::new(writes.into()), then, ctrl_c_at: None, slow: Duration::ZERO }
    }
    pub fn text(&self) -> String {
        String::from_utf8(self.text.lock().unwrap().clone()).unwrap()
    }
}

impl Write for Stream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        std::thread::sleep(self.slow);
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 {
            return Err(self.then.into());
        }
        self.writes_left.store(left - 1, Ordering::SeqCst);
        self.text.lock().unwrap().extend_from_slice(bytes);
        let seen = self.text();
        if let Some((_, keyboard)) = self.ctrl_c_at.take_if(|(text, _)| seen.contains(*text)) {
            keyboard.send(()).unwrap();
            // Let it arrive before the news that this was written.
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Fails the test when anybody reads it.
pub struct NobodyThere;

impl Read for NobodyThere {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        panic!("asked a question that nobody can answer")
    }
}

impl BufRead for NobodyThere {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        panic!("asked a question that nobody can answer")
    }
    fn consume(&mut self, _: usize) {}
}

/// A person who looks at the prompt and says nothing. Dropping the sender ends the input.
pub struct Silent(pub std::sync::mpsc::Receiver<()>);

impl Read for Silent {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        let _ = self.0.recv();
        Ok(0)
    }
}

pub struct Kh<'a> {
    pub backend: &'a dyn Backend,
    pub input: Option<Box<dyn BufRead + Send>>,
    pub look: Look,
    pub out: Stream,
    pub signals: UnboundedReceiver<()>,
    /// Lines for the section of the cluster in the config file.
    pub config: &'a str,
    /// A hang must fail the test, not stall it. In real time, also when the test has stopped the clock of tokio.
    pub patience: Duration,
}

pub struct Ran {
    pub code: ExitCode,
    pub out: String,
    pub err: String,
}

impl<'a> Kh<'a> {
    /// Nobody at the keyboard, output to a pipe, and every setting that some command needs but `backups`.
    pub fn new(backend: &'a dyn Backend) -> Self {
        Self {
            backend,
            input: None,
            look: PIPE,
            out: Stream::new(),
            signals: unbounded_channel().1,
            config: NEW_NODES,
            patience: Duration::from_secs(20),
        }
    }

    /// Someone at a terminal, 80 columns wide, who types this.
    pub fn typing(self, text: &str) -> Self {
        Self { input: Some(Box::new(Cursor::new(text.to_owned()))), look: SCREEN, ..self }
    }

    pub async fn run(self, line: &str) -> Ran {
        self.start(line).await.0
    }

    /// The same, and wait for what is printed after the end. On a stopped clock the time that a command gives its last
    /// words is over at once.
    pub async fn run_to_the_last_word(self, line: &str) -> Ran {
        let (ran, streams, folder) = self.start(line).await;
        let is_written = || streams.iter().all(|stream| Arc::strong_count(&stream.text) == 1);
        for _ in 0..10_000 {
            if is_written() {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(is_written(), "still printing");
        let [out, err] = streams.map(|stream| stream.text().replace(&folder, "/work"));
        Ran { out, err, ..ran }
    }

    async fn start(self, line: &str) -> (Ran, [Stream; 2], String) {
        let folder = tempfile::tempdir().unwrap();
        let config = "[clusters.prod]\nprovider = \"aws\"\nclickhouse_cluster = \"main\"\n";
        std::fs::write(folder.path().join("kh.toml"), format!("{config}{}", self.config)).unwrap();
        let (out, err) = (self.out, Stream::new());
        let can_ask = self.input.is_some();
        let input = self.input.unwrap_or_else(|| Box::new(NobodyThere));
        let mut terminal = Terminal::new(input, Box::new(out.clone()), Box::new(err.clone()));
        terminal.out_look = self.look;
        terminal.err_look = self.look;
        terminal.can_ask = can_ask;
        let shell = Shell {
            backend: self.backend,
            terminal,
            environment: Environment { working_dir: Ok(folder.path().into()), kh_config: None, config_home: None },
            signals: self.signals,
        };
        let args = std::iter::once("kh").chain(line.split_whitespace()).map(Into::into).collect();
        let code = within(self.patience, run(args, shell)).await;
        let folder = folder.path().to_str().unwrap().to_owned();
        let words = |stream: &Stream| stream.text().replace(&folder, "/work");
        (Ran { code, out: words(&out), err: words(&err) }, [out, err], folder)
    }
}

/// A timer of tokio would not do: on a stopped clock it goes off as soon as nothing else has a time, which is whenever
/// `work` waits for its output to be written.
async fn within<T>(patience: Duration, work: impl Future<Output = T>) -> T {
    let (_still_here, gone) = std::sync::mpsc::channel::<()>();
    let (late, too_late) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        if gone.recv_timeout(patience) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
            let _ = late.send(());
        }
    });
    tokio::select! {
        done = work => done,
        Ok(()) = too_late => panic!("still running after {patience:?}"),
    }
}

pub fn keyboard() -> (UnboundedSender<()>, UnboundedReceiver<()>) {
    unbounded_channel()
}
