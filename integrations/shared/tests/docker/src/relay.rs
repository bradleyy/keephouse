//! A way to ClickHouse that is slow, or that breaks.

use std::io::{Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::process::Child;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::{ClickHouse, end, wait_until_it_says};

pub struct Relay {
    pub url: String,
    /// The connections, or `None` while it is cut.
    open: Arc<Mutex<Option<Vec<TcpStream>>>>,
}

impl Relay {
    /// Passes everything on to `to`, but takes its time with each question.
    pub fn new(to: String, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let open = Arc::new(Mutex::new(Some(Vec::new())));
        let connections = open.clone();
        std::thread::spawn(move || {
            for client in listener.incoming().map(Result::unwrap) {
                // A client that is not taken up here is hung up on.
                let Some(open) = &mut *connections.lock().unwrap() else { continue };
                open.push(client.try_clone().unwrap());
                let server = TcpStream::connect(to.trim_start_matches("http://")).unwrap();
                let (mut answers, mut back) = (server.try_clone().unwrap(), client.try_clone().unwrap());
                std::thread::spawn(move || std::io::copy(&mut answers, &mut back));
                std::thread::spawn(move || {
                    let (mut client, mut server, mut buffer) = (client, server, [0; 65536]);
                    while let Ok(length @ 1..) = client.read(&mut buffer) {
                        std::thread::sleep(delay);
                        if server.write_all(&buffer[..length]).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Self { url, open }
    }

    pub fn cut(&self) {
        for connection in self.open.lock().unwrap().take().into_iter().flatten() {
            let _ = connection.shutdown(Shutdown::Both);
        }
    }

    pub fn mend(&self) {
        self.open.lock().unwrap().get_or_insert_default();
    }
}

/// A migration whose second step takes long enough to lose the answer to it.
pub const SLOW: &str = "CREATE TABLE slow (a UInt8) ENGINE = MergeTree ORDER BY a;\n\
                        INSERT INTO slow SELECT sleepEachRow(1) FROM numbers(8) \
                        SETTINGS max_block_size = 1, max_threads = 1;\n-- down\nDROP TABLE slow;";

impl Relay {
    /// Cut it while the second step of [`SLOW`] is at work, which this `run` with `--json` applies through it.
    #[track_caller]
    pub fn cut_in_the_slow_step(&self, clickhouse: &ClickHouse, database: &str, run: &mut Child) {
        wait_until_it_says(run.stdout.as_mut().unwrap(), "insert into slow");
        let at_work = "SELECT count() FROM system.processes WHERE current_database = currentDatabase() \
                       AND query_kind = 'Insert' AND query LIKE '%sleepEachRow%'";
        while clickhouse.sql(database, at_work) == "0" {
            assert!(run.try_wait().unwrap().is_none(), "it has ended before its answer could be lost");
        }
        self.cut();
    }

    /// The same, but only for a moment. The run has to find in the log of the server that the step was done.
    #[track_caller]
    pub fn lose_the_answer(&self, clickhouse: &ClickHouse, database: &str, mut run: Child) {
        self.cut_in_the_slow_step(clickhouse, database, &mut run);
        self.mend();
        let run = end(run);
        assert_eq!((run.code, clickhouse.sql(database, "SELECT count() FROM slow").as_str()), (0, "8"), "{run:?}");
        assert!(!run.out.contains(r#""step":2,"how":"reply""#), "the answer was not lost: {run:?}");
    }
}
