//! The `SYSTEM` commands: which of them take `ON CLUSTER`, and where.

use crate::cursor::Cursor;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// `ON CLUSTER` follows the command words.
    AfterWords,
    /// `ON CLUSTER` follows the arguments.
    AfterArguments,
    Nowhere,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    None,
    /// Tables, dictionaries or a function, often optional.
    Names,
    /// `… FROM TABLE t`, `… FROM DATABASE d` or `… FOR TABLE t`, always optional.
    Labelled,
}

use Place::{AfterArguments, AfterWords, Nowhere};
use Target::{Labelled, Names};

const COMMANDS: [(&str, Place, Target); 101] = [
    ("SHUTDOWN", AfterWords, Target::None),
    ("KILL", AfterWords, Target::None),
    ("SUSPEND", AfterWords, Target::None),
    ("RELOAD DICTIONARY", AfterWords, Names),
    ("UNLOAD DICTIONARY", AfterWords, Names),
    ("RELOAD DICTIONARIES", AfterWords, Target::None),
    ("UNLOAD DICTIONARIES", AfterWords, Target::None),
    ("RELOAD EMBEDDED DICTIONARIES", AfterWords, Target::None),
    ("RELOAD FUNCTION", AfterWords, Names),
    ("RELOAD FUNCTIONS", AfterWords, Target::None),
    ("RELOAD MODEL", AfterWords, Target::None),
    ("RELOAD MODELS", AfterWords, Target::None),
    ("RELOAD CONFIG", AfterWords, Target::None),
    ("RELOAD USERS", AfterWords, Target::None),
    ("RELOAD ASYNCHRONOUS METRICS", AfterWords, Target::None),
    ("RESTART DISK", AfterWords, Target::None),
    ("RESTART REPLICA", AfterWords, Names),
    ("RESTART REPLICAS", AfterWords, Target::None),
    ("RESTORE REPLICA", AfterWords, Names),
    ("RESTORE DATABASE REPLICA", AfterWords, Names),
    ("SYNC REPLICA", AfterWords, Names),
    ("SYNC DATABASE REPLICA", AfterWords, Names),
    ("SYNC MERGES", AfterWords, Names),
    ("SYNC TRANSACTION LOG", AfterWords, Target::None),
    ("SYNC FILE CACHE", AfterWords, Target::None),
    ("SYNC FILESYSTEM CACHE", AfterArguments, Target::None),
    ("REPLICA READY", AfterWords, Target::None),
    ("REPLICA UNREADY", AfterWords, Target::None),
    ("DROP REPLICA", AfterWords, Labelled),
    ("DROP DATABASE REPLICA", AfterWords, Labelled),
    ("DROP CATALOG REPLICA", Nowhere, Target::None),
    ("WAIT LOADING PARTS", AfterWords, Names),
    ("WAIT BLOBS CLEANUP", AfterWords, Target::None),
    ("RECONNECT ZOOKEEPER", AfterWords, Target::None),
    ("RESET DDL WORKER", AfterWords, Target::None),
    ("RESET COVERAGE", AfterWords, Target::None),
    ("SET COVERAGE TEST", Nowhere, Target::None),
    ("SCHEDULE MERGE", AfterWords, Names),
    ("STOP MERGES", AfterWords, Names),
    ("START MERGES", AfterWords, Names),
    ("STOP TTL MERGES", AfterWords, Names),
    ("START TTL MERGES", AfterWords, Names),
    ("STOP MOVES", AfterWords, Names),
    ("START MOVES", AfterWords, Names),
    ("STOP FETCHES", AfterWords, Names),
    ("START FETCHES", AfterWords, Names),
    ("STOP REPLICATED SENDS", AfterWords, Names),
    ("START REPLICATED SENDS", AfterWords, Names),
    ("STOP REPLICATION QUEUES", AfterWords, Names),
    ("START REPLICATION QUEUES", AfterWords, Names),
    ("STOP PULLING REPLICATION LOG", AfterWords, Names),
    ("START PULLING REPLICATION LOG", AfterWords, Names),
    ("STOP CLEANUP", AfterWords, Names),
    ("START CLEANUP", AfterWords, Names),
    ("STOP VIRTUAL PARTS UPDATE", AfterWords, Names),
    ("START VIRTUAL PARTS UPDATE", AfterWords, Names),
    ("STOP REDUCE BLOCKING PARTS", AfterWords, Names),
    ("START REDUCE BLOCKING PARTS", AfterWords, Names),
    ("STOP DISTRIBUTED SENDS", AfterWords, Names),
    ("START DISTRIBUTED SENDS", AfterWords, Names),
    ("STOP REPLICATED DDL QUERIES", AfterWords, Target::None),
    ("START REPLICATED DDL QUERIES", AfterWords, Target::None),
    ("STOP THREAD FUZZER", AfterWords, Target::None),
    ("START THREAD FUZZER", AfterWords, Target::None),
    ("STOP LISTEN", AfterWords, Target::None),
    ("START LISTEN", AfterWords, Target::None),
    ("LOAD PRIMARY KEY", AfterWords, Names),
    ("UNLOAD PRIMARY KEY", AfterWords, Names),
    ("PREWARM MARK CACHE", AfterWords, Names),
    ("PREWARM PRIMARY INDEX CACHE", AfterWords, Names),
    ("FLUSH LOGS", AfterWords, Names),
    ("FLUSH DISTRIBUTED", AfterWords, Names),
    ("FLUSH ASYNC INSERT QUEUE", AfterWords, Names),
    ("FLUSH OBJECT STORAGE QUEUE", AfterWords, Names),
    ("JEMALLOC PURGE", AfterWords, Target::None),
    ("JEMALLOC ENABLE PROFILE", AfterWords, Target::None),
    ("JEMALLOC DISABLE PROFILE", AfterWords, Target::None),
    ("JEMALLOC FLUSH PROFILE", AfterWords, Target::None),
    ("REFRESH VIEW", Nowhere, Names),
    ("WAIT VIEW", Nowhere, Names),
    ("STOP VIEW", Nowhere, Names),
    ("START VIEW", Nowhere, Names),
    ("PAUSE VIEW", Nowhere, Names),
    ("CANCEL VIEW", Nowhere, Names),
    ("TEST VIEW", Nowhere, Names),
    ("STOP REPLICATED VIEW", Nowhere, Names),
    ("START REPLICATED VIEW", Nowhere, Names),
    ("STOP VIEWS", Nowhere, Target::None),
    ("START VIEWS", Nowhere, Target::None),
    ("PAUSE VIEWS", Nowhere, Target::None),
    ("UNFREEZE", Nowhere, Target::None),
    ("UNLOCK SNAPSHOT", Nowhere, Target::None),
    ("ENABLE FAILPOINT", Nowhere, Target::None),
    ("DISABLE FAILPOINT", Nowhere, Target::None),
    ("DISABLE ALL FAILPOINTS", Nowhere, Target::None),
    ("WAIT FAILPOINT", Nowhere, Target::None),
    ("NOTIFY FAILPOINT", Nowhere, Target::None),
    ("ALLOCATE MEMORY", Nowhere, Target::None),
    ("FREE MEMORY", Nowhere, Target::None),
    ("INSTRUMENT ADD", Nowhere, Target::None),
    ("INSTRUMENT REMOVE", Nowhere, Target::None),
];

/// The caches of `SYSTEM CLEAR … CACHE`, which older servers call `SYSTEM DROP … CACHE`.
const CACHES: [(&str, Place, Target); 33] = [
    ("DNS CACHE", AfterWords, Target::None),
    ("CONNECTIONS CACHE", AfterWords, Target::None),
    ("MARK CACHE", AfterWords, Target::None),
    ("PRIMARY INDEX CACHE", AfterWords, Target::None),
    ("STATISTICS CACHE", AfterWords, Target::None),
    ("UNCOMPRESSED CACHE", AfterWords, Target::None),
    ("INDEX MARK CACHE", AfterWords, Target::None),
    ("INDEX UNCOMPRESSED CACHE", AfterWords, Target::None),
    ("VECTOR SIMILARITY INDEX CACHE", AfterWords, Labelled),
    ("TEXT INDEX TOKENS CACHE", AfterWords, Target::None),
    ("TEXT INDEX HEADER CACHE", AfterWords, Target::None),
    ("TEXT INDEX POSTINGS CACHE", AfterWords, Target::None),
    ("TEXT INDEX CACHES", AfterWords, Target::None),
    ("COLUMNS CACHE", AfterWords, Target::None),
    ("MMAP CACHE", AfterWords, Target::None),
    ("QUERY CONDITION CACHE", AfterWords, Target::None),
    ("AI CALL RESULT CACHE", AfterWords, Target::None),
    ("ENCRYPTION HEADERS CACHE", AfterWords, Target::None),
    ("QUERY CACHE", AfterArguments, Target::None),
    ("COMPILED EXPRESSION CACHE", AfterWords, Target::None),
    ("ICEBERG METADATA CACHE", AfterWords, Target::None),
    ("PAIMON METADATA CACHE", AfterWords, Target::None),
    ("PARQUET METADATA CACHE", AfterWords, Target::None),
    ("POINT IN POLYGON CACHE", AfterWords, Target::None),
    ("FILESYSTEM CACHE", AfterArguments, Target::None),
    ("DISTRIBUTED CACHE", AfterArguments, Target::None),
    ("DISK METADATA CACHE", AfterWords, Target::None),
    ("PAGE CACHE", AfterWords, Target::None),
    ("SCHEMA CACHE", Nowhere, Target::None),
    ("FORMAT SCHEMA CACHE", Nowhere, Target::None),
    ("AVRO SCHEMA CACHE", AfterWords, Target::None),
    ("S3 CLIENT CACHE", AfterWords, Target::None),
    ("TIME SERIES CACHES", AfterWords, Names),
];

/// Moves past the command words. `None` if they are not known.
pub(crate) fn command(cursor: &mut Cursor<'_>) -> Option<(Place, Target)> {
    let mut cache = *cursor;
    if (cache.keywords("CLEAR") || cache.keywords("DROP"))
        && let Some((_, place, target)) = CACHES.iter().find(|(words, ..)| cache.keywords(words))
    {
        *cursor = cache;
        return Some((*place, *target));
    }
    COMMANDS.iter().find(|(words, ..)| cursor.keywords(words)).map(|(_, place, target)| (*place, *target))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Docker tests hold the corpus against real servers, and so every line of these tables.
    #[test]
    fn every_command_is_in_the_corpus() {
        const CORPUS: &str = include_str!("../tests/corpus/system.sql");
        let is_there = |words: &str| {
            let start = format!("SYSTEM {words}");
            CORPUS.lines().any(|line| line.strip_prefix(&start).is_some_and(|rest| rest.starts_with([' ', ';'])))
        };
        for (words, ..) in COMMANDS {
            assert!(is_there(words), "SYSTEM {words}");
        }
        for (words, ..) in CACHES {
            assert!(is_there(&format!("DROP {words}")) || is_there(&format!("CLEAR {words}")), "SYSTEM CLEAR {words}");
        }
    }
}
