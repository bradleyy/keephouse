//! Where `ON CLUSTER` goes in a `SYSTEM` statement.

use crate::cursor::Cursor;

/// What commands are made of that take the clause. It follows the last of these words. The rest, such as
/// `REFRESH VIEW`, `SHUTDOWN` or `ENABLE FAILPOINT`, cannot have it or do not belong in a migration.
const WORDS: &str = "AI ASYNC ASYNCHRONOUS BLOBS BLOCKING CACHE CACHES CALL CLEANUP CLEAR CLIENT COLUMNS COMPILED \
    CONDITION CONFIG CONNECTIONS DATABASE DDL DICTIONARIES DICTIONARY DISK DISTRIBUTED DNS DROP EMBEDDED \
    ENCRYPTION EXPRESSION FETCHES FILE FILESYSTEM FLUSH FUNCTION FUNCTIONS HEADER HEADERS ICEBERG IN INDEX INSERT \
    KEY LOAD LOADING LOG LOGS MARK MERGE MERGES METADATA METRICS MMAP MOVES OBJECT PAGE PAIMON PARQUET PARTS POINT \
    POLYGON POSTINGS PREWARM PRIMARY PULLING QUERIES QUERY QUEUE QUEUES READY RECONNECT REDUCE RELOAD REPLICA \
    REPLICAS REPLICATED REPLICATION RESET RESTART RESTORE RESULT S3 SCHEDULE SENDS SERIES SIMILARITY START \
    STATISTICS STOP STORAGE SYNC TEXT TIME TOKENS TTL UNCOMPRESSED UNLOAD UNREADY UPDATE USERS VECTOR VIRTUAL WAIT \
    WORKER ZOOKEEPER";

/// Only a name follows these, and it may look like one of the words: `STOP MERGES logs`.
const LAST: &str = "CACHE CACHES CLEANUP DICTIONARY FETCHES FUNCTION KEY LOG LOGS MERGE MERGES MOVES QUEUE QUEUES \
    REPLICA SENDS UPDATE";

/// Moves to the place of the clause. False if the command does not take it, or is not known.
pub(crate) fn to_cluster(c: &mut Cursor<'_>) -> bool {
    let is_any = |c: &Cursor<'_>, words: &str| words.split(' ').any(|word| c.at_keywords(word));
    let mut count = 0;
    let (mut has_arguments, mut is_over) = (false, false);
    while !is_over && is_any(c, WORDS) {
        // These have the clause behind their arguments.
        has_arguments |= c.at_any(&["DISTRIBUTED CACHE", "FILESYSTEM CACHE", "QUERY CACHE"]);
        // `REPLICA READY` begins with one of them.
        is_over = count > 0 && is_any(c, LAST);
        c.bump();
        count += 1;
    }
    // `FLUSH DISTRIBUTED logs.events`
    if c.at_sign(".") {
        c.back();
        count -= 1;
    }
    while has_arguments && !c.at_end_clauses() {
        c.skip();
    }
    count > 1 && !c.at_keywords("VIEW")
}
