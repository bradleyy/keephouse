//! ClickHouse access for keephouse: HTTP, through a node, and typed system tables.
//!
//! [`DirectSql`] talks to a node's HTTP port. [`ExecSql`] runs `clickhouse-client` on the node and
//! needs no open port. Both check, encode and send a statement the same way and explain a failure
//! in the same words, so callers never need to know which one they hold. [`system`] reads the
//! system tables into structs.
//!
//! What both promise:
//!
//! - One call runs one statement. ClickHouse's HTTP port silently ignores whatever follows
//!   `INSERT ... VALUES (...);`, and `clickhouse-client` runs it, so more than one is refused.
//! - An answer is complete or it is an error. That includes an error that arrives after the first
//!   rows, a broken connection and output the provider cut short.
//! - The profile of the ClickHouse user cannot cut a result short, as `limit = 100` or
//!   `max_rows_to_read` with `read_overflow_mode = 'break'` would do. Every row counts, in a read
//!   and in `INSERT ... SELECT`, unless the caller's own [`Query`](keephouse_core::sql::Query) says
//!   otherwise.
//! - A statement that times out is cancelled on the server, and the error says how that went.
//! - Only a read that never reached the server is sent again. A statement that certainly did not run
//!   fails with [`Error::NotSent`](keephouse_core::Error::NotSent), or is refused.
//! - Of a statement marked as [secret](keephouse_core::sql::Query::secret), an error keeps only the
//!   code and the name of what went wrong. `system.query_log` does not have it either: `log_queries` is
//!   off, unless the caller turns it on. With `ON CLUSTER` it is refused, because Keeper would keep its
//!   text. The server's own log is out of reach: at level `debug` it has every statement, and at `error`
//!   already those that failed. `system.text_log` and `system.errors` then have the error with its values.
//!
//! One statement works over HTTP only: `INSERT ... VALUES (now())`, with something to work out in it.
//! See [`ExecSql`] for the reason. `INSERT ... SELECT now()` works with both.
//!
//! `query` runs with `readonly = 2`. The server then refuses writes to tables, DDL, `SYSTEM` and
//! `GRANT`, but it still allows `KILL QUERY`, `BACKUP` and temporary tables, and 26.3 and 26.8 also
//! allow `INSERT INTO FUNCTION file(...)`. It guards against mistakes, not against hostile SQL. `CHECK GRANT` runs without it,
//! because its answer is about the mode it runs in.
//!
//! Parameters and settings are no place for a secret by themselves: ClickHouse writes both to its query log. Mark the
//! statement as secret.

mod credentials;
mod direct;
mod exec;
mod reply;
mod seal;
mod statement;
pub mod system;
mod transport;

pub use credentials::Credentials;
pub use direct::DirectSql;
pub use exec::ExecSql;
