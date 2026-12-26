//! ClickHouse access for keephouse: HTTP, through a node, and typed system tables.
//!
//! [`DirectSql`] talks to a node's HTTP port, [`ExecSql`] runs `clickhouse-client` on the node. Both check, encode and
//! send a statement the same way. What both promise:
//!
//! - One call runs one statement. The HTTP port ignores what follows `INSERT ... VALUES (...);`, and
//!   `clickhouse-client` runs it, so more than one is refused.
//! - An answer is complete or it is an error, also when the error arrives after the first rows.
//! - The profile of the ClickHouse user cannot make a result shorter, as `limit = 100` would. Only the caller's own
//!   [`Query`](keephouse_core::sql::Query) can.
//! - A statement that times out is cancelled on the server, and the error says how that went.
//! - Only a read that never reached the server is sent again. A statement that certainly did not run fails with
//!   [`Error::NotSent`](keephouse_core::Error::NotSent), or is refused.
//! - Of a [secret](keephouse_core::sql::Query::secret) statement, an error keeps only the code and the name of what went
//!   wrong, and `system.query_log` has nothing. With `ON CLUSTER` it is refused, because Keeper would keep its text. The
//!   server's own log is out of reach.
//!
//! `query` runs with `readonly = 2`. That guards against mistakes, not against hostile SQL: `KILL QUERY`, `BACKUP` and
//! temporary tables still work, and in 26.3 and 26.8 `INSERT INTO FUNCTION file(...)`.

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
