//! Reads ClickHouse SQL scripts for the migration engine.
//!
//! - [`Lexer`] cuts text into tokens by ClickHouse's own rules. Every byte belongs to a token.
//! - [`split`] cuts a script into [`Statement`]s, and refuses what it cannot cut safely.
//! - [`Statement::describe`] says what a statement does and to which objects, which columns and TTL
//!   rules it states, and which tables it reads.
//! - [`Statement::with_on_cluster`] adds or replaces the `ON CLUSTER` clause.
//! - [`Statement::with_condition`] limits a DELETE or UPDATE to fewer rows.
//! - [`Statement::fingerprint`] stays the same when only comments or spacing change.
//!
//! - [`Tokens`] is for what these do not answer, such as the arguments of an engine.
//!
//! This is not a full parser, and only the server can say whether a statement is valid. What is not
//! recognised is said to be so and never guessed: the kind is [`Kind::Other`], a list of columns or
//! rules is `None`, and [`Reads::unclear`] holds the places that may read more tables.

mod alter;
mod column;
mod cursor;
mod describe;
mod insert;
mod lexer;
mod name;
mod reads;
mod rewrite;
mod split;
mod system;
mod tokens;

pub use alter::{AlterCommand, AlterKind};
pub use column::{Column, ColumnDefault, DefaultKind, TtlKind, TtlRule};
pub use describe::{CreateAs, Description, Kind, Object};
pub use lexer::{LexError, Lexer, Token, TokenKind};
pub use name::{Name, ObjectName};
pub use reads::{Reads, Source, SourceKind};
pub use rewrite::{ConditionError, RewriteError};
pub use split::{SplitError, SplitErrorKind, Statement, split};
pub use tokens::Tokens;
