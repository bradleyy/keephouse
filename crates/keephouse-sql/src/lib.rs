//! Reads ClickHouse SQL scripts for the migration engine.
//!
//! - [`Lexer`] cuts text into tokens by ClickHouse's own rules. Every byte belongs to a token.
//! - [`split`] cuts a script into [`Statement`]s, and refuses what it cannot cut safely.
//! - [`Statement::describe`] says what a statement does, to which objects, and which columns it states.
//! - [`Statement::with_on_cluster`] adds or replaces the `ON CLUSTER` clause.
//! - [`Statement::with_condition`] limits a DELETE or UPDATE to fewer rows.
//! - [`Statement::fingerprint`] stays the same when only comments or spacing change.
//! - [`Tokens`] is for what these do not answer, such as the arguments of an engine.
//!
//! This is not a full parser, and only the server can say whether a statement is valid. What is not
//! recognised is never guessed: the kind is [`Kind::Other`] and a list of columns is `None`.

mod alter;
mod column;
mod cursor;
mod describe;
mod expression;
mod insert;
mod lexer;
mod name;
mod rewrite;
mod split;
mod system;
mod tokens;

pub use alter::{AlterCommand, AlterKind};
pub use column::{Column, ColumnDefault, DefaultKind};
pub use describe::{Description, Kind, Object};
pub use lexer::{LexError, Lexer, Token, TokenKind};
pub use name::ObjectName;
pub use rewrite::{ConditionError, RewriteError};
pub use split::{SplitError, SplitErrorKind, Statement, split};
pub use tokens::Tokens;
