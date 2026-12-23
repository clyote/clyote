//! MySQL destination using InnoDB and the shared fenced commit protocol.
mod cdc;
mod cdc_log;
mod charset;
mod config;
mod control;
mod receipt;
mod refusal;
mod run;
mod sink;
pub mod source;
mod sql;
mod statements;
mod table_layout;
mod where_rules;

pub use config::register;
pub use run::MysqlRuntime;
pub use source::{MysqlSource, register_source};

const DESTINATION_TYPE: &str = "mysql";
pub const COMMIT_PREFIX: &str = "mysql-commits";

use clyote_core::digest::sha256_hex as digest;

#[cfg(test)]
mod tests;
