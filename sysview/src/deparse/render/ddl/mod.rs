//! DDL, index, constraint and function rendering.

mod alter;
mod create;

pub(crate) use alter::{write_alter_at, write_comment_at, write_drop, write_truncate};
pub(crate) use create::{write_create_at, write_index_elem_at};
