//! Shared `<prefix>_sys` control-plane routing for the `anydb` SQL schema.

use anydb_exec::DataRow;
use ihash::HashMap;

mod ast;
mod dml;
mod dml_billing;
mod error;
mod func;
mod identity;
mod scan;

/// Preloaded `anydb.*` rows keyed by system relation OID.
pub(crate) type AdminRowMap = HashMap<u32, Vec<DataRow>>;

pub(crate) use dml::AdminDmlReq;
pub(crate) use error::admin_err_diag;
pub(crate) use func::AdminFuncReq;
pub(crate) use identity::admin_identity_of;
pub(crate) use scan::{has_admin_view, preload_admin_rows};
