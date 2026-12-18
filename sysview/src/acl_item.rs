//! PostgreSQL `aclitem` formatting, `aclitem[]` packing, and `aclexplode`.

use core::fmt::Write as _;

use anydb_base::{OrgId, OwnedDatum, RoleId, SqlArray, SqlType};

use crate::{
  error::{Error, Result},
  scan::SysContext,
  source::{
    MetaSource, PRIV_DB_CONNECT, PRIV_DB_CREATE, PRIV_DB_TEMP, PRIV_DELETE, PRIV_INSERT,
    PRIV_REFERENCES, PRIV_SCHEMA_CREATE, PRIV_SCHEMA_USAGE, PRIV_SELECT, PRIV_SEQ_SELECT,
    PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE, TableAclGrantEntry,
  },
};

/// Bootstrap superuser OID used when an explicit `/` grantor is omitted.
const BOOTSTRAP_SUPERUSER_OID: u32 = 10;

/// PG19 privilege bit order matching `ACL_ALL_RIGHTS_STR = "arwdDxtXUCTcsAm"`.
const PG_ACL_RIGHT_LI: [(char, &str); 15] = [
  ('a', "INSERT"),
  ('r', "SELECT"),
  ('w', "UPDATE"),
  ('d', "DELETE"),
  ('D', "TRUNCATE"),
  ('x', "REFERENCES"),
  ('t', "TRIGGER"),
  ('X', "EXECUTE"),
  ('U', "USAGE"),
  ('C', "CREATE"),
  ('T', "TEMPORARY"),
  ('c', "CONNECT"),
  ('s', "SET"),
  ('A', "ALTER SYSTEM"),
  ('m', "MAINTAIN"),
];

/// PG bit indices corresponding to [`AclBitKind`].
const PG_BIT_INSERT: u16 = 1 << 0;
const PG_BIT_SELECT: u16 = 1 << 1;
const PG_BIT_UPDATE: u16 = 1 << 2;
const PG_BIT_DELETE: u16 = 1 << 3;
const PG_BIT_TRUNCATE: u16 = 1 << 4;
const PG_BIT_REFERENCES: u16 = 1 << 5;
const PG_BIT_TRIGGER: u16 = 1 << 6;
const PG_BIT_EXECUTE: u16 = 1 << 7;
const PG_BIT_USAGE: u16 = 1 << 8;
const PG_BIT_CREATE: u16 = 1 << 9;
const PG_BIT_TEMP: u16 = 1 << 10;
const PG_BIT_CONNECT: u16 = 1 << 11;

/// Object class used to map AnyDB compact privilege bitmaps into PG19 `AclMode` bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AclBitKind {
  Relation,
  Database,
  Schema,
  Sequence,
  Routine,
}

/// One decoded row produced by `aclexplode(aclitem[])`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclExplodeRow {
  /// Grantor role OID.
  pub grantor: u32,
  /// Grantee role OID (`0` for `PUBLIC`).
  pub grantee: u32,
  /// PostgreSQL privilege name (`SELECT`, `INSERT`, etc.).
  pub privilege_type: &'static str,
  /// Whether the privilege was granted `WITH GRANT OPTION`.
  pub is_grantable: bool,
}

/// Maps AnyDB per-object privilege bits into PostgreSQL 15-bit `AclMode` masks.
pub(crate) fn to_pg_acl_mask(kind: AclBitKind, bits: u16) -> u16 {
  match kind {
    AclBitKind::Relation => {
      let mut mask = 0_u16;
      if bits & PRIV_SELECT != 0 {
        mask |= PG_BIT_SELECT;
      }
      if bits & PRIV_INSERT != 0 {
        mask |= PG_BIT_INSERT;
      }
      if bits & PRIV_UPDATE != 0 {
        mask |= PG_BIT_UPDATE;
      }
      if bits & PRIV_DELETE != 0 {
        mask |= PG_BIT_DELETE;
      }
      if bits & PRIV_TRUNCATE != 0 {
        mask |= PG_BIT_TRUNCATE;
      }
      if bits & PRIV_REFERENCES != 0 {
        mask |= PG_BIT_REFERENCES;
      }
      if bits & PRIV_TRIGGER != 0 {
        mask |= PG_BIT_TRIGGER;
      }
      mask
    }
    AclBitKind::Database => {
      let mut mask = 0_u16;
      if bits & PRIV_DB_CREATE != 0 {
        mask |= PG_BIT_CREATE;
      }
      if bits & PRIV_DB_TEMP != 0 {
        mask |= PG_BIT_TEMP;
      }
      if bits & PRIV_DB_CONNECT != 0 {
        mask |= PG_BIT_CONNECT;
      }
      mask
    }
    AclBitKind::Schema => {
      let mut mask = 0_u16;
      if bits & PRIV_SCHEMA_USAGE != 0 {
        mask |= PG_BIT_USAGE;
      }
      if bits & PRIV_SCHEMA_CREATE != 0 {
        mask |= PG_BIT_CREATE;
      }
      mask
    }
    AclBitKind::Sequence => {
      let mut mask = 0_u16;
      if bits & PRIV_SEQ_USAGE != 0 {
        mask |= PG_BIT_USAGE;
      }
      if bits & PRIV_SEQ_SELECT != 0 {
        mask |= PG_BIT_SELECT;
      }
      if bits & PRIV_SEQ_UPDATE != 0 {
        mask |= PG_BIT_UPDATE;
      }
      mask
    }
    AclBitKind::Routine => {
      if bits == 0 {
        0
      } else {
        PG_BIT_EXECUTE
      }
    }
  }
}

/// Quotes a role identifier matching PostgreSQL's `putid()`.
pub(crate) fn put_acl_ident(name: &str, out: &mut String) {
  let safe = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
  if !safe {
    out.push('"');
  }
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  if !safe {
    out.push('"');
  }
}

fn format_role_label<S: MetaSource>(source: &S, org: OrgId, role_id: RoleId) -> String {
  if let Some(role) = source.role_by_id(org, role_id) {
    return role.name.to_string();
  }
  if let Some(role) = u32::try_from(role_id.get())
    .ok()
    .and_then(|oid| source.role_by_oid(org, oid))
  {
    return role.name.to_string();
  }
  role_id.get().to_string()
}

/// Formats explicit ACL grants into an `OwnedDatum::Array` (stored as text elements).
///
/// Returns `OwnedDatum::Null` when `grant_li` has no effective privilege entries unless
/// `null_when_empty` is `false`.
pub(crate) fn format_acl_array_datum<S: MetaSource>(
  source: &S,
  org: OrgId,
  fallback_owner: RoleId,
  kind: AclBitKind,
  grant_li: &[TableAclGrantEntry],
  null_when_empty: bool,
) -> OwnedDatum {
  let mut sorted_li: Vec<(u32, u32, TableAclGrantEntry)> = grant_li
    .iter()
    .copied()
    .filter(|(_, bits, ..)| to_pg_acl_mask(kind, *bits) != 0)
    .map(|entry| {
      let grantee_oid = if entry.0.get() == 0 {
        0
      } else {
        source
          .role_by_id(org, entry.0)
          .map_or_else(|| u32::try_from(entry.0.get()).unwrap_or(0), |r| r.pg_oid)
      };
      let eff_grantor = if entry.3.get() == 0 {
        fallback_owner
      } else {
        entry.3
      };
      let grantor_oid = if eff_grantor.get() == 0 {
        BOOTSTRAP_SUPERUSER_OID
      } else {
        source.role_by_id(org, eff_grantor).map_or_else(
          || {
            u32::try_from(eff_grantor.get())
              .ok()
              .filter(|oid| *oid != 0)
              .unwrap_or(BOOTSTRAP_SUPERUSER_OID)
          },
          |r| r.pg_oid,
        )
      };
      (grantee_oid, grantor_oid, entry)
    })
    .collect();

  if sorted_li.is_empty() {
    if null_when_empty {
      return OwnedDatum::Null;
    }
    return OwnedDatum::Array(SqlArray::empty(SqlType::Text));
  }

  sorted_li.sort_by_key(|(grantee_oid, grantor_oid, _)| (*grantee_oid, *grantor_oid));

  let mut item_li = Vec::with_capacity(sorted_li.len());
  for (_, _, (grantee, bits, grant_opt_bits, grantor)) in sorted_li {
    let priv_mask = to_pg_acl_mask(kind, bits);
    if priv_mask == 0 {
      continue;
    }
    let grant_mask = to_pg_acl_mask(kind, grant_opt_bits & bits);
    let mut item = String::new();
    if grantee.get() != 0 {
      let grantee_name = format_role_label(source, org, grantee);
      put_acl_ident(&grantee_name, &mut item);
    }
    item.push('=');
    for (idx, (ch, _)) in PG_ACL_RIGHT_LI.iter().enumerate() {
      let bit = 1_u16 << idx;
      if priv_mask & bit != 0 {
        item.push(*ch);
        if grant_mask & bit != 0 {
          item.push('*');
        }
      }
    }
    item.push('/');
    let eff_grantor = if grantor.get() == 0 {
      fallback_owner
    } else {
      grantor
    };
    let grantor_name = if eff_grantor.get() == 0 {
      format_role_label(source, org, RoleId::new(u64::from(BOOTSTRAP_SUPERUSER_OID)))
    } else {
      format_role_label(source, org, eff_grantor)
    };
    put_acl_ident(&grantor_name, &mut item);
    item_li.push(item);
  }

  if item_li.is_empty() {
    if null_when_empty {
      return OwnedDatum::Null;
    }
    return OwnedDatum::Array(SqlArray::empty(SqlType::Text));
  }

  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// Formats `aclexplode` output rows as composite text records `(grantor,grantee,priv,grantable)`.
pub(crate) fn format_aclexplode_text_array(row_li: &[AclExplodeRow]) -> OwnedDatum {
  if row_li.is_empty() {
    return OwnedDatum::Array(SqlArray::empty(SqlType::Text));
  }
  let mut item_li = Vec::with_capacity(row_li.len());
  for row in row_li {
    let mut text = String::new();
    let _ = write!(
      text,
      "({},{},{},{})",
      row.grantor,
      row.grantee,
      row.privilege_type,
      if row.is_grantable { 't' } else { 'f' }
    );
    item_li.push(text);
  }
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// Evaluates `aclexplode(aclitem[])` against catalog role metadata.
pub fn eval_aclexplode<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  arg_li: &[OwnedDatum],
) -> Result<Vec<AclExplodeRow>> {
  if arg_li.len() != 1 {
    return Err(Error::InvalidArgument {
      function: String::from("aclexplode"),
      reason: "expected 1 argument",
    });
  }
  let arg = &arg_li[0];
  if arg.is_null() {
    return Ok(Vec::new());
  }
  let parsed_array;
  let array_ref = match arg {
    OwnedDatum::Array(array) => array.as_ref(),
    OwnedDatum::Text(raw) => {
      parsed_array = SqlArray::parse_pg_text(SqlType::Text, raw.as_bytes()).map_err(|_| {
        Error::InvalidArgument {
          function: String::from("aclexplode"),
          reason: "invalid aclitem[] literal",
        }
      })?;
      parsed_array.as_ref()
    }
    _ => {
      return Err(Error::InvalidArgument {
        function: String::from("aclexplode"),
        reason: "expected aclitem[] argument",
      });
    }
  };

  let mut out = Vec::new();
  for idx in 0..array_ref.len() {
    if array_ref.is_null(idx) {
      return Err(Error::InvalidArgument {
        function: String::from("aclexplode"),
        reason: "ACL arrays must not contain null values",
      });
    }
    let Some(item_text) = array_ref.get_str(idx) else {
      return Err(Error::InvalidArgument {
        function: String::from("aclexplode"),
        reason: "invalid aclitem array element",
      });
    };
    parse_acl_item_row_li(ctx, source, item_text, &mut out)?;
  }
  Ok(out)
}

fn parse_acl_item_row_li<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  raw: &str,
  out: &mut Vec<AclExplodeRow>,
) -> Result<()> {
  let (mut grantee_name, mut rest) = get_acl_ident(raw)?;
  if !rest.starts_with('=') {
    if grantee_name != "group" && grantee_name != "user" {
      return Err(Error::InvalidArgument {
        function: String::from("aclexplode"),
        reason: "unrecognized ACL keyword",
      });
    }
    let (next_name, next_rest) = get_acl_ident(rest)?;
    if next_name.is_empty() {
      return Err(Error::InvalidArgument {
        function: String::from("aclexplode"),
        reason: "missing role name after ACL keyword",
      });
    }
    grantee_name = next_name;
    rest = next_rest;
  }

  let Some(after_eq) = rest.strip_prefix('=') else {
    return Err(Error::InvalidArgument {
      function: String::from("aclexplode"),
      reason: "missing \"=\" sign in aclitem",
    });
  };

  let mut priv_mask = 0_u16;
  let mut grant_opt = 0_u16;
  let mut last_bit = 0_u16;
  let mut char_iter = after_eq.char_indices();
  let mut priv_end = after_eq.len();
  for (offset, ch) in &mut char_iter {
    if ch == '*' {
      grant_opt |= last_bit;
    } else if ch.is_ascii_alphabetic() {
      let Some(bit_idx) = PG_ACL_RIGHT_LI.iter().position(|(letter, _)| *letter == ch) else {
        return Err(Error::InvalidArgument {
          function: String::from("aclexplode"),
          reason: "invalid privilege mode character",
        });
      };
      last_bit = 1_u16 << bit_idx;
      priv_mask |= last_bit;
    } else {
      priv_end = offset;
      break;
    }
  }
  let after_priv = &after_eq[priv_end..];

  let grantor = if let Some(after_slash) = after_priv.strip_prefix('/') {
    let (grantor_name, trailing) = get_acl_ident(after_slash)?;
    if grantor_name.is_empty() {
      return Err(Error::InvalidArgument {
        function: String::from("aclexplode"),
        reason: "missing grantor role name after \"/\"",
      });
    }
    if !trailing.trim().is_empty() {
      return Err(Error::InvalidArgument {
        function: String::from("aclexplode"),
        reason: "unexpected trailing characters in aclitem",
      });
    }
    resolve_acl_role_oid(ctx, source, &grantor_name)?
  } else if after_priv.trim().is_empty() {
    BOOTSTRAP_SUPERUSER_OID
  } else {
    return Err(Error::InvalidArgument {
      function: String::from("aclexplode"),
      reason: "unexpected trailing characters in aclitem",
    });
  };

  let grantee = if grantee_name.is_empty() {
    0
  } else {
    resolve_acl_role_oid(ctx, source, &grantee_name)?
  };

  for (idx, (_, priv_name)) in PG_ACL_RIGHT_LI.iter().enumerate() {
    let bit = 1_u16 << idx;
    if priv_mask & bit != 0 {
      out.push(AclExplodeRow {
        grantor,
        grantee,
        privilege_type: priv_name,
        is_grantable: grant_opt & bit != 0,
      });
    }
  }
  Ok(())
}

fn is_safe_acl_parse_char(ch: char) -> bool {
  !ch.is_ascii() || ch.is_ascii_alphanumeric() || ch == '_'
}

fn get_acl_ident(input: &str) -> Result<(String, &str)> {
  let trimmed = input.trim_start();
  let mut name = String::new();
  let mut in_quotes = false;
  let mut char_iter = trimmed.char_indices().peekable();
  let mut end_offset = trimmed.len();

  while let Some((offset, ch)) = char_iter.next() {
    if !in_quotes && ch != '"' && !is_safe_acl_parse_char(ch) {
      end_offset = offset;
      break;
    }
    if ch == '"' {
      if !in_quotes {
        in_quotes = true;
        continue;
      }
      if let Some((_, '"')) = char_iter.peek().copied() {
        char_iter.next();
        name.push('"');
        continue;
      }
      in_quotes = false;
      continue;
    }
    name.push(ch);
  }
  if in_quotes {
    return Err(Error::InvalidArgument {
      function: String::from("aclexplode"),
      reason: "unterminated quoted identifier in aclitem",
    });
  }
  Ok((name, &trimmed[end_offset..]))
}

fn resolve_acl_role_oid<S: MetaSource>(ctx: &SysContext, source: &S, name: &str) -> Result<u32> {
  if let Some(role) = source
    .role_li(ctx.session.org_id)
    .iter()
    .find(|role| role.name.as_str() == name)
  {
    return Ok(role.pg_oid);
  }
  Err(Error::InvalidArgument {
    function: String::from("aclexplode"),
    reason: "role in aclitem does not exist",
  })
}
