//! `pg_timezone_names` rows derived from the bundled IANA database.
//!
//! The catalog reports the abbreviation, UTC offset and DST state in effect at
//! the session statement time, matching PostgreSQL's view semantics.

use anydb_base::{OwnedDatum, SqlInterval};
use jiff::{Timestamp, tz};

use super::SysContext;
use crate::datum;

/// Every visible time zone name as one `pg_timezone_names` row.
pub(super) fn timezone_name_row_li(ctx: &SysContext) -> Vec<datum::Row> {
  let timestamp = Timestamp::from_second(ctx.now_ts).unwrap_or(Timestamp::UNIX_EPOCH);
  let mut name_li: Vec<String> = tz::db()
    .available()
    .map(|name| name.as_str().to_owned())
    .collect();
  name_li.sort_unstable();
  let mut row_li = Vec::with_capacity(name_li.len());
  for name in name_li {
    let Ok(zone) = tz::TimeZone::get(&name) else {
      continue;
    };
    let info = zone.to_offset_info(timestamp);
    row_li.push(vec![
      datum::text(&name),
      datum::text(info.abbreviation()),
      OwnedDatum::Interval(SqlInterval {
        month: 0,
        day: 0,
        micro: i64::from(info.offset().seconds()) * 1_000_000,
      }),
      datum::boolean(info.dst().is_dst()),
    ]);
  }
  row_li
}
