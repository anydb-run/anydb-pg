//! PostgreSQL `conninfo` parsing for inbound subscriptions.

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnInfoSpec {
  /// Target PostgreSQL host.
  pub host: String,
  /// Target PostgreSQL port.
  pub port: u16,
  /// Login user name.
  pub user: String,
  /// Target database name.
  pub database: String,
  /// Login password.
  pub password: String,
  /// Requested TLS mode.
  pub ssl_mode: SslMode,
  /// Optional application name advertised on startup.
  pub application_name: Option<String>,
}

impl Default for ConnInfoSpec {
  fn default() -> Self {
    Self {
      host: String::from("127.0.0.1"),
      port: 5432,
      user: String::from("postgres"),
      database: String::from("postgres"),
      password: String::new(),
      ssl_mode: SslMode::Disable,
      application_name: Some(String::from("anydb")),
    }
  }
}

/// Parses a PostgreSQL libpq `key=value` connection string or `postgres://` URI.
///
/// # Errors
///
/// Returns a descriptive error string when syntax or port numbers are invalid.
pub fn parse_conninfo(conninfo: &str) -> Result<ConnInfoSpec, String> {
  let trimmed = conninfo.trim();
  if let Some(rest) = trimmed
    .strip_prefix("postgres://")
    .or_else(|| trimmed.strip_prefix("postgresql://"))
  {
    return parse_conninfo_uri(rest);
  }

  let mut spec = ConnInfoSpec::default();
  let raw = trimmed.as_bytes();
  let mut pos = 0_usize;
  while pos < raw.len() {
    while pos < raw.len() && raw[pos].is_ascii_whitespace() {
      pos += 1;
    }
    if pos >= raw.len() {
      break;
    }
    let key_start = pos;
    while pos < raw.len() && !raw[pos].is_ascii_whitespace() && raw[pos] != b'=' {
      pos += 1;
    }
    let key = &trimmed[key_start..pos];
    while pos < raw.len() && raw[pos].is_ascii_whitespace() {
      pos += 1;
    }
    if pos >= raw.len() || raw[pos] != b'=' {
      return Err(format!("invalid connection option near `{key}`"));
    }
    pos += 1;
    while pos < raw.len() && raw[pos].is_ascii_whitespace() {
      pos += 1;
    }
    let val = parse_conninfo_val(trimmed, &mut pos)?;
    apply_conninfo_kv(&mut spec, key, &val)?;
  }
  Ok(spec)
}

fn parse_conninfo_val(src: &str, pos: &mut usize) -> Result<String, String> {
  let raw = src.as_bytes();
  if *pos >= raw.len() {
    return Ok(String::new());
  }
  if raw[*pos] != b'\'' {
    let start = *pos;
    while *pos < raw.len() && !raw[*pos].is_ascii_whitespace() {
      *pos += 1;
    }
    return Ok(src[start..*pos].to_owned());
  }
  *pos += 1;
  let mut out = String::new();
  while *pos < raw.len() {
    let b = raw[*pos];
    if b == b'\\' {
      *pos += 1;
      if *pos < raw.len() {
        let ch = src[*pos..].chars().next().unwrap_or('\\');
        out.push(ch);
        *pos += ch.len_utf8();
      }
      continue;
    }
    if b == b'\'' {
      if *pos + 1 < raw.len() && raw[*pos + 1] == b'\'' {
        out.push('\'');
        *pos += 2;
        continue;
      }
      *pos += 1;
      return Ok(out);
    }
    let ch = src[*pos..].chars().next().unwrap_or_default();
    out.push(ch);
    *pos += ch.len_utf8();
  }
  Err(String::from("unterminated quoted conninfo value"))
}

fn parse_conninfo_uri(rest: &str) -> Result<ConnInfoSpec, String> {
  let mut spec = ConnInfoSpec::default();
  let (main_part, query) = rest.split_once('?').unwrap_or((rest, ""));
  let (authority, path) = main_part.split_once('/').unwrap_or((main_part, ""));
  if !path.is_empty() {
    spec.database = percent_decode(path);
  }
  let host_port = if let Some((userinfo, host_part)) = authority.rsplit_once('@') {
    if let Some((user, pass)) = userinfo.split_once(':') {
      if !user.is_empty() {
        spec.user = percent_decode(user);
      }
      spec.password = percent_decode(pass);
    } else if !userinfo.is_empty() {
      spec.user = percent_decode(userinfo);
    }
    host_part
  } else {
    authority
  };

  let host_port = host_port.split(',').next().unwrap_or(host_port);
  if !host_port.is_empty() {
    if let Some(bracketed) = host_port.strip_prefix('[') {
      if let Some((host, tail)) = bracketed.split_once(']') {
        if !host.is_empty() {
          spec.host = host.to_owned();
        }
        if let Some(port_str) = tail.strip_prefix(':') {
          spec.port = port_str
            .parse::<u16>()
            .map_err(|_| format!("invalid port `{port_str}`"))?;
        }
      }
    } else if let Some((host, port_str)) = host_port.rsplit_once(':') {
      if !host.is_empty() {
        spec.host = host.to_owned();
      }
      if !port_str.is_empty() {
        spec.port = port_str
          .parse::<u16>()
          .map_err(|_| format!("invalid port `{port_str}`"))?;
      }
    } else {
      spec.host = host_port.to_owned();
    }
  }

  for pair in query.split('&') {
    if pair.is_empty() {
      continue;
    }
    if let Some((k, v)) = pair.split_once('=') {
      apply_conninfo_kv(&mut spec, k, &percent_decode(v))?;
    }
  }
  Ok(spec)
}

fn percent_decode(input: &str) -> String {
  let bytes = input.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0_usize;
  while i < bytes.len() {
    if bytes[i] == b'%'
      && i + 2 < bytes.len()
      && let Ok(hex) = from_utf8(&bytes[i + 1..i + 3])
      && let Ok(byte) = u8::from_str_radix(hex, 16)
    {
      out.push(byte);
      i += 3;
      continue;
    }
    out.push(bytes[i]);
    i += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

fn apply_conninfo_kv(spec: &mut ConnInfoSpec, key: &str, val: &str) -> Result<(), String> {
  match key.to_ascii_lowercase().as_str() {
    "host" | "hostaddr" => {
      if !val.is_empty() {
        spec.host = val.to_owned();
      }
    }
    "port" => {
      spec.port = val
        .parse::<u16>()
        .map_err(|_| format!("invalid port `{val}`"))?;
    }
    "user" => {
      if !val.is_empty() {
        spec.user = val.to_owned();
      }
    }
    "dbname" => {
      if !val.is_empty() {
        spec.database = val.to_owned();
      }
    }
    "password" => spec.password = val.to_owned(),
    "application_name" => spec.application_name = (!val.is_empty()).then(|| val.to_owned()),
    "sslmode" => {
      spec.ssl_mode = val.parse::<SslMode>().map_err(|err| err.to_string())?;
    }
    _ => {}
  }
  Ok(())
}
