//! `inet` and `cidr` text and binary codecs.

use super::*;

pub(crate) fn parse_inet(text: &str) -> Result<IpNet> {
  let text = text.trim_ascii();
  if let Ok(net) = IpNet::from_str(text) {
    return Ok(net);
  }
  let ip = IpAddr::from_str(text).map_err(|_| ProtoError::BadValue("inet"))?;
  let prefix_len = if ip.is_ipv4() { 32 } else { 128 };
  IpNet::new(ip, prefix_len).map_err(|_| ProtoError::BadValue("inet"))
}

pub(crate) fn write_inet(out: &mut Vec<u8>, net: &IpNet) -> Result<()> {
  let ip = net.addr();
  let full = match ip {
    IpAddr::V4(_) => net.prefix_len() == 32,
    IpAddr::V6(_) => net.prefix_len() == 128,
  };
  // PostgreSQL omits the netmask when it covers the whole address.
  if full {
    write!(VecWriter(out), "{ip}")
  } else {
    write!(VecWriter(out), "{net}")
  }
  .map_err(|_| ProtoError::BadValue("inet"))
}

pub(crate) fn write_inet_binary(out: &mut Vec<u8>, net: &IpNet, is_cidr: bool) {
  match net.addr() {
    IpAddr::V4(ip) => {
      out.push(PGSQL_AF_INET);
      out.push(net.prefix_len());
      out.push(u8::from(is_cidr));
      out.push(4);
      out.extend_from_slice(&ip.octets());
    }
    IpAddr::V6(ip) => {
      out.push(PGSQL_AF_INET6);
      out.push(net.prefix_len());
      out.push(u8::from(is_cidr));
      out.push(16);
      out.extend_from_slice(&ip.octets());
    }
  }
}

pub(crate) fn write_cidr(out: &mut Vec<u8>, net: &IpNet) -> Result<()> {
  let net = net.trunc();
  write!(VecWriter(out), "{net}").map_err(|_| ProtoError::BadValue("cidr"))
}

/// Rejects a `cidr` value whose host bits are set.
pub(crate) fn require_cidr(net: IpNet) -> Result<IpNet> {
  if net.trunc() == net {
    Ok(net)
  } else {
    Err(ProtoError::BadValue("cidr"))
  }
}

pub(crate) fn read_inet_binary(raw: &[u8]) -> Result<IpNet> {
  let mut r = Reader::new(raw);
  let family = r.u8()?;
  let prefix_len = r.u8()?;
  let _cidr = r.u8()?;
  let len = usize::from(r.u8()?);
  let ip = match (family, len) {
    (PGSQL_AF_INET, 4) => {
      let octet_raw: [u8; 4] = fixed(r.take(4)?)?;
      IpAddr::from(octet_raw)
    }
    (PGSQL_AF_INET6, 16) => {
      let octet_raw: [u8; 16] = fixed(r.take(16)?)?;
      IpAddr::from(octet_raw)
    }
    _ => return Err(ProtoError::BadValue("inet")),
  };
  r.finish()?;
  IpNet::new(ip, prefix_len).map_err(|_| ProtoError::BadValue("inet"))
}
