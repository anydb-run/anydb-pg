//! SCRAM-SHA-256 vectors and client/server handshake.

mod common;

use anydb_pg_proto::{
  ClientExchange, ClientFirstMessage, ScramError, ServerExchange, ServerFirstMessage, ServerSecret,
  random_nonce, random_salt,
};
use base64::prelude::{BASE64_STANDARD, Engine as _};

const CLIENT_NONCE: &str = "rOprNGfwEbeRWgbNEkqO";
const SERVER_NONCE: &str = "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
const SALT_BASE64: &str = "W22ZaJ0SNY7soEsUEjb6gQ==";
const CLIENT_FIRST: &str = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
const SERVER_FIRST: &str = concat!(
  "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,",
  "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
);
const CLIENT_FINAL: &str = concat!(
  "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,",
  "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
);
const SERVER_FINAL: &str = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

fn vector_secret() -> ServerSecret {
  let salt = BASE64_STANDARD.decode(SALT_BASE64).unwrap();
  ServerSecret::from_password(b"pencil", &salt, 4_096).unwrap()
}

#[test]
fn rfc7677_vector() {
  let secret = vector_secret();
  assert_eq!(secret.salt_base64(), SALT_BASE64);

  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE).unwrap();
  assert_eq!(client.first(), CLIENT_FIRST);

  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE).unwrap();
  let server_first = server.client_first(CLIENT_FIRST).unwrap();
  assert_eq!(server_first, SERVER_FIRST);

  let client_final = client.final_message(&server_first).unwrap();
  assert_eq!(client_final, CLIENT_FINAL);

  let server_final = server.client_final(&client_final).unwrap();
  assert_eq!(server_final, SERVER_FINAL);
  client.verify_server_final(&server_final).unwrap();
}

#[test]
fn wrong_password_is_rejected() {
  let secret = vector_secret();
  let mut client = ClientExchange::with_nonce_text("user", "wrong", CLIENT_NONCE).unwrap();
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE).unwrap();
  let server_first = server.client_first(CLIENT_FIRST).unwrap();
  let client_final = client.final_message(&server_first).unwrap();
  assert!(matches!(
    server.client_final(&client_final),
    Err(ScramError::AuthFailed)
  ));
}

#[test]
fn random_handshake_round_trip() {
  let salt = random_salt().unwrap();
  let secret = ServerSecret::from_password(b"correct horse", &salt, 4_096).unwrap();
  let mut server = ServerExchange::random(&secret).unwrap();
  let mut client = ClientExchange::new("alice", "correct horse").unwrap();

  let client_first = client.first();
  let server_first = server.client_first(&client_first).unwrap();
  let client_final = client.final_message(&server_first).unwrap();
  let server_final = server.client_final(&client_final).unwrap();
  client.verify_server_final(&server_final).unwrap();
}

#[test]
fn verifier_round_trip() {
  let salt = random_salt().unwrap();
  let secret = ServerSecret::from_password(b"secret", &salt, 4_096).unwrap();
  let encoded = secret.encode();
  let parsed = ServerSecret::parse(&encoded).unwrap();
  assert_eq!(parsed, secret);
  assert_eq!(parsed.iteration_count(), 4_096);
}

#[test]
fn handshake_steps_are_ordered() {
  let secret = vector_secret();
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE).unwrap();
  assert!(matches!(
    server.client_final(CLIENT_FINAL),
    Err(ScramError::BadState)
  ));

  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE).unwrap();
  assert!(matches!(
    client.verify_server_final(SERVER_FINAL),
    Err(ScramError::BadState)
  ));
}

#[test]
fn echoed_nonce_is_rejected() {
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE).unwrap();
  let echoed = "r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
  assert!(matches!(
    client.final_message(echoed),
    Err(ScramError::NonceMismatch)
  ));
}

#[test]
fn saslprep_normalizes_password() {
  let salt = random_salt().unwrap();
  // U+00AD is mapped to nothing by SASLprep, so both passwords are "IX".
  let secret = ServerSecret::from_password(b"IX", &salt, 4_096).unwrap();
  let mut server = ServerExchange::random(&secret).unwrap();
  let mut client = ClientExchange::with_nonce_text("alice", "I\u{00AD}X", CLIENT_NONCE).unwrap();
  let client_first = client.first();
  let server_first = server.client_first(&client_first).unwrap();
  let client_final = client.final_message(&server_first).unwrap();
  let server_final = server.client_final(&client_final).unwrap();
  client.verify_server_final(&server_final).unwrap();
}

#[test]
fn mandatory_extension_is_rejected() {
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE).unwrap();
  let server_first = concat!(
    "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,",
    "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,m=required"
  );
  assert!(matches!(
    client.final_message(server_first),
    Err(ScramError::BadMessage)
  ));
}

#[test]
fn server_error_is_surfaced() {
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE).unwrap();
  let _ = client.final_message(SERVER_FIRST).unwrap();
  assert!(matches!(
    client.verify_server_final("e=invalid-proof"),
    Err(ScramError::ServerError(_))
  ));
}

#[test]
fn malformed_input_is_rejected() {
  assert!(ServerSecret::parse("SCRAM-SHA-256$1000001:c2FsdA==$aa:bb").is_err());
  assert!(ClientExchange::with_nonce_text("a\0b", "pencil", CLIENT_NONCE).is_err());
  assert!(ClientExchange::with_nonce_text("user", "pencil", "").is_err());
  assert!(ServerExchange::with_nonce_text(&vector_secret(), "").is_err());
  assert!(ServerSecret::parse("SCRAM-SHA-256$0:abc$aa:bb").is_err());
  assert!(ServerSecret::parse("plaintext").is_err());
  assert!(ClientFirstMessage::parse("n,,x=1").is_err());
  assert!(ServerFirstMessage::parse("r=abc,s=@@,i=4096").is_err());
  assert!(ServerFirstMessage::parse("r=abc,s=YWJj,i=0").is_err());
  let _ = random_nonce().unwrap();
}

#[test]
fn server_first_requires_rfc5802_attribute_order() {
  // Reordered attributes are rejected instead of being matched anywhere.
  assert!(
    ServerFirstMessage::parse("s=W22ZaJ0SNY7soEsUEjb6gQ==,r=rOprNGfwEbeRWgbNEkqO,i=4096").is_err()
  );
  // A leading `+` or zero is not a valid positive iteration count.
  assert!(ServerFirstMessage::parse(SERVER_FIRST.replace("i=4096", "i=+4096").as_str()).is_err());
  assert!(ServerFirstMessage::parse(SERVER_FIRST.replace("i=4096", "i=04096").as_str()).is_err());
  // Unknown extensions after the mandatory trio are accepted.
  let with_ext = format!("{SERVER_FIRST},x=ext");
  assert!(ServerFirstMessage::parse(&with_ext).is_ok());
}

#[test]
fn handshake_state_is_closed() {
  let secret = vector_secret();
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE).unwrap();
  let server_first = server.client_first(CLIENT_FIRST).unwrap();
  assert!(matches!(
    server.client_first(CLIENT_FIRST),
    Err(ScramError::BadState)
  ));
  let client_final = {
    let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE).unwrap();
    client.final_message(&server_first).unwrap()
  };
  assert!(server.client_final(&client_final).is_ok());
  assert!(matches!(
    server.client_final(&client_final),
    Err(ScramError::BadState)
  ));
}

#[test]
fn client_final_accepts_server_extensions() {
  let secret = vector_secret();
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE).unwrap();
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE).unwrap();
  let server_first = server.client_first(CLIENT_FIRST).unwrap();
  let client_final = client.final_message(&server_first).unwrap();
  let server_final = server.client_final(&client_final).unwrap();
  let with_ext = format!("{server_final},x=ext");
  client.verify_server_final(&with_ext).unwrap();
  // A second verification cannot reuse the stored signature.
  assert!(matches!(
    client.verify_server_final(&server_final),
    Err(ScramError::BadState)
  ));
}

#[test]
fn md5_password_matches_postgresql_wire_vector() {
  use anydb_pg_proto::md5_password;

  let actual = md5_password(b"pencil", "user", [1, 2, 3, 4]);
  assert_eq!(actual.as_str(), "md54376eb6913b38f9aaff38dc7cf19ca76");
  assert_eq!(actual.as_bytes().len(), 35);
}
