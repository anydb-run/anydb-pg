//! SCRAM-SHA-256 vectors and client/server handshake.

mod common;

use anydb_pg_proto::{
  ChannelBinding, ClientExchange, ClientFirstMessage, SCRAM_MAX_SIDE_NONCE_LEN, SCRAM_SHA_256_PLUS,
  ScramError, ServerExchange, ServerFirstMessage, ServerSecret, random_nonce, random_salt,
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
  assert!(matches!(
    ServerSecret::parse("SCRAM-SHA-256$1000001:c2FsdA==$aa:bb"),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ClientExchange::with_nonce_text("a\0b", "pencil", CLIENT_NONCE),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ClientExchange::with_nonce_text("user", "pencil", ""),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerExchange::with_nonce_text(&vector_secret(), ""),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerSecret::parse("SCRAM-SHA-256$0:abc$aa:bb"),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ServerSecret::parse("plaintext"),
    Err(ScramError::BadSecret)
  ));
  assert!(matches!(
    ClientFirstMessage::parse("n,,x=1"),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerFirstMessage::parse("r=abc,s=@@,i=4096"),
    Err(ScramError::Base64)
  ));
  assert!(matches!(
    ServerFirstMessage::parse("r=abc,s=YWJj,i=0"),
    Err(ScramError::BadIterationCount)
  ));
  let nonce_a = random_nonce().expect("random nonce");
  let nonce_b = random_nonce().expect("random nonce");
  assert_ne!(nonce_a, nonce_b);
  let encoded = BASE64_STANDARD.encode(nonce_a);
  assert!(!encoded.is_empty() && encoded.is_ascii());
}

#[test]
fn server_first_requires_rfc5802_attribute_order() {
  // Reordered attributes are rejected instead of being matched anywhere.
  assert!(matches!(
    ServerFirstMessage::parse("s=W22ZaJ0SNY7soEsUEjb6gQ==,r=rOprNGfwEbeRWgbNEkqO,i=4096"),
    Err(ScramError::BadMessage)
  ));
  // A leading `+` or zero is not a valid positive iteration count.
  assert!(matches!(
    ServerFirstMessage::parse(SERVER_FIRST.replace("i=4096", "i=+4096").as_str()),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ServerFirstMessage::parse(SERVER_FIRST.replace("i=4096", "i=04096").as_str()),
    Err(ScramError::BadIterationCount)
  ));
  // Unknown extensions after the mandatory trio are accepted.
  let with_ext = format!("{SERVER_FIRST},x=ext");
  let parsed = ServerFirstMessage::parse(&with_ext).expect("extensions are accepted");
  assert_eq!(parsed.nonce, format!("{CLIENT_NONCE}{SERVER_NONCE}"));
  assert_eq!(parsed.salt_base64, SALT_BASE64);
  assert_eq!(parsed.iteration_count, 4_096);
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
  let server_final = server
    .client_final(&client_final)
    .expect("valid client-final succeeds");
  assert_eq!(server_final, SERVER_FINAL);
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

#[test]
fn ar91_04_channel_binding_and_nonce_bounds() {
  let salt = random_salt().unwrap();
  let secret = ServerSecret::from_password(b"hunter2", &salt, 4_096).unwrap();
  let cb_data = [0x9a_u8; 32];

  let mut server = ServerExchange::random(&secret)
    .unwrap()
    .with_channel_binding("tls-server-end-point", &cb_data)
    .unwrap();
  let mut client = ClientExchange::with_binding(
    "alice",
    "hunter2",
    ChannelBinding::tls_server_end_point(&cb_data),
  )
  .unwrap();
  assert_eq!(client.mechanism(), SCRAM_SHA_256_PLUS);

  let server_first = server.client_first(&client.first()).unwrap();
  let client_final = client.final_message(&server_first).unwrap();
  let server_final = server.client_final(&client_final).unwrap();
  client.verify_server_final(&server_final).unwrap();

  let too_long_nonce = "a".repeat(SCRAM_MAX_SIDE_NONCE_LEN + 1);
  assert!(matches!(
    ClientExchange::with_nonce_text("alice", "hunter2", &too_long_nonce),
    Err(ScramError::BadMessage)
  ));

  let mut strict_server = ServerExchange::random(&secret)
    .unwrap()
    .with_optional_channel_binding("tls-unique", &cb_data)
    .unwrap();
  let downgrade_client =
    ClientExchange::with_binding("alice", "hunter2", ChannelBinding::Available).unwrap();
  assert!(matches!(
    strict_server.client_first(&downgrade_client.first()),
    Err(ScramError::ChannelBinding)
  ));
}
