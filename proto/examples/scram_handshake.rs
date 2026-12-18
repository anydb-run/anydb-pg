//! Run one full SCRAM-SHA-256 handshake between the client and server sides.

use anydb_pg_proto::{ClientExchange, ScramResult, ServerExchange, ServerSecret};

fn main() -> ScramResult<()> {
  // A verifier is normally read from pg_authid; deriving one from a password
  // keeps this example self-contained.
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"pencil", salt, 4_096)?;

  // Fixed nonces make the exchange deterministic. A real server uses
  // `ServerExchange::random`.
  let mut server = ServerExchange::with_nonce_text(&secret, "server-nonce")?;
  let mut client = ClientExchange::with_nonce_text("alice", "pencil", "client-nonce")?;

  let client_first = client.first();
  let server_first = server.client_first(&client_first)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  client.verify_server_final(&server_final)?;

  Ok(())
}
