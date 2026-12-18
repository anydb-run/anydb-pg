//! Server side SCRAM-SHA-256 state machine.

use super::{
  ClientFinalMessage, ClientFirstMessage, SCRAM_RAW_NONCE_LEN, ScramError, ScramResult,
  ServerSecret, base64_encode, base64_encode_into, message::build_server_first, random_nonce,
  valid_nonce,
};

#[derive(Debug)]
struct SentFirst {
  channel_binding: String,
  client_first_bare: String,
  server_first: String,
  combined_nonce: String,
}

/// Closed server handshake state.
#[derive(Debug)]
enum ServerState {
  /// Waiting for `client-first-message`.
  Init,
  /// `server-first-message` sent, waiting for `client-final-message`.
  Sent(SentFirst),
  /// Handshake finished; no further steps are accepted.
  Done,
}

/// Server side of one SCRAM-SHA-256 handshake.
#[derive(Debug)]
pub struct ServerExchange<'a> {
  secret: &'a ServerSecret,
  server_nonce: String,
  state: ServerState,
}

impl<'a> ServerExchange<'a> {
  /// Starts a handshake with a caller supplied raw nonce.
  #[inline]
  pub fn new(secret: &'a ServerSecret, server_nonce: [u8; SCRAM_RAW_NONCE_LEN]) -> Self {
    Self {
      secret,
      server_nonce: base64_encode(server_nonce),
      state: ServerState::Init,
    }
  }

  /// Starts a handshake with a caller supplied nonce text.
  pub fn with_nonce_text(secret: &'a ServerSecret, server_nonce: &str) -> ScramResult<Self> {
    if !valid_nonce(server_nonce) {
      return Err(ScramError::BadMessage);
    }
    Ok(Self {
      secret,
      server_nonce: server_nonce.to_owned(),
      state: ServerState::Init,
    })
  }

  /// Starts a handshake with a random server nonce.
  pub fn random(secret: &'a ServerSecret) -> ScramResult<Self> {
    Ok(Self::new(secret, random_nonce()?))
  }

  /// Consumes `client-first-message` and returns `server-first-message`.
  pub fn client_first(&mut self, input: &str) -> ScramResult<String> {
    if !matches!(self.state, ServerState::Init) {
      return Err(ScramError::BadState);
    }
    let client_first = ClientFirstMessage::parse(input)?;
    let (server_first, combined_nonce) = build_server_first(
      client_first.nonce,
      &self.server_nonce,
      self.secret.salt_base64(),
      self.secret.iteration_count(),
    );
    let channel_binding = client_first.channel_binding();
    let client_first_bare = client_first.bare.to_owned();
    self.state = ServerState::Sent(SentFirst {
      channel_binding,
      client_first_bare,
      server_first: server_first.clone(),
      combined_nonce,
    });
    Ok(server_first)
  }

  /// Verifies `client-final-message` and returns `server-final-message`.
  ///
  /// Consumes the handshake state, so a repeated call is rejected instead of
  /// probing the same nonce again.
  pub fn client_final(&mut self, input: &str) -> ScramResult<String> {
    // Every failure burns the handshake: a failed exchange must never be
    // retried against the same server nonce.
    let client_final = match ClientFinalMessage::parse(input) {
      Ok(client_final) => client_final,
      Err(err) => {
        self.state = ServerState::Done;
        return Err(err);
      }
    };
    let ServerState::Sent(state) = &self.state else {
      return Err(ScramError::BadState);
    };

    if client_final.channel_binding != state.channel_binding {
      self.state = ServerState::Done;
      return Err(ScramError::ChannelBinding);
    }
    if client_final.nonce != state.combined_nonce {
      self.state = ServerState::Done;
      return Err(ScramError::NonceMismatch);
    }

    let auth_part_li: [&[u8]; 5] = [
      state.client_first_bare.as_bytes(),
      b",",
      state.server_first.as_bytes(),
      b",",
      client_final.without_proof.as_bytes(),
    ];
    let signature = match self.secret.finish(&auth_part_li, &client_final.proof) {
      Ok(signature) => signature,
      Err(err) => {
        self.state = ServerState::Done;
        return Err(err);
      }
    };
    self.state = ServerState::Done;
    let mut out = String::from("v=");
    base64_encode_into(&signature, &mut out);
    Ok(out)
  }
}
