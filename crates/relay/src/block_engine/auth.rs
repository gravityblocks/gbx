//! Jito-compatible searcher auth: challenge-response with ed25519 signatures,
//! after [mev-protos](https://github.com/jito-labs/mev-protos) `auth.proto`.
//!
//! Challenges and tokens are sealed credentials: each carries its searcher,
//! its issue time or expiry, and an HMAC under a key derived from the block
//! engine's auth key file. The relay keeps no state per challenge or token, so
//! a token outlives a restart that keeps the file.

use std::net::IpAddr;

use flux::timing::Nanos;
use flux_network::grpc::{Code, Response, Status};
use ring::hmac;
use rustc_hash::{FxBuildHasher, FxHashMap};
use solana_address::Address;
use solana_signature::Signature;
use tracing::warn;

use super::{
    Feed,
    proto::{
        GenerateAuthChallengeRequestView, GenerateAuthTokensRequestView, Out, ROLE_SEARCHER,
        RefreshAccessTokenRequestView, Token, put_auth_challenge_response,
        put_auth_tokens_response, put_refresh_access_token_response,
    },
};
use crate::permissions::Searchers;

/// Authenticated requests per searcher per second.
const REQUESTS_PER_SECOND: u32 = 1_000;
/// Challenge, token and refresh requests, failed authentications and requests
/// refused before auth, per peer address or IPv6 /64, per second.
const AUTH_REQUESTS_PER_PEER_PER_SECOND: u32 = 100;
const RATE_WINDOW: Nanos = Nanos::from_secs(1);
/// How long a challenge can be exchanged for tokens.
const CHALLENGE_TTL_SECS: u64 = 30;
const ACCESS_TOKEN_TTL_SECS: u64 = 30 * 60;
const REFRESH_TOKEN_TTL_SECS: u64 = 8 * 60 * 60;

const PUBKEY_LEN: usize = 32;
const SECONDS_LEN: usize = 8;
const TAG_LEN: usize = 32;
const SEALED_LEN: usize = PUBKEY_LEN + SECONDS_LEN + TAG_LEN;

pub(super) struct AuthState {
    searchers: Searchers,
    keys: Keys,
    searcher_windows: FxHashMap<Address, RateWindow>,
    /// Requests counted against the peer limit in the window from
    /// `peer_window_started_at`, by peer address or IPv6 /64.
    peer_requests: FxHashMap<IpAddr, u32>,
    peer_window_started_at: Nanos,
}

/// One HMAC key per kind of credential, so a credential of one kind never
/// opens as another.
struct Keys {
    challenge: hmac::Key,
    access: hmac::Key,
    refresh: hmac::Key,
}

impl Keys {
    fn new(secret: &[u8]) -> Self {
        let root = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let derive =
            |label: &[u8]| hmac::Key::new(hmac::HMAC_SHA256, hmac::sign(&root, label).as_ref());
        Self {
            challenge: derive(b"gbx block engine challenge"),
            access: derive(b"gbx block engine access token"),
            refresh: derive(b"gbx block engine refresh token"),
        }
    }
}

/// A credential's searcher and its Unix seconds: the issue time of a
/// challenge, the expiry of a token.
#[derive(Debug, PartialEq, Eq)]
struct Sealed {
    pubkey: Address,
    seconds: u64,
}

impl Sealed {
    /// `hex(pubkey ‖ seconds ‖ HMAC(pubkey ‖ seconds))`, seconds big-endian.
    fn seal(&self, key: &hmac::Key) -> String {
        let mut bytes = [0u8; SEALED_LEN];
        bytes[..PUBKEY_LEN].copy_from_slice(self.pubkey.as_ref());
        bytes[PUBKEY_LEN..PUBKEY_LEN + SECONDS_LEN].copy_from_slice(&self.seconds.to_be_bytes());
        let tag = hmac::sign(key, &bytes[..PUBKEY_LEN + SECONDS_LEN]);
        bytes[PUBKEY_LEN + SECONDS_LEN..].copy_from_slice(tag.as_ref());
        const_hex::encode(bytes)
    }

    /// The credential `text` holds, if `key` sealed it.
    fn open(key: &hmac::Key, text: &[u8]) -> Option<Self> {
        let mut bytes = [0u8; SEALED_LEN];
        const_hex::decode_to_slice(text, &mut bytes).ok()?;
        let (signed, tag) = bytes.split_at(PUBKEY_LEN + SECONDS_LEN);
        hmac::verify(key, signed, tag).ok()?;
        let (pubkey, seconds) = signed.split_at(PUBKEY_LEN);
        Some(Self {
            pubkey: Address::try_from(pubkey).ok()?,
            seconds: u64::from_be_bytes(seconds.try_into().ok()?),
        })
    }
}

struct RateWindow {
    started_at: Nanos,
    requests: u32,
}

impl RateWindow {
    /// Counts a request at `now`, and returns how many its window now holds.
    fn count(&mut self, now: Nanos) -> u32 {
        if self.started_at + RATE_WINDOW <= now {
            self.started_at = now;
            self.requests = 0;
        }
        self.requests += 1;
        self.requests
    }
}

impl AuthState {
    /// `secret` is the auth key file's contents, 32 bytes or more.
    pub(super) fn new(searchers: Searchers, secret: &[u8]) -> Self {
        Self {
            searcher_windows: FxHashMap::with_capacity_and_hasher(searchers.len(), FxBuildHasher),
            peer_requests: FxHashMap::default(),
            peer_window_started_at: Nanos::ZERO,
            keys: Keys::new(secret),
            searchers,
        }
    }

    pub(super) fn num_searchers(&self) -> usize {
        self.searchers.len()
    }

    pub(super) fn refresh(&mut self, searchers: Searchers) {
        self.searchers = searchers;
        self.searcher_windows.retain(|pubkey, _| self.searchers.contains_key(pubkey));
    }

    /// The searcher holding the bearer token in `authorization`, from `peer`.
    /// A failure counts against the peer limit.
    pub(super) fn authenticate(
        &mut self,
        authorization: Option<&[u8]>,
        peer: IpAddr,
        now: Nanos,
    ) -> Result<Address, AuthError> {
        let pubkey = match self.bearer(authorization, now) {
            Ok(pubkey) => pubkey,
            Err(error) => {
                self.check_peer_rate_limit(peer, now)?;
                return Err(error);
            }
        };
        let requests = self
            .searcher_windows
            .entry(pubkey)
            .or_insert(RateWindow { started_at: now, requests: 0 })
            .count(now);
        if REQUESTS_PER_SECOND < requests {
            // Once per window.
            if requests == REQUESTS_PER_SECOND + 1 {
                warn!(searcher = %pubkey, "block engine rate limit exceeded");
            }
            return Err(AuthError::RateLimited);
        }
        Ok(pubkey)
    }

    /// `/auth.AuthService/GenerateAuthChallenge` from `peer`.
    pub(super) fn generate_auth_challenge(
        &mut self,
        request: &GenerateAuthChallengeRequestView<'_>,
        peer: IpAddr,
        now: Nanos,
        reply: &mut impl Out,
    ) -> Result<Response, AuthError> {
        self.check_peer_rate_limit(peer, now)?;
        if request.role != ROLE_SEARCHER {
            return Err(AuthError::UnexpectedRole);
        }
        let pubkey = self.registered_pubkey(request.pubkey)?;
        let challenge = Sealed { pubkey, seconds: now.as_secs_u64() }.seal(&self.keys.challenge);
        put_auth_challenge_response(reply, &challenge);
        Ok(Response::Message)
    }

    /// `/auth.AuthService/GenerateAuthTokens` from `peer`.
    pub(super) fn generate_auth_tokens(
        &mut self,
        request: &GenerateAuthTokensRequestView<'_>,
        peer: IpAddr,
        now: Nanos,
        reply: &mut impl Out,
    ) -> Result<Response, AuthError> {
        self.check_peer_rate_limit(peer, now)?;
        let pubkey = self.registered_pubkey(request.client_pubkey)?;
        let signature = Signature::try_from(request.signed_challenge)
            .map_err(|_| AuthError::InvalidSignatureBytes)?;

        // Expected format: "{pubkey}-{challenge}"
        let (signed_pubkey, challenge) =
            request.challenge.split_once('-').ok_or(AuthError::UnexpectedChallenge)?;
        if signed_pubkey.parse::<Address>().ok() != Some(pubkey) {
            return Err(AuthError::UnexpectedChallenge);
        }
        let issued = Sealed::open(&self.keys.challenge, challenge.as_bytes())
            .filter(|issued| issued.pubkey == pubkey)
            .ok_or(AuthError::UnexpectedChallenge)?;
        if issued.seconds + CHALLENGE_TTL_SECS <= now.as_secs_u64() {
            return Err(AuthError::ChallengeExpired);
        }
        if !signature.verify(pubkey.as_ref(), request.challenge.as_bytes()) {
            return Err(AuthError::InvalidSignature);
        }

        let access = issue(&self.keys.access, pubkey, now, ACCESS_TOKEN_TTL_SECS);
        let refresh = issue(&self.keys.refresh, pubkey, now, REFRESH_TOKEN_TTL_SECS);
        put_auth_tokens_response(reply, &access, &refresh);
        Ok(Response::Message)
    }

    /// `/auth.AuthService/RefreshAccessToken` from `peer`.
    pub(super) fn refresh_access_token(
        &mut self,
        request: &RefreshAccessTokenRequestView<'_>,
        peer: IpAddr,
        now: Nanos,
        reply: &mut impl Out,
    ) -> Result<Response, AuthError> {
        self.check_peer_rate_limit(peer, now)?;
        let pubkey =
            self.open_token(&self.keys.refresh, "refresh", request.refresh_token.as_bytes(), now)?;
        let access = issue(&self.keys.access, pubkey, now, ACCESS_TOKEN_TTL_SECS);
        put_refresh_access_token_response(reply, &access);
        Ok(Response::Message)
    }

    /// The registered searcher the access token in `authorization` names.
    fn bearer(&self, authorization: Option<&[u8]>, now: Nanos) -> Result<Address, AuthError> {
        let header = authorization.ok_or(AuthError::MissingAuthorization)?;
        if !header.is_ascii() {
            return Err(AuthError::AuthorizationNotAscii);
        }
        let token = header.strip_prefix(b"Bearer ").ok_or(AuthError::InvalidAuthFormat)?;
        self.open_token(&self.keys.access, "access", token, now)
    }

    /// The registered searcher an unexpired token sealed with `key` names.
    fn open_token(
        &self,
        key: &hmac::Key,
        kind: &'static str,
        token: &[u8],
        now: Nanos,
    ) -> Result<Address, AuthError> {
        let Sealed { pubkey, seconds: expires_at_secs } =
            Sealed::open(key, token).ok_or(AuthError::InvalidToken)?;
        if !self.searchers.contains_key(&pubkey) {
            return Err(AuthError::Deregistered);
        }
        let now_secs = now.as_secs_u64();
        if expires_at_secs <= now_secs {
            warn!(
                searcher = %pubkey,
                kind,
                expired_secs_ago = now_secs - expires_at_secs,
                "searcher used an expired token"
            );
            return Err(AuthError::TokenExpired);
        }
        Ok(pubkey)
    }

    fn registered_pubkey(&self, pubkey: &[u8]) -> Result<Address, AuthError> {
        let pubkey = Address::try_from(pubkey).map_err(|_| AuthError::InvalidPubkey)?;
        if !self.searchers.contains_key(&pubkey) {
            return Err(AuthError::UnexpectedPubkey);
        }
        Ok(pubkey)
    }

    /// Counts a request against `peer`'s address, or its /64 for IPv6.
    pub(super) fn check_peer_rate_limit(
        &mut self,
        peer: IpAddr,
        now: Nanos,
    ) -> Result<(), AuthError> {
        if self.peer_window_started_at + RATE_WINDOW <= now {
            self.peer_window_started_at = now;
            self.peer_requests.clear();
        }
        let peer = match peer {
            IpAddr::V4(_) => peer,
            IpAddr::V6(ip) => IpAddr::V6((u128::from(ip) & !u128::from(u64::MAX)).into()),
        };
        let requests = self.peer_requests.entry(peer).or_default();
        *requests += 1;
        if AUTH_REQUESTS_PER_PEER_PER_SECOND < *requests {
            // Once per window.
            if *requests == AUTH_REQUESTS_PER_PEER_PER_SECOND + 1 {
                warn!(%peer, "block engine auth rate limit exceeded");
            }
            return Err(AuthError::RateLimited);
        }
        Ok(())
    }

    /// A registered key can receive auctions without any validator grants.
    pub(super) fn access(&self, pubkey: &Address, feed: Feed) -> Option<&[Address]> {
        let searcher = self.searchers.get(pubkey)?;
        let validators = match feed {
            // All loose transactions use TPU consent, including Jito packets
            // and TPU receiver traffic, regardless of source URI.
            Feed::Mempool => &searcher.tpu_relay,
            Feed::Bundles => &searcher.bundles,
            Feed::Auctions => return Some(&[]),
        };
        (!validators.is_empty()).then_some(validators)
    }
}

fn issue(key: &hmac::Key, pubkey: Address, now: Nanos, ttl_secs: u64) -> Token {
    let expires_at_secs = now.as_secs_u64() + ttl_secs;
    Token { value: Sealed { pubkey, seconds: expires_at_secs }.seal(key), expires_at_secs }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AuthError {
    MissingAuthorization,
    AuthorizationNotAscii,
    InvalidAuthFormat,
    InvalidToken,
    TokenExpired,
    Deregistered,
    UnexpectedRole,
    InvalidPubkey,
    UnexpectedPubkey,
    InvalidSignatureBytes,
    UnexpectedChallenge,
    ChallengeExpired,
    InvalidSignature,
    RateLimited,
}

impl From<AuthError> for Status {
    fn from(error: AuthError) -> Self {
        let (code, message) = match error {
            AuthError::MissingAuthorization => {
                (Code::Unauthenticated, "missing authorization header")
            }
            AuthError::AuthorizationNotAscii => {
                (Code::Unauthenticated, "authorization is not valid ascii")
            }
            AuthError::InvalidAuthFormat => (Code::Unauthenticated, "invalid auth header format"),
            AuthError::InvalidToken => (Code::Unauthenticated, "invalid token"),
            AuthError::TokenExpired => (Code::Unauthenticated, "token expired"),
            AuthError::Deregistered => (Code::Unauthenticated, "searcher is not registered"),
            AuthError::UnexpectedRole => (Code::InvalidArgument, "unexpected role"),
            AuthError::InvalidPubkey => (Code::InvalidArgument, "invalid pubkey"),
            AuthError::UnexpectedPubkey => (Code::InvalidArgument, "unexpected pubkey"),
            AuthError::InvalidSignatureBytes => (Code::InvalidArgument, "invalid signature bytes"),
            AuthError::UnexpectedChallenge => (Code::InvalidArgument, "unexpected challenge"),
            AuthError::ChallengeExpired => {
                (Code::PermissionDenied, "challenge expired, call generate_auth_challenge again")
            }
            AuthError::InvalidSignature => (Code::PermissionDenied, "invalid signature"),
            AuthError::RateLimited => (Code::ResourceExhausted, "rate limit exceeded"),
        };
        Self::new(code, message)
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use solana_keypair::Keypair;
    use solana_signer::Signer;

    use super::*;
    use crate::{
        block_engine::proto::{Value, fields, string, varint},
        permissions::RegisteredSearcher,
    };

    const SECRET: [u8; 32] = [7; 32];

    fn state(searchers: &[&Keypair]) -> AuthState {
        AuthState::new(
            searchers.iter().map(|s| (s.pubkey(), RegisteredSearcher::default())).collect(),
            &SECRET,
        )
    }

    fn peer(n: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, n))
    }

    fn at(secs: u64) -> Nanos {
        Nanos::from_secs(1_800_000_000 + secs)
    }

    fn challenge(
        auth: &mut AuthState,
        searcher: &Keypair,
        peer: IpAddr,
        now: Nanos,
    ) -> Result<String, AuthError> {
        let pubkey = searcher.pubkey();
        let request =
            GenerateAuthChallengeRequestView { role: ROLE_SEARCHER, pubkey: pubkey.as_ref() };
        let mut reply = Vec::new();
        auth.generate_auth_challenge(&request, peer, now, &mut reply)?;
        let (_, Value::Bytes(challenge)) = fields(&reply).next().unwrap().unwrap() else {
            panic!("challenge is not a string");
        };
        Ok(String::from_utf8(challenge.to_vec()).unwrap())
    }

    /// `{ value = 1, expires_at_utc = 2 { seconds = 1 } }`.
    fn decode_token(token: Value<'_>) -> Token {
        let Value::Bytes(token) = token else { panic!("token is not a message") };
        let mut decoded = Token { value: String::new(), expires_at_secs: 0 };
        for field in fields(token) {
            match field.unwrap() {
                (1, value) => decoded.value = string(value).unwrap().to_owned(),
                (2, Value::Bytes(timestamp)) => {
                    for field in fields(timestamp) {
                        if let (1, seconds) = field.unwrap() {
                            decoded.expires_at_secs = varint(seconds).unwrap();
                        }
                    }
                }
                field => panic!("unexpected token field {field:?}"),
            }
        }
        decoded
    }

    /// The access and refresh tokens `GenerateAuthTokens` returns.
    struct Tokens {
        access: Token,
        refresh: Token,
    }

    /// Signs `challenge` as `signer`, claiming `claimed`'s pubkey.
    fn tokens_as(
        auth: &mut AuthState,
        signer: &Keypair,
        claimed: &Keypair,
        peer: IpAddr,
        now: Nanos,
        challenge: &str,
    ) -> Result<Tokens, AuthError> {
        let pubkey = claimed.pubkey();
        let message = format!("{pubkey}-{challenge}");
        let signature = signer.sign_message(message.as_bytes());
        let request = GenerateAuthTokensRequestView {
            challenge: &message,
            client_pubkey: pubkey.as_ref(),
            signed_challenge: signature.as_ref(),
        };
        let mut reply = Vec::new();
        auth.generate_auth_tokens(&request, peer, now, &mut reply)?;
        let (mut access, mut refresh) = (None, None);
        for field in fields(&reply) {
            match field.unwrap() {
                (1, token) => access = Some(decode_token(token)),
                (2, token) => refresh = Some(decode_token(token)),
                field => panic!("unexpected response field {field:?}"),
            }
        }
        Ok(Tokens { access: access.unwrap(), refresh: refresh.unwrap() })
    }

    fn tokens(
        auth: &mut AuthState,
        searcher: &Keypair,
        peer: IpAddr,
        now: Nanos,
        challenge: &str,
    ) -> Result<Tokens, AuthError> {
        tokens_as(auth, searcher, searcher, peer, now, challenge)
    }

    fn refresh(
        auth: &mut AuthState,
        refresh_token: &str,
        peer: IpAddr,
        now: Nanos,
    ) -> Result<Token, AuthError> {
        let request = RefreshAccessTokenRequestView { refresh_token };
        let mut reply = Vec::new();
        auth.refresh_access_token(&request, peer, now, &mut reply)?;
        let (1, token) = fields(&reply).next().unwrap().unwrap() else {
            panic!("no access token");
        };
        Ok(decode_token(token))
    }

    fn access(auth: &AuthState, token: &str, now: Nanos) -> Result<Address, AuthError> {
        auth.open_token(&auth.keys.access, "access", token.as_bytes(), now)
    }

    fn login(auth: &mut AuthState, searcher: &Keypair, now: Nanos) -> Tokens {
        let issued = challenge(auth, searcher, peer(1), now).unwrap();
        tokens(auth, searcher, peer(1), now, &issued).unwrap()
    }

    /// A login gives tokens that state their expiry, refresh, and stay valid
    /// for a relay with the same key.
    #[test]
    fn login_refresh_and_restart() {
        let searcher = Keypair::new();
        let mut auth = state(&[&searcher]);
        let issued = challenge(&mut auth, &searcher, peer(1), at(0)).unwrap();
        // The challenge can come from one peer and the tokens from another.
        let Tokens { access: first, refresh: refresh_token } =
            tokens(&mut auth, &searcher, peer(2), at(10), &issued).unwrap();
        assert_eq!(first.expires_at_secs, at(10).as_secs_u64() + ACCESS_TOKEN_TTL_SECS);
        assert_eq!(refresh_token.expires_at_secs, at(10).as_secs_u64() + REFRESH_TOKEN_TTL_SECS);
        assert_eq!(access(&auth, &first.value, at(11)), Ok(searcher.pubkey()));

        let second = refresh(&mut auth, &refresh_token.value, peer(3), at(100)).unwrap();
        assert_eq!(second.expires_at_secs, at(100).as_secs_u64() + ACCESS_TOKEN_TTL_SECS);
        assert_eq!(access(&auth, &second.value, at(101)), Ok(searcher.pubkey()));

        let restarted = state(&[&searcher]);
        assert_eq!(access(&restarted, &second.value, at(102)), Ok(searcher.pubkey()));
        let other_key = AuthState::new(
            std::iter::once((searcher.pubkey(), RegisteredSearcher::default())).collect(),
            &[8; 32],
        );
        assert_eq!(access(&other_key, &second.value, at(102)), Err(AuthError::InvalidToken));
    }

    /// A challenge is good only for its searcher, unaltered, within its TTL.
    #[test]
    fn challenges_are_bound_and_expire() {
        let searcher = Keypair::new();
        let other = Keypair::new();
        let mut auth = state(&[&searcher, &other]);
        let issued = challenge(&mut auth, &searcher, peer(1), at(0)).unwrap();

        assert_eq!(
            tokens(&mut auth, &other, peer(1), at(1), &issued).err(),
            Some(AuthError::UnexpectedChallenge)
        );
        let mut altered = issued.clone().into_bytes();
        altered[0] ^= 1;
        let altered = String::from_utf8(altered).unwrap();
        assert_eq!(
            tokens(&mut auth, &searcher, peer(1), at(1), &altered).err(),
            Some(AuthError::UnexpectedChallenge)
        );
        assert_eq!(
            tokens_as(&mut auth, &other, &searcher, peer(1), at(1), &issued).err(),
            Some(AuthError::InvalidSignature)
        );
        assert_eq!(
            tokens(&mut auth, &searcher, peer(1), at(CHALLENGE_TTL_SECS), &issued).err(),
            Some(AuthError::ChallengeExpired)
        );
        tokens(&mut auth, &searcher, peer(1), at(CHALLENGE_TTL_SECS - 1), &issued).unwrap();
    }

    /// Tokens open only before they expire, only as their own kind, and fail
    /// once their searcher is deregistered.
    #[test]
    fn tokens_expire_and_keep_their_kind() {
        let searcher = Keypair::new();
        let mut auth = state(&[&searcher]);
        let Tokens { access: access_token, refresh: refresh_token } =
            login(&mut auth, &searcher, at(0));

        assert_eq!(
            access(&auth, &access_token.value, at(ACCESS_TOKEN_TTL_SECS - 1)),
            Ok(searcher.pubkey())
        );
        assert_eq!(
            access(&auth, &access_token.value, at(ACCESS_TOKEN_TTL_SECS)),
            Err(AuthError::TokenExpired)
        );
        refresh(&mut auth, &refresh_token.value, peer(1), at(REFRESH_TOKEN_TTL_SECS - 1)).unwrap();
        assert_eq!(
            refresh(&mut auth, &refresh_token.value, peer(1), at(REFRESH_TOKEN_TTL_SECS)).err(),
            Some(AuthError::TokenExpired)
        );
        assert_eq!(access(&auth, &refresh_token.value, at(1)), Err(AuthError::InvalidToken));
        assert_eq!(
            refresh(&mut auth, &access_token.value, peer(1), at(1)).err(),
            Some(AuthError::InvalidToken)
        );

        auth.refresh(FxHashMap::default());
        assert_eq!(access(&auth, &access_token.value, at(1)), Err(AuthError::Deregistered));
        assert_eq!(
            refresh(&mut auth, &refresh_token.value, peer(1), at(1)).err(),
            Some(AuthError::Deregistered)
        );
    }

    /// A flood of login requests for a searcher's pubkey neither spends its
    /// challenge nor blocks its logins from another peer.
    #[test]
    fn auth_requests_are_limited_per_peer() {
        let searcher = Keypair::new();
        let mut auth = state(&[&searcher]);
        let issued = challenge(&mut auth, &searcher, peer(2), at(0)).unwrap();
        for _ in 0..AUTH_REQUESTS_PER_PEER_PER_SECOND {
            challenge(&mut auth, &searcher, peer(1), at(1)).unwrap();
        }

        assert_eq!(challenge(&mut auth, &searcher, peer(1), at(1)), Err(AuthError::RateLimited));
        tokens(&mut auth, &searcher, peer(2), at(1), &issued).unwrap();
        let fresh = challenge(&mut auth, &searcher, peer(2), at(1)).unwrap();
        tokens(&mut auth, &searcher, peer(2), at(1), &fresh).unwrap();
        challenge(&mut auth, &searcher, peer(1), at(1) + RATE_WINDOW).unwrap();
    }

    /// Failed authentications count against the peer limit, and a valid
    /// token from the same peer still authenticates.
    #[test]
    fn failed_authentications_are_limited_per_peer() {
        let searcher = Keypair::new();
        let mut auth = state(&[&searcher]);
        let bearer = format!("Bearer {}", login(&mut auth, &searcher, at(0)).access.value);
        let forged = format!("Bearer {}", "0".repeat(2 * SEALED_LEN));
        for _ in 0..AUTH_REQUESTS_PER_PEER_PER_SECOND {
            assert_eq!(
                auth.authenticate(Some(forged.as_bytes()), peer(1), at(1)),
                Err(AuthError::InvalidToken)
            );
        }

        assert_eq!(
            auth.authenticate(Some(forged.as_bytes()), peer(1), at(1)),
            Err(AuthError::RateLimited)
        );
        assert_eq!(auth.authenticate(None, peer(1), at(1)), Err(AuthError::RateLimited));
        assert_eq!(challenge(&mut auth, &searcher, peer(1), at(1)), Err(AuthError::RateLimited));
        assert_eq!(
            auth.authenticate(Some(bearer.as_bytes()), peer(1), at(1)),
            Ok(searcher.pubkey())
        );
    }
}
