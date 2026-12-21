//! Secrets from Vault KV, read through a local Vault Proxy listening on a
//! unix socket. The proxy adds its own token, so the relay holds no Vault
//! credential.

use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    thread::sleep,
    time::Duration,
};

use eyre::{Context, bail, ensure, eyre};
use solana_keypair::{Keypair, read_keypair, read_keypair_file};
use tracing::warn;

const SOCKET: &str = "/run/vault-proxy/proxy.sock";
const MOUNT: &str = "solana";
pub(crate) const PREFIX: &str = "vault:";
/// A service started at boot can come up before the proxy has logged in:
/// retry once a second for about 30 s.
const ATTEMPTS: u32 = 30;

/// Reads a keypair file, or, for a path written `vault:<name>`, the keypair
/// JSON in the `value` field of the Vault KV secret `solana/<name>`.
pub(crate) fn read_keypair_path(path: &Path) -> eyre::Result<Keypair> {
    let Some(name) = path.to_str().and_then(|path| path.strip_prefix(PREFIX)) else {
        return read_keypair_file(path)
            .map_err(|error| eyre!("reading keypair {}: {error}", path.display()));
    };
    let value = secret(name)?;
    read_keypair(&mut value.as_bytes())
        .map_err(|_| eyre!("Vault secret {MOUNT}/{name} is not a keypair"))
}

/// The string in field `value` of `solana/<name>`.
pub(crate) fn secret(name: &str) -> eyre::Result<String> {
    ensure!(
        !name.is_empty() &&
            name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_')),
        "invalid Vault secret name {name:?}"
    );
    for attempt in 1.. {
        match fetch(name) {
            Ok(Some(value)) => return Ok(value),
            Ok(None) => bail!("Vault secret {MOUNT}/{name} not found"),
            Err(error) if attempt < ATTEMPTS => {
                warn!(%error, "reading Vault secret {MOUNT}/{name}, retrying");
                sleep(Duration::from_secs(1));
            }
            Err(error) => return Err(error),
        }
    }
    unreachable!()
}

/// HTTP/1.0, so the proxy closes the connection after one response.
fn fetch(name: &str) -> eyre::Result<Option<String>> {
    let mut stream = UnixStream::connect(SOCKET)
        .with_context(|| format!("connecting to the Vault Proxy at {SOCKET}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    write!(stream, "GET /v1/{MOUNT}/data/{name} HTTP/1.0\r\nHost: localhost\r\n\r\n")?;
    let mut response = String::new();
    stream.read_to_string(&mut response).context("reading the Vault Proxy's response")?;

    let (head, body) =
        response.split_once("\r\n\r\n").ok_or_else(|| eyre!("malformed Vault Proxy response"))?;
    match head.split(' ').nth(1) {
        Some("200") => {}
        Some("404") => return Ok(None),
        status => bail!("Vault answered {} for {MOUNT}/{name}", status.unwrap_or("nothing")),
    }
    let json: serde_json::Value =
        serde_json::from_str(body).map_err(|_| eyre!("Vault secret {MOUNT}/{name} is not JSON"))?;
    json["data"]["data"]["value"]
        .as_str()
        .map(|value| Some(value.to_owned()))
        .ok_or_else(|| eyre!("Vault secret {MOUNT}/{name} has no string field `value`"))
}
