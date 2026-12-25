//! Sealing a file for one node.
//!
//! SSM keeps every command for 30 days, for everyone who may list commands, and writes it to a file
//! and a log on the node. So the contents of a file travel encrypted to a key that the node made for
//! this one file and never gives away:
//!
//! 1. The node makes a P-256 key pair in `/run`, which is in memory, and prints the public key.
//! 2. We make a pair of our own, derive a shared secret from it and the node's public key, and send
//!    our public key and the encrypted contents.
//! 3. The node derives the same secret, decrypts, and deletes its key.
//!
//! What SSM sees is two public keys and the encrypted contents. Their length does show.
//!
//! The node has only the `openssl` command to work with. That cannot open AES-GCM, but AES-GCM
//! encrypts like AES in counter mode starting from block 2, and it can do that. It skips the check
//! of the GCM tag, so a checksum travels inside the encrypted part.

use base64::prelude::{BASE64_STANDARD, Engine as _};
use keephouse_core::exec::Script;
use rustls::crypto::cipher::{AeadKey, Iv};
use rustls::crypto::ring::{cipher_suite::TLS13_AES_256_GCM_SHA384, kx_group::SECP256R1};
use sha2::{Digest as _, Sha256};

use crate::frame::quote;

/// What comes before the point itself in the DER form of a P-256 public key.
const P256_DER: [u8; 26] = [
    0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce,
    0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00,
];

pub(crate) struct Sealed {
    /// Our public key, in DER.
    pub key: Vec<u8>,
    pub contents: Vec<u8>,
}

/// `node_key` is the node's public key in DER.
pub(crate) fn seal(node_key: &[u8], contents: &[u8]) -> Result<Sealed, String> {
    let words = |e: rustls::Error| e.to_string();
    let point = node_key.strip_prefix(&P256_DER).ok_or("this is not a P-256 public key")?;
    let ours = SECP256R1.start().map_err(words)?;
    let key = [&P256_DER, ours.pub_key()].concat();
    let shared = ours.complete(point).map_err(words)?;
    let hash = Sha256::new().chain_update(shared.secret_bytes()).chain_update(node_key).chain_update(&key);
    // `openssl enc -md sha256 -nosalt` takes a passphrase, and its hash is the AES key.
    let aes_key: [u8; 32] = Sha256::digest(hex::encode(hash.finalize())).into();

    let mut sealed = hex::encode(Sha256::digest(contents)).into_bytes();
    sealed.extend_from_slice(contents);
    // rustls gives access to plain AES-GCM only through its QUIC keys. The key is used once, so the
    // nonce can be zero.
    let cipher = TLS13_AES_256_GCM_SHA384.tls13().and_then(|suite| suite.quic).ok_or("this build has no AES-GCM")?;
    let cipher = cipher.packet_key(AeadKey::from(aes_key), Iv::from([0; 12]));
    cipher.encrypt_in_place(0, &[], &mut sealed).map_err(words)?;
    Ok(Sealed { key, contents: sealed })
}

fn node_key_file(id: uuid::Uuid) -> String {
    format!("/run/keephouse-key-{}", id.simple())
}

/// Makes the node's key pair and prints the public half.
pub(crate) fn key_script(id: uuid::Uuid) -> Script {
    let body = format!(
        "set -eu; umask 077\n\
         command -v openssl >/dev/null || {{ echo 'the openssl command is missing on this node' >&2; exit 1; }}\n\
         find /run -maxdepth 1 -name 'keephouse-key-*' -mmin +60 -exec rm -f {{}} + 2>/dev/null || true\n\
         openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -pkeyopt ec_param_enc:named_curve -out {key}\n\
         openssl pkey -in {key} -pubout -outform DER | base64 -w0\n",
        key = node_key_file(id)
    );
    Script::new("make a key for a file", body)
}

/// Opens what [`seal`] made and puts it in place. The sealed contents are next to the script, in the
/// file `data`.
pub(crate) fn open_script(id: uuid::Uuid, sealed: &Sealed, path: &str, mode: u32, owner: &str) -> Script {
    let body = format!(
        r#"set -euo pipefail; umask 077
key={key}; path={path}; dir=${{path%/*}}; dir=${{dir:-/}}; new=
trap 'rm -f -- "$key" "$key".* ${{new:+"$new"}}' EXIT
[ -s "$key" ] || {{ echo 'the key for this file is gone from the node' >&2; exit 1; }}
printf %s {ours} | base64 -d >"$key.peer"
secret=$({{ openssl pkeyutl -derive -inkey "$key" -peerkey "$key.peer" -peerform DER
  openssl pkey -in "$key" -pubout -outform DER; cat "$key.peer"; }} | sha256sum | cut -c1-64)
printf %s "$secret" | openssl enc -d -aes-256-ctr -md sha256 -nosalt -iv 00000000000000000000000000000002 \
  -pass stdin -in "${{0%/*}}/data" -out "$key.open" 2>"$key.err" || {{ cat "$key.err" >&2; exit 1; }}
(umask 022; mkdir -p -- "$dir")
new=$(mktemp "$dir/.keephouse.XXXXXXXX")
tail -c +65 "$key.open" >"$new"
[ "$(head -c 64 "$key.open")" = "$(sha256sum <"$new" | cut -c1-64)" ] || {{ echo 'the file arrived damaged' >&2; exit 1; }}
chown -- {owner} "$new"
chmod {mode:o} "$new"
sync "$new"
mv -fT -- "$new" "$path"
new=
"#,
        key = node_key_file(id),
        ours = BASE64_STANDARD.encode(&sealed.key),
        path = quote(path),
        owner = quote(owner),
    );
    Script::new(format!("write {path}"), body)
}

#[cfg(test)]
pub(crate) mod tests {
    use rustls::crypto::ActiveKeyExchange;

    use super::*;

    /// The node's side, in Rust. That `openssl` does the same is shown in Docker.
    pub struct NodeKey {
        pub public: Vec<u8>,
        private: std::sync::Mutex<Option<Box<dyn ActiveKeyExchange>>>,
    }

    impl NodeKey {
        pub fn new() -> Self {
            let pair = SECP256R1.start().unwrap();
            let public = [&P256_DER, pair.pub_key()].concat();
            Self { public, private: std::sync::Mutex::new(Some(pair)) }
        }

        pub fn open(&self, theirs: &[u8], sealed: &[u8]) -> Vec<u8> {
            let pair = self.private.lock().unwrap().take().expect("a key is used once");
            let shared = pair.complete(theirs.strip_prefix(&P256_DER).unwrap()).unwrap();
            let secret = [shared.secret_bytes(), &self.public, theirs].concat();
            let key: [u8; 32] = Sha256::digest(hex::encode(Sha256::digest(secret))).into();
            // In counter mode, encrypting twice gives the text back.
            let suite = TLS13_AES_256_GCM_SHA384.tls13().unwrap().quic.unwrap();
            let mut text = sealed.to_vec();
            suite.packet_key(AeadKey::from(key), Iv::from([0; 12])).encrypt_in_place(0, &[], &mut text).unwrap();
            let contents = text.split_off(64);
            assert_eq!(text, hex::encode(Sha256::digest(&contents)).into_bytes());
            contents
        }
    }

    #[test]
    fn the_same_contents_never_look_the_same() {
        let node = NodeKey::new();
        let [one, two] = [(); 2].map(|()| seal(&node.public, b"password").unwrap());
        assert_ne!((&one.key, &one.contents), (&two.key, &two.contents));
        assert_ne!(one.contents, two.contents);
        assert_eq!(node.open(&two.key, &two.contents), b"password");
    }

    #[test]
    fn a_key_that_is_not_one_is_an_error() {
        let node = NodeKey::new();
        let off_the_curve = [&P256_DER[..], &[4], &[1; 64]].concat();
        for bad in [&b""[..], &node.public[..60], &node.public[1..], &off_the_curve] {
            assert!(seal(bad, b"password").is_err(), "{bad:?}");
        }
    }
}
