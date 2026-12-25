//! Runs a script with a secret in it so that the provider sees neither the script nor what it prints.
//!
//! A provider may keep every command and its output, as SSM does for 30 days. Only
//! [`put_file`](keephouse_core::exec::NodeExec::put_file) promises to leave no trace. So the script goes to the node as a
//! file, with a key for this one run as its first line, and its output comes back encrypted with that key.

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use keephouse_core::exec::Output;
use keephouse_core::{Error, Node, Refusal};
use rustls::crypto::cipher::{AeadKey, Iv};
use rustls::crypto::ring::cipher_suite::TLS13_AES_256_GCM_SHA384;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::transport::Failure;

/// For one run only: the same key again would show how two outputs differ.
pub(crate) fn new_key() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

/// Runs the script in `file` and seals what it prints. Both files are gone before it starts, so however it ends, it
/// leaves nothing behind.
pub(crate) fn runner(id: &str, file: &str) -> String {
    format!(
        "finish() {{ printf '\\nkeephouse %s %s\\n' {id} \"$1\"; exit 0; }}\n\
         umask 077\n\
         file={file}\n\
         [ -r \"$file\" ] || finish no-file\n\
         exec 4< \"$file\" 5> \"$file.err\" 6< \"$file.err\"\n\
         rm -f \"$file\" \"$file.err\"\n\
         command -v openssl > /dev/null || finish no-openssl\n\
         IFS= read -r key <&4\n\
         {{ sh <&4 2>&5; printf '\\nstderr of %s\\n' {id}; cat <&6; }} |\n\
         openssl enc -aes-256-ctr -md sha256 -nosalt -iv 00000000000000000000000000000002 -pass fd:7 7<<KEY |\n\
         $key\n\
         KEY\n\
         base64 -w0\n\
         finish sealed\n"
    )
}

/// Turns what [`runner`] printed into the output of the script itself.
pub(crate) fn open(key: &str, id: &str, node: &Node, sealed: Output) -> Result<Output, Failure> {
    let (text, end) = match sealed.stdout.rsplit_once(&format!("\nkeephouse {id} ")) {
        Some((text, end)) => (text, end.trim()),
        // The reader of the script's own output says what is wrong.
        None => return Ok(sealed),
    };
    match end {
        "no-file" => Err(Failure::Unsent("the statement was written on the node but cannot be read there".into())),
        "no-openssl" => {
            let reason = format!(
                "{} has no `openssl` command, and without it the answer to a statement with a secret could stay readable \
                 in the provider's command history",
                node.name
            );
            let refusal = Refusal::new("secret-in-transit", reason);
            Err(Failure::Other(Error::from(
                refusal.with_fix("Install openssl there, or connect to the node's HTTP port"),
            )))
        }
        _ => {
            let opened = BASE64_STANDARD.decode(text.trim()).ok().and_then(|bytes| decrypt(key, bytes));
            let text = opened.map(|bytes| String::from_utf8_lossy(&bytes).into_owned());
            let parts = text.as_deref().and_then(|text| text.rsplit_once(&format!("\nstderr of {id}\n")));
            let (stdout, stderr) = parts
                .ok_or_else(|| Failure::unclear("what the node sealed cannot be opened, so the answer is lost"))?;
            Ok(Output { stdout: stdout.into(), stderr: stderr.into(), ..sealed })
        }
    }
}

/// rustls gives access to AES-GCM only through its QUIC keys. AES-GCM encrypts like AES in counter mode, starting from
/// block 2, and in counter mode encrypting again gives the text back.
fn decrypt(key: &str, mut bytes: Vec<u8>) -> Option<Vec<u8>> {
    // What `openssl enc -md sha256 -nosalt` makes of a passphrase.
    let key: [u8; 32] = Sha256::digest(key).into();
    let cipher = TLS13_AES_256_GCM_SHA384.tls13()?.quic?.packet_key(AeadKey::from(key), Iv::from([0; 12]));
    cipher.encrypt_in_place(0, &[], &mut bytes).ok()?;
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use keephouse_core::{ClusterName, NodeId, NodeState, Phase};

    use super::*;

    fn opened(key: &str, stdout: &str) -> Result<Output, Failure> {
        let node = Node {
            id: NodeId::new("n"),
            cluster: ClusterName::new("test"),
            name: "ch1".into(),
            roles: BTreeSet::new(),
            shard: None,
            replica: None,
            keeper_id: None,
            host: "ch1".into(),
            address: None,
            phase: Phase::Active,
            operation: None,
            data_disks: None,
            zone: None,
            machine_type: None,
            image: None,
            state: NodeState::Running,
            launched_at: None,
            tags: BTreeMap::new(),
        };
        open(key, "abc", &node, Output { status: 0, stdout: stdout.into(), stderr: "outer".into(), truncated: false })
    }

    #[test]
    fn what_openssl_sealed_can_be_opened() {
        // Made by the runner in the image of 26.3, with OpenSSL 3.0.2.
        const SEALED: &str = "O6tu7HiPtfvyfYlWlNHXyWuCJHZXiLXM8VbUSB/a6nOFnD8OYy+Qeg7dhTwZ";
        let whole = format!("{SEALED}\nkeephouse abc sealed\n");
        let output = opened("KEYKEYKEY", &whole).unwrap();
        assert_eq!((&*output.stdout, &*output.stderr), ("xrow é\n\nkeephouse abc 0\n", "oops\n"));
        for (key, stdout) in [
            ("ANOTHER", whole.clone()),
            ("KEYKEYKEY", whole.replace("O6tu", "O6t")),
            ("KEYKEYKEY", format!("{}\nkeephouse abc sealed\n", &SEALED[..32])),
            ("KEYKEYKEY", "\nkeephouse abc sealed\n".into()),
        ] {
            assert!(matches!(opened(key, &stdout), Err(Failure::Unclear { .. })), "{key} {stdout}");
        }
        // Without the last line, whoever reads the script's own output sees that it did not end.
        assert_eq!(opened("KEYKEYKEY", SEALED).unwrap().stdout, SEALED);
    }

    #[test]
    fn every_run_has_a_key_of_its_own() {
        assert_ne!(new_key(), new_key());
        assert!(new_key().len() == 64 && new_key().bytes().all(|b| b.is_ascii_hexdigit()));
    }
}
