use std::fmt::Write as _;
use std::io::{self, Write as _};

use flate2::Compression;
use flate2::write::GzEncoder;
use keephouse_core::{Error, Result};

use crate::spec::NodeSpec;

/// EC2 takes no more than this, before its own base64 encoding.
const LIMIT: usize = 16 * 1024;

/// No value can hold a line break, so no file can contain this line. Base85 has no dot.
const END: &str = "KEEPHOUSE.END";

impl NodeSpec {
    /// One script that turns a new Ubuntu 24.04 or Amazon Linux 2023 machine, x86 or arm64, into this
    /// node. Hand it to the machine as user data. It needs no secret and contains none.
    ///
    /// It writes the files and starts a service that does the rest, also after a reboot; follow that with
    /// [`crate::progress_script`]. On a machine that is set up it does nothing, so old user data cannot bring
    /// back an old configuration.
    ///
    /// # Errors
    /// The same as [`NodeSpec::files`], and when the script would be larger than EC2 allows. That happens
    /// at about 150 servers with names as long as EC2's own.
    pub fn user_data(&self) -> Result<String> {
        let mut unpack = String::from("set -e\nput() { mkdir -p \"${1%/*}\"; cat >\"$1\"; chmod \"$2\" \"$1\"; }\n");
        for file in self.files()? {
            // The owner is set later: the user `clickhouse` does not exist yet.
            let _ = write!(unpack, "put {} {:o} <<'{END}'\n{}{END}\n", file.path, file.mode, file.contents);
        }
        let packed = compress(unpack.as_bytes()).map_err(|e| Error::Other(e.into()))?;
        let script = format!(
            r#"#!/bin/bash
# keephouse: makes this machine a node of a ClickHouse cluster. It holds no secrets.
set -euo pipefail
done=/var/lib/keephouse/bootstrapped
id=$(cat /var/lib/cloud/data/instance-id)
if [[ -e $done ]]; then
  if [[ $(<"$done") == "$id" ]]; then exit 0; fi
  echo 'keephouse: this image was made from a running node. Use a clean Ubuntu or Amazon Linux image.' >&2
  exit 1
fi
# An image can have them already. They would run now with the settings of the package.
for unit in clickhouse-server clickhouse-keeper; do systemctl disable --now "$unit" 2>/dev/null || true; done
files=$(mktemp)
python3 -c 'import base64, gzip, sys; sys.stdout.buffer.write(gzip.decompress(base64.b85decode(sys.stdin.read().replace("\n", ""))))' <<'{END}' >"$files"
{}{END}
bash "$files"
rm "$files"
# From here a power cut does no harm: the service goes on at the next start.
sync
systemctl daemon-reload
systemctl enable --now keephouse-node-install
"#,
            base85(&packed)
        );
        if script.len() > LIMIT {
            return Err(Error::Config(format!(
                "the user data for {} is {} bytes, and EC2 allows {LIMIT}",
                self.host,
                script.len()
            )));
        }
        Ok(script)
    }
}

fn compress(data: &[u8]) -> io::Result<Vec<u8>> {
    let mut packed = GzEncoder::new(Vec::new(), Compression::best());
    packed.write_all(data)?;
    packed.finish()
}

/// Base85 as Python and git write it, in lines of 120 characters. It takes 6% less room than base64, which
/// is enough for some 50 more servers. The node reads it with Python, which cloud-init is written in.
fn base85(data: &[u8]) -> String {
    const ALPHABET: &[u8; 85] =
        b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#$%&()*+-;<=>?@^_`{|}~";
    let mut text = String::with_capacity(data.len() * 4 / 3);
    for line in data.chunks(96) {
        for chunk in line.chunks(4) {
            let mut bytes = [0; 4];
            bytes[..chunk.len()].copy_from_slice(chunk);
            let word = u32::from_be_bytes(bytes);
            for place in (0..=4).rev().take(chunk.len() + 1) {
                text.push(ALPHABET[(word / 85_u32.pow(place) % 85) as usize].into());
            }
        }
        text.push('\n');
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected values are Python's. `tests/render.rs` lets it read a whole script back.
    #[test]
    fn base85_as_python_writes_it() {
        let known: [(&[u8], &str); 5] =
            [(b"", ""), (b"f", "W&\n"), (b"foo", "W^Zo\n"), (b"foob", "W^Zp|\n"), (b"\xff\xff\xff\xff\0", "|NsC000\n")];
        for (plain, encoded) in known {
            assert_eq!(base85(plain), encoded);
        }
        assert_eq!(base85(&[0xff; 97]).lines().map(str::len).collect::<Vec<_>>(), [120, 2]);
    }
}
