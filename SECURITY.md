# Security

## Report a problem

Report it privately through GitHub: open the **Security** tab of this repository and choose
[**Report a vulnerability**](../../security/advisories/new). Please do not open a public issue.

Say what you did, what happened, which version of `kh` you used (`kh --version`) and which version of the
ClickHouse server. Leave out real passwords, keys and host names; we do not need them.

This is a volunteer project. There is no bounty and no promised response time.

## Versions

Only the newest release gets fixes.

## What counts

`kh` can destroy machines and change every database in a cluster, so we treat these as security problems, not as
ordinary bugs:

- A way to destroy a node, or to take one out of service, that gets past the rules in
  [docs/safety.md](docs/safety.md).
- A secret that shows up in output, logs, process arguments, files left on a node, or the ClickHouse query log.
- A name, tag, file or server answer that ends up being run as SQL or as shell text.
- A release file that does not match its checksum or its provenance.

A person who already has your AWS credentials or your ClickHouse admin password can do all of this without `kh`.
That is outside what this project can defend.

## Check a download

Every release has a `SHA256SUMS` file and a signed record of the workflow run that built it:

```sh
sha256sum --check --ignore-missing SHA256SUMS    # on macOS: shasum -a 256 --check --ignore-missing SHA256SUMS
gh attestation verify kh-VERSION-TARGET.tar.gz --repo OWNER/REPO
```

`OWNER/REPO` is this repository's name on GitHub.
