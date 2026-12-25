# Contributing

Bug reports, fixes and ideas are welcome. For anything larger than a fix, open an issue first, so nobody writes code
that does not fit. [docs/architecture.md](docs/architecture.md) explains how the crates fit together.

By sending a change you agree to license it under [Apache-2.0](LICENSE). There is nothing to sign.

## Build and test

You need Rust 1.97 or newer. Docker is needed only for the tests against real servers.

```sh
cargo test --workspace                 # needs no Docker and no AWS account
cargo test --workspace -- --ignored    # starts ClickHouse and Keeper containers
```

The tests are fast, but the first build is not: one crate, `aws-sdk-ec2`, needs at least 9 GB of memory to compile. With
less, leave out the AWS crate and the CLI, which joins everything. CI tests them for you.

```sh
cargo test --workspace --exclude keephouse-aws --exclude keephouse-cli
```

`tests/aws/run.sh` runs `kh` on a throwaway cluster in your own AWS account, for about 1 dollar. Read
[its README](tests/aws/README.md) first. CI does not run it.

The containers run systemd, which needs inotify instances. Linux allows 128 for each user by default, and with many
containers at once that runs out: a container then stops right after it started. With Docker in a virtual machine, set this
there:

```sh
sudo sysctl fs.inotify.max_user_instances=4096
```

Each adapter in `integrations/` is a project of its own with its own dependencies, so the commands above do not reach it.
Its README says how to test it. For Cot, for example:

```sh
cd integrations/cot
cargo test --workspace --all-features
cargo test --workspace --all-features -- --ignored    # starts ClickHouse and PostgreSQL containers
```

Before you push, run what CI runs:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check                       # cargo install --locked cargo-deny
python3 .github/check-docs.py target/debug/kh    # do the documents agree with the code?
```

No test may need an AWS account. AWS code is tested against recorded answers.

## Rules for the code

- No `unsafe`. No `unwrap`, `expect` or `panic!` outside tests.
- An error says what was tried, on which node, and what to do next.
- Values never go into SQL or shell text without quoting. Use bound parameters where ClickHouse takes them, and
  `keephouse_core::sql::{ident, literal}` where it does not.
- Secrets never reach output, logs, `Debug`, process arguments or the query log.
- If something could not be checked, say so. It is never reported as healthy or done.
- Small and plain beats clever. No abstraction with one user.
- Comments say why, not what.

## Rules for the tests

- A test must be able to fail. For behaviour that matters, break the code once and see the test catch it.
- A mock shows that the code does what you think ClickHouse expects. It does not show what ClickHouse does. If a
  container can prove it, use one, and mark the test `#[ignore = "needs Docker"]`. No other reason to ignore a test
  is accepted, because CI runs every ignored test in the Docker job.

## Adding or changing a safety rule

Rules that stop `kh` from losing data are pure functions in `crates/keephouse-core/src/guard.rs`. A new rule needs:

1. a stable id, a reason that states what was seen, and a fix the operator can act on;
2. a unit test for the refusal, and one for the nearest case that is allowed;
3. a row in [docs/safety.md](docs/safety.md).

A change that makes a rule weaker needs its own pull request and a reason.

## Ideas and code from other projects

Ideas are fine; credit them in [docs/PRIOR_ART.md](docs/PRIOR_ART.md). Do not copy code, whatever its licence.

## Releasing

For maintainers.

1. Set the version in `Cargo.toml`, move the changelog entries under it, and merge.
2. Wait until CI has passed on `main`.
3. Push a tag: `git tag v0.1.0 && git push origin v0.1.0`.

The release workflow checks the tag against the version, checks that CI passed for that commit, builds `kh` for macOS
and Linux on arm64 and x86, runs each binary on its own kind of machine, and drafts a release with checksums and
provenance. Read the draft, then publish it.
Nothing is published to crates.io, PyPI or Homebrew yet.
