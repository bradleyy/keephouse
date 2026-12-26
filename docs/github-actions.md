# From GitHub Actions

Health checks on a schedule, and migrations or node operations that someone approves.

> **Nobody has run these workflows yet.** There is no release to download. Try them on a test cluster first.

`kh` needs no open port and no SSH key. It reaches the nodes through SSM, so a runner that GitHub hosts can do it with an
AWS role alone.

**Whoever can make a workflow use the role can be root on your nodes**, even with the role for `kh doctor`.
[iam.md](iam.md#know-this-first) says why. So let AWS give each role to one environment of your repository, let these
environments be used from your main branch only, and never use them in a workflow for pull requests.

## Set it up once

| Environment | For | [Policies](iam.md#the-policies) | Reviewer |
|---|---|---|---|
| `clickhouse-health` | `kh doctor` | `operator-look.json`, `operator-password.json` | none, it runs every day |
| `clickhouse` | what changes the cluster | those for the operator | yes |

1. In AWS, add GitHub as an identity provider: the URL is `https://token.actions.githubusercontent.com` and the audience
   `sts.amazonaws.com`.
2. Make the two roles. The trust policy of each names its environment:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Principal": { "Federated": "arn:aws:iam::ACCOUNT:oidc-provider/token.actions.githubusercontent.com" },
         "Action": "sts:AssumeRoleWithWebIdentity",
         "Condition": {
           "StringEquals": {
             "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
             "token.actions.githubusercontent.com:sub": "repo:OWNER/REPO:environment:clickhouse"
           }
         }
       }
     ]
   }
   ```

   Repositories made after 15 July 2026 have numbers in that name, as in `repo:OWNER@123456/REPO@456789:environment:...`.
   [GitHub's guide](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)
   has the details.
3. For the role that changes the cluster, raise the maximum session duration in AWS. A new node may copy data for longer
   than the usual hour. When the session ends, `kh` stops, and you have to run the command again.
4. In GitHub, make the two environments. Allow only your main branch in both, and add a required reviewer to
   `clickhouse`.
5. Put `kh.toml` into the repository. It holds no secrets: `password` only says where the password is.

## Check the cluster every morning

```yaml
name: ClickHouse health
on:
  schedule:
    - cron: "0 6 * * *"
  workflow_dispatch:

permissions:
  contents: read
  id-token: write # to get the AWS role

jobs:
  doctor:
    runs-on: ubuntu-24.04
    environment: clickhouse-health
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
      - name: Install kh
        env:
          GH_TOKEN: ${{ github.token }}
          VERSION: v0.1.0
        run: |
          name="kh-$VERSION-x86_64-unknown-linux-musl"
          gh release download "$VERSION" --repo bradleyy/keephouse --pattern "$name.tar.gz"
          gh attestation verify "$name.tar.gz" --repo bradleyy/keephouse
          tar -xzf "$name.tar.gz"
          echo "$PWD/$name" >> "$GITHUB_PATH"
      - uses: aws-actions/configure-aws-credentials@789683517d297d8e6dae7a179e3ab5483a61a739 # v6.3.3
        with:
          role-to-assume: arn:aws:iam::ACCOUNT:role/ROLE
          aws-region: REGION
      - run: kh doctor --fail-on warning
```

The job fails when `kh doctor` finds a problem, and also when it could not check everything. To accept a finding that you
know, add a `silence` entry with a reason to [`kh.toml`](../crates/keephouse-cli/docs/kh.toml).

## Change the cluster

Use the same steps as above, with these differences:

```yaml
concurrency:
  group: clickhouse-prod
  cancel-in-progress: false

jobs:
  migrate:
    environment: clickhouse
    timeout-minutes: 350
    steps:
      # ... as above, and for the AWS role also:
      #   role-duration-seconds: 21600
      - run: kh migrate plan
      - run: kh migrate apply --yes
```

- **`--yes` answers the question.** Without it `kh` changes nothing and fails, because nobody can type in a workflow. A
  step that cannot be undone also needs `--confirm NAME`.
- **The plan is made again when the command starts.** Someone who approves a job after reading a plan approves the
  command, not that plan. `kh` still refuses whatever is not safe.
- **Do not cancel a job that is running.** A node may stay out of service until you run the same command again.
- **When a job failed**, run it again if the exit code is 75, and later if it is 69, because someone else is at work. With
  65 the message says what to correct first.
