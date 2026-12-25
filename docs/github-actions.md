# From GitHub Actions

How to run `kh` in a workflow: health checks on a schedule, and migrations or node operations that someone approves.

> **Nobody has run these workflows yet.** There is no release to download, and `kh` has never run on real EC2. Try them
> on a test cluster first.

`kh` needs no open port and no SSH key. It reaches the nodes through SSM, so a runner that GitHub hosts can do it with
an AWS role alone.

## Know this first

**Whoever can make a workflow use the role can be root on your nodes.** `kh` runs its commands on the nodes as root,
even for `kh status` and `kh doctor`. [iam.md](iam.md#know-this-first) says why. So:

- Let AWS give each role to one environment of your repository only, never to every branch or pull request.
- Let these environments be used from your main branch only.
- Never use them in a workflow for pull requests. Whoever opens one can change what it runs.

## Set it up once

This guide uses two environments, each with a role of its own:

| Environment | For | Policies from [iam.md](iam.md) | Reviewer |
|---|---|---|---|
| `clickhouse-health` | `kh doctor` | [the first one](iam.md#look-and-run-commands-on-the-nodes), and the one for [the password](iam.md#read-the-clickhouse-password) | none, it runs every day |
| `clickhouse` | what changes the cluster | [those for the operator](iam.md#for-the-operator) | yes |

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

   Repositories made after 15 July 2026 have numbers in that name, as in
   `repo:OWNER@123456/REPO@456789:environment:...`. [GitHub's
   guide](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws) has the
   details.
3. For the role that changes the cluster, raise the maximum session duration in AWS. A session lasts one hour unless you
   ask for more, and a new node may copy data for longer than that. When it ends, `kh` can do nothing more, and you have
   to run the command again.
4. In GitHub, make the two environments. Allow only your main branch in both, and add a required reviewer to
   `clickhouse`.
5. Put `kh.toml` into the repository. It holds no secrets: `password` only says where the password is. With
   `{ ssm-parameter = "/clickhouse/prod/admin" }` the role reads it, and GitHub never has it.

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

The job fails when `kh` ends with anything but 0:

| Exit code | Here it means |
|---|---|
| 0 | nothing found that is bad enough |
| 1 | it could not check everything, or could not start. This is not the same as healthy |
| 2 | it found problems |

For a problem that you know and accept, add a `silence` entry with a reason to `kh.toml`. The report still shows it, and
it no longer fails the job. An entry accepts findings up to a warning. For a critical one it must say
`severity = "critical"`.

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

- **`--yes` answers the question.** Nobody can type in a workflow, so without it `kh` changes nothing and fails. A step
  that cannot be undone also needs `--confirm NAME`.
- **The plan is made again when the command starts.** Someone who approves a job after reading a plan approves the
  command, not that plan. If the cluster has changed since, so has the plan. `kh` still refuses whatever is not safe.
- **A backup changes the cluster a little too.** It moves waiting rows to where they belong first, so
  `kh backup create` needs `--yes` as well.
- **Do not cancel a job that is running.** GitHub gives it about ten seconds, which is not enough to finish a step. `kh`
  can cope with that, but a node may stay out of service until you run the same command again.

`concurrency` keeps two jobs apart. `kh` has locks of its own as well, so a job and a person at a terminal do not get in
each other's way: the one who comes second is told who holds the lock, and ends with 69. A migration waits up to ten
minutes for the other one first; `--wait` changes that.

## When a job failed

Run the same command again. `kh` looks at the cluster, sees which steps are done, and goes on after them. The exit code
says what to expect:

| Exit code | Then |
|---|---|
| 65 | `kh` refused, because something was not safe. The message names the rule and what to do. Running it again changes nothing |
| 69 | someone else is working on the cluster. Try again later |
| 75 | it stopped on the way. Run it again to go on |

With `--json`, `kh` writes one line for each event instead of text, for a workflow that wants to read them.
