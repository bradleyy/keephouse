# The test on real EC2

`run.sh` creates a small ClickHouse cluster in your AWS account, runs `kh` on it as an operator would, compares the rows,
and destroys everything. The other tests of `kh` use containers and stand-ins for AWS. This one shows whether AWS does
what `kh` expects.

## What it does

1. It creates a network of its own with 2 shards of 2 replicas, 3 Keeper members, a load balancer, a bucket and the roles
   from [docs/iam.md](../../docs/iam.md) and [docs/backups.md](../../docs/backups.md). One shard runs Ubuntu 24.04, the other
   Amazon Linux 2023.
2. A machine outside of the cluster writes rows through the load balancer all the time.
3. `kh` runs with the operator's role only: `status`, `doctor`, `migrate`, `node replace`, `node add`, `node remove`,
   `restart`, `upgrade` and `backup`. One node is healthy when it is replaced, and one has lost its machine. `kh` is killed
   twice during a replacement and once during an upgrade, and has to go on from there.
4. After each change, every confirmed row must be there once, and the replicas of a shard must be the same.
5. At the end, no machine, disk or tag may be left over from the work of `kh`. Then the test destroys the rest.

It takes 2 to 3 hours and costs about 1 dollar. It shows the estimate and asks before it creates anything.

## What it needs

- An AWS account, best one without anything important in it, and credentials for it that may create all of this, IAM roles
  included. Not those of the root user, who cannot take on a role. They must last for 3 hours. If they end earlier, the
  test fails, and you clean up as shown below.
- A quota of 8 or more vCPUs for "Running On-Demand Standard instances". New accounts may have 5. An increase is free.
- `aws` (version 2), `tofu` (1.8 or later), `jq`, `openssl` and Rust.

## Run it

```sh
aws sts get-caller-identity              # shows the account of your credentials
tests/aws/run.sh start ACCOUNT_ID        # or: start ACCOUNT_ID eu-central-1
```

It refuses to start if the id is not that of your credentials. The report and the full log are in `tests/aws/runs/RUN_ID/`.
The folder also has the passwords of the test cluster. Delete it when you no longer need it.

## Clean up

The test destroys everything when it ends, also after a failure or Ctrl-C. It then looks for what is left and says so.
To look again and remove the rest:

```sh
tests/aws/run.sh clean ACCOUNT_ID RUN_ID
```

Without the folder of the run, add the region. Then this removes only the machines and disks, and lists the rest for you to
delete. AWS may leave the roles out of that list. Their names begin with the id of the run.

If your computer goes away, a small function in your account destroys the machines, the disks and the load balancer 6 hours
after the start. The rest costs next to nothing. Remove it with `clean`.

Everything has the tag `keephouse-test` with the id of the run. The test changes nothing that does not have it.
