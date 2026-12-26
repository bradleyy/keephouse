# AWS: tags and permissions

What `kh` needs in AWS to work on a ClickHouse® cluster, and nothing more.

> **No AWS account has ever evaluated these policies.** They follow the requests that `kh` sends to a stand-in for AWS in
> its own tests. Try them on a test cluster first, and expect changes.

## Tags

`kh` finds a cluster by its tags. Set them when you first deploy it. `kh` cannot do that, because the policies below do
not let it.

| Tag | On | Value |
|---|---|---|
| `keephouse:cluster` | machines, all of their disks, target groups | the name of the cluster in `kh.toml`, such as `prod` |
| `keephouse:roles` | machines | `server`, `keeper` or `server+keeper` |
| `keephouse:shard`, `keephouse:replica` | servers | the macros `shard` and `replica` of the server |
| `keephouse:keeper-id` | members of Keeper | the number of the member |
| `keephouse:host` | machines | the host name that the other nodes use for this one |
| `Name` | machines | what `kh` calls the node, such as `s1r1`. Without it, the instance id |
| `keephouse:disk` | disks, except the root disk | `data`, or `other` when it holds no ClickHouse or Keeper data. A machine without any `data` disk needs `other` on its root disk |

The machines run the SSM agent, and have `bash`, coreutils and `openssl`.

## Know this first

**Everyone who can run `kh` on a cluster can be root on its nodes.** `kh` sends its commands through SSM Run Command,
which runs them as root. That is true for `kh status` as well. `operator-look.json` cannot launch or destroy machines,
but it is not a read-only policy. It can also read the output of every Run Command in the account and region, because
AWS has no way to limit that.

**The tag `keephouse:cluster` decides what `kh` may touch.** Everyone who may change that tag can add a machine to the
cluster or take one out. Give `ec2:CreateTags` and `ec2:DeleteTags` to few people.

## The policies

They are files in [iam/](iam), ready for `aws iam create-policy --policy-document file://...` once you have replaced the
words in capitals.

| For the operator | When |
|---|---|
| [`operator-look.json`](iam/operator-look.json) | always: find the machines and run commands on them |
| [`operator-traffic.json`](iam/operator-traffic.json) | for `kh status` and every command that works on a node. Without a load balancer, `ReadTargets` is enough |
| [`operator-nodes.json`](iam/operator-nodes.json) | for `kh node replace`, `add` and `remove`, on top of the two above |
| [`operator-dns.json`](iam/operator-dns.json) | if `dns_zone` is set in `kh.toml`. Leave `FindTheZone` out if that is the id of the zone |
| [`operator-password.json`](iam/operator-password.json) | if the ClickHouse password is in Parameter Store, as a `SecureString`, or in Secrets Manager. Keep the statement that you need, and `DecryptThePassword` only for a KMS key of your own |
| [`operator-disk-key.json`](iam/operator-disk-key.json) | if the disks use a KMS key of your own. The key's own policy must allow this too |

| For the role of the nodes | When |
|---|---|
| [`node.json`](iam/node.json) | always: what the SSM agent needs, and the two secrets named in `new_nodes` in `kh.toml`. A new machine reads them itself while it is set up |
| [`node-secrets.json`](iam/node-secrets.json) | if these two are in Secrets Manager, or use a KMS key of your own. In Secrets Manager their names in `kh.toml` begin with `/aws/reference/secretsmanager/`. The node still asks SSM for them, so put `parameter/aws/reference/secretsmanager/NAME` into `node.json` |
| [`node-backups.json`](iam/node-backups.json) | for [backups](backups.md#the-bucket). The servers write them to S3 themselves |

| Word | Meaning | Example |
|---|---|---|
| `REGION` | your region | `eu-west-1` |
| `ACCOUNT` | your account number | `111122223333` |
| `CLUSTER` | the value of the tag `keephouse:cluster` | `prod` |
| `SUBNET_ID` | where new nodes go. List several if you use several | `subnet-0123456789abcdef0` |
| `SG_ID` | the security group of the nodes. The same goes for this one | `sg-0123456789abcdef0` |
| `NODE_ROLE` | the role that the nodes run with | `clickhouse-node` |
| `ZONE_ID` | the Route 53 zone with the host names of the nodes | `Z0123456789ABCDEFGHIJ` |
| `KEY_ID` | a KMS key of your own | `1234abcd-12ab-34cd-56ef-1234567890ab` |
| `BUCKET`, `PATH` | where the backups go | `my-bucket`, `clickhouse` |

Many people give their nodes AWS's managed policy `AmazonSSMManagedInstanceCore` in place of the statement
`TakeCommands`. It works too, but it lets every program on the node read every parameter in the account. If you use it,
encrypt what a node must not read with a KMS key that its role cannot use. The key that AWS uses by default does not
help.

## Load balancers

Give the tag `keephouse:cluster` to every target group that has a server of the cluster in it. Register every server in
all of them, with the same ports and the same `AvailabilityZone`, if you set one. `kh` stops before it changes anything
when it finds something else:

- `untagged-target-group`: a server is in a target group without the tag. `kh` could take a node out of it, but would
  not know to put the next one in.
- `odd-target`: a node is registered in another way than the other servers, so it would come back differently.

**`kh` does not notice an untagged group of type `ip` in another VPC**, for example behind a load balancer in a peered
VPC: the same address may be another machine there. It then restarts a node while clients are connected to it. If the
cluster itself spans several VPCs and each has a group of its own, use groups of type `instance`.

## Two actions to know about

**`ec2:DeleteTags` is left out on purpose, and `kh` never calls it.** A request that names no tags deletes all of them,
the cluster tag included, and a policy that allows only some tag names does not stop that. If you add this permission
for another tool, add `"Null": { "aws:TagKeys": "false" }` as well.

**`ec2:ModifyInstanceAttribute` (`KeepDisksAndUnprotect`) can do more than `kh` does with it.** `kh` uses it to keep a
moved disk when its machine goes, and to turn termination protection off right before it terminates a node. It can also
change the user data and the security groups of a node, and we know of no condition that prevents only that.

- Try this statement first on a test cluster. AWS does not say when it checks the disks for this action, so all disks
  need the tag of the cluster.
- If it is refused or left out, `kh` stops with an error after it has attached a moved disk, and that disk stays set to
  be deleted together with its new machine. Then turn termination protection off yourself, and do not move disks with
  `kh`.
