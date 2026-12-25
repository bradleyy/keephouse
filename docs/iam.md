# IAM permissions

What `kh` needs in AWS to work on a ClickHouse® cluster, and nothing more.

> **No AWS account has ever evaluated these policies.** They follow the requests that `kh` sends to a stand-in for AWS
> in its own tests. A script checked that every action, resource and condition key exists and fits together. A simulator
> that is not from AWS gave the expected answers, except for `RunShellScriptsOnly`, which it cannot judge. Try the
> policies on a test cluster first, and expect changes.

Replace these words before you use a policy:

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

## Know this first

**Everyone who can run `kh` on a cluster can be root on its nodes.** `kh` sends its commands through SSM Run Command,
which runs them as root. That is true for `kh status` as well. The first policy below cannot launch or destroy machines,
but it is not a read-only policy.

**The tag `keephouse:cluster` decides what `kh` may touch.** Everyone who may change that tag can add a machine to the
cluster or take one out. Give `ec2:CreateTags` and `ec2:DeleteTags` to few people.

**These need the tag `keephouse:cluster` = `CLUSTER`:** the machines, all of their disks, and the target groups. Tag
them when you first deploy the cluster. `kh` cannot do it, because these policies do not let it.

## For the operator

### Look, and run commands on the nodes

Every `kh` command that uses AWS needs this policy.

- **FindNodes**: to list the machines of the cluster, and to see which disks hold data, when they were made and whether
  they began empty, and which would be lost with a machine. AWS has no way to limit these actions to some machines.
- **RunOnClusterNodes**: to run commands, but only on machines with the tag of this cluster.
- **RunShellScriptsOnly**: the other half of the same permission. It names the one kind of command that `kh` sends.
- **FollowCommands**: to get the result of a command, and to cancel one that never arrived. AWS has no way to limit
  these to some machines, so this can read the output of every Run Command in the account and region.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindNodes",
      "Effect": "Allow",
      "Action": ["ec2:DescribeInstances", "ec2:DescribeInstanceTypes", "ec2:DescribeVolumes"],
      "Resource": "*"
    },
    {
      "Sid": "RunOnClusterNodes",
      "Effect": "Allow",
      "Action": "ssm:SendCommand",
      "Resource": "arn:aws:ec2:REGION:ACCOUNT:instance/*",
      "Condition": { "StringEquals": { "ssm:resourceTag/keephouse:cluster": "CLUSTER" } }
    },
    {
      "Sid": "RunShellScriptsOnly",
      "Effect": "Allow",
      "Action": "ssm:SendCommand",
      "Resource": "arn:aws:ssm:REGION::document/AWS-RunShellScript"
    },
    {
      "Sid": "FollowCommands",
      "Effect": "Allow",
      "Action": ["ssm:GetCommandInvocation", "ssm:CancelCommand"],
      "Resource": "*"
    }
  ]
}
```

### Take nodes in and out of traffic

Every command that works on a node needs `ReadTargets`, even in a cluster without a load balancer: `kh` first asks
whether clients can reach the node, and stops if it cannot find out. `MoveNodesInAndOut` is needed only with a load
balancer.

Give the tag `keephouse:cluster` to every target group that has a server of the cluster in it, and register every
server in all of them, with the same ports and the same `AvailabilityZone`, if you set one. A node counts as back in
traffic when it is healthy in every one of these groups that a load balancer uses. `kh` stops before it changes
anything when it finds something else:

- `untagged-target-group`: a server is in a target group without the tag. `kh` could take a node out of it, but would not
  know to put the next one in.
- `odd-target`: a node is registered in another way than the other servers, so it would come back differently: with other
  ports, for the clients of other zones, or under an address that is not its first private one.

A group of type `ip` may belong to another VPC than the nodes, for example with a load balancer in a peered VPC. With
the tag, every node of the cluster belongs in it too. **Without the tag, `kh` does not notice such a group**: the same
address may be another machine there. It then restarts a node while clients are connected to it. If the cluster itself
spans several VPCs and each has a group of its own, use groups of type `instance`, which hold only the nodes of their
VPC.

A node that is in only some of the groups is no problem. Taking it out or putting it back finishes the rest.

- **ReadTargets**: to see whether clients can reach a node now. AWS has no way to limit these actions.
- **MoveNodesInAndOut**: to take a node out before work on it and put it back, and to take out a machine that is
  terminated. Only in target groups with the tag of this cluster.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadTargets",
      "Effect": "Allow",
      "Action": [
        "elasticloadbalancing:DescribeTargetGroups",
        "elasticloadbalancing:DescribeTags",
        "elasticloadbalancing:DescribeTargetHealth"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MoveNodesInAndOut",
      "Effect": "Allow",
      "Action": ["elasticloadbalancing:RegisterTargets", "elasticloadbalancing:DeregisterTargets"],
      "Resource": "arn:aws:elasticloadbalancing:REGION:ACCOUNT:targetgroup/*",
      "Condition": { "StringEquals": { "aws:ResourceTag/keephouse:cluster": "CLUSTER" } }
    }
  ]
}
```

### Replace, add and remove nodes

This comes on top of the policies above.

- **ReadWhatToCopy**: to learn the name and size of the root disk of the image for the new machine, and how a machine
  of a T type pays for its CPU bursts. AWS has no way to limit these actions.
- **ReadProtection**: to give the copy the same protection against termination and stopping as the old machine.
- **LaunchOnlyWithTheClusterTag**: to launch, but nothing that does not carry the tag of this cluster.
- **LaunchFrom**: what a launch uses besides. The subnet and the security group are named, so that a new machine cannot
  end up in another network.
- **TagWhileLaunching**: to set tags in the launch itself. It does not allow tagging anything later.
- **WriteOnlyOperationTags**: to mark a node as joining or retiring, which is how an interrupted run is found again.
- **LabelNewDisks**: to write `keephouse:disk` on the new disks. AWS gives all disks of one launch the same tags, so
  what each one holds can only be said afterwards.
- **StopAndMoveDisks**: to stop the old machine and move its data disk to the new one, inside this cluster only.
- **KeepDisksAndUnprotect**: to stop AWS from deleting a moved disk together with its machine, and to turn termination
  and stop protection off right before `kh` terminates a node. See below for what else this allows.
- **TerminateClusterNodes**: to destroy a node, but only of this cluster.
- **PassOnlyTheNodeRole**: to give a new machine the role that the nodes have, and no other.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadWhatToCopy",
      "Effect": "Allow",
      "Action": ["ec2:DescribeImages", "ec2:DescribeInstanceCreditSpecifications"],
      "Resource": "*"
    },
    {
      "Sid": "ReadProtection",
      "Effect": "Allow",
      "Action": "ec2:DescribeInstanceAttribute",
      "Resource": "arn:aws:ec2:REGION:ACCOUNT:instance/*",
      "Condition": { "StringEquals": { "aws:ResourceTag/keephouse:cluster": "CLUSTER" } }
    },
    {
      "Sid": "LaunchOnlyWithTheClusterTag",
      "Effect": "Allow",
      "Action": "ec2:RunInstances",
      "Resource": [
        "arn:aws:ec2:REGION:ACCOUNT:instance/*",
        "arn:aws:ec2:REGION:ACCOUNT:volume/*",
        "arn:aws:ec2:REGION:ACCOUNT:network-interface/*"
      ],
      "Condition": { "StringEquals": { "aws:RequestTag/keephouse:cluster": "CLUSTER" } }
    },
    {
      "Sid": "LaunchFrom",
      "Effect": "Allow",
      "Action": "ec2:RunInstances",
      "Resource": [
        "arn:aws:ec2:REGION::image/*",
        "arn:aws:ec2:REGION::snapshot/*",
        "arn:aws:ec2:REGION:ACCOUNT:key-pair/*",
        "arn:aws:ec2:REGION:ACCOUNT:security-group/SG_ID",
        "arn:aws:ec2:REGION:ACCOUNT:subnet/SUBNET_ID"
      ]
    },
    {
      "Sid": "TagWhileLaunching",
      "Effect": "Allow",
      "Action": "ec2:CreateTags",
      "Resource": [
        "arn:aws:ec2:REGION:ACCOUNT:instance/*",
        "arn:aws:ec2:REGION:ACCOUNT:volume/*",
        "arn:aws:ec2:REGION:ACCOUNT:network-interface/*"
      ],
      "Condition": { "StringEquals": { "ec2:CreateAction": "RunInstances" } }
    },
    {
      "Sid": "WriteOnlyOperationTags",
      "Effect": "Allow",
      "Action": "ec2:CreateTags",
      "Resource": "arn:aws:ec2:REGION:ACCOUNT:instance/*",
      "Condition": {
        "StringEquals": { "aws:ResourceTag/keephouse:cluster": "CLUSTER" },
        "ForAllValues:StringLike": { "aws:TagKeys": "keephouse-op:*" },
        "Null": { "aws:TagKeys": "false" }
      }
    },
    {
      "Sid": "LabelNewDisks",
      "Effect": "Allow",
      "Action": "ec2:CreateTags",
      "Resource": "arn:aws:ec2:REGION:ACCOUNT:volume/*",
      "Condition": {
        "StringEquals": { "aws:ResourceTag/keephouse:cluster": "CLUSTER" },
        "ForAllValues:StringEquals": { "aws:TagKeys": "keephouse:disk" },
        "Null": { "aws:TagKeys": "false" }
      }
    },
    {
      "Sid": "StopAndMoveDisks",
      "Effect": "Allow",
      "Action": ["ec2:StopInstances", "ec2:DetachVolume", "ec2:AttachVolume"],
      "Resource": ["arn:aws:ec2:REGION:ACCOUNT:instance/*", "arn:aws:ec2:REGION:ACCOUNT:volume/*"],
      "Condition": { "StringEquals": { "aws:ResourceTag/keephouse:cluster": "CLUSTER" } }
    },
    {
      "Sid": "KeepDisksAndUnprotect",
      "Effect": "Allow",
      "Action": "ec2:ModifyInstanceAttribute",
      "Resource": ["arn:aws:ec2:REGION:ACCOUNT:instance/*", "arn:aws:ec2:REGION:ACCOUNT:volume/*"],
      "Condition": { "StringEquals": { "aws:ResourceTag/keephouse:cluster": "CLUSTER" } }
    },
    {
      "Sid": "TerminateClusterNodes",
      "Effect": "Allow",
      "Action": "ec2:TerminateInstances",
      "Resource": "arn:aws:ec2:REGION:ACCOUNT:instance/*",
      "Condition": { "StringEquals": { "aws:ResourceTag/keephouse:cluster": "CLUSTER" } }
    },
    {
      "Sid": "PassOnlyTheNodeRole",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::ACCOUNT:role/NODE_ROLE",
      "Condition": { "StringEquals": { "iam:PassedToService": "ec2.amazonaws.com" } }
    }
  ]
}
```

**`ec2:DeleteTags` is left out on purpose, and `kh` never calls it.** A request that names no tags deletes all of them,
the cluster tag included. A policy that allows only some tag names does not stop that: with no names in the request,
`ForAllValues` is true. If you add this permission for another tool, add `"Null": { "aws:TagKeys": "false" }` as well.

**Try this one first on a test cluster: `KeepDisksAndUnprotect`.** AWS's list of permissions names disks for this
action besides machines, and does not say when it checks them. The statement covers both, so all disks need the tag of
the cluster. If it is still refused, a disk that `kh` moves stays set to be deleted together with its new machine. `kh`
then stops with an error about the disk.

**`ec2:ModifyInstanceAttribute` can do more than `kh` does with it.** It can also change the user data and the security
groups of a node. The condition `ec2:Attribute` looks like the way to prevent that, but AWS documents it only for
single, plain attributes, and `DeleteOnTermination` of a disk is not one. The same person is root on the node anyway. If
you leave this statement out, turn off termination protection yourself before `kh` removes a node, and do not move disks
with `kh`: it stops with an error after it has attached the disk.

### Move host names

Add this if `dns_zone` is set in `kh.toml`.

- **FindTheZone**: to find the zone by its name. Leave this statement out if `dns_zone` is the id of the zone.
- **ReadNames**: to see where a name points, and to leave names alone that are more than one plain address.
- **PointNamesAtNodes**: to change addresses in this zone. It cannot delete a record or touch other types.
- **WaitForTheChange**: to wait until all DNS servers of the zone know the new address.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindTheZone",
      "Effect": "Allow",
      "Action": "route53:ListHostedZonesByName",
      "Resource": "*"
    },
    {
      "Sid": "ReadNames",
      "Effect": "Allow",
      "Action": ["route53:GetHostedZone", "route53:ListResourceRecordSets"],
      "Resource": "arn:aws:route53:::hostedzone/ZONE_ID"
    },
    {
      "Sid": "PointNamesAtNodes",
      "Effect": "Allow",
      "Action": "route53:ChangeResourceRecordSets",
      "Resource": "arn:aws:route53:::hostedzone/ZONE_ID",
      "Condition": {
        "ForAllValues:StringEquals": {
          "route53:ChangeResourceRecordSetsRecordTypes": "A",
          "route53:ChangeResourceRecordSetsActions": "UPSERT"
        },
        "Null": {
          "route53:ChangeResourceRecordSetsRecordTypes": "false",
          "route53:ChangeResourceRecordSetsActions": "false"
        }
      }
    },
    {
      "Sid": "WaitForTheChange",
      "Effect": "Allow",
      "Action": "route53:GetChange",
      "Resource": "arn:aws:route53:::change/*"
    }
  ]
}
```

### Read the ClickHouse password

Add the first or the second statement, depending on where the password is. Give the full name in place of `*` if you
can.

- **ReadTheParameter**: for a password in Parameter Store. It has to be a `SecureString`.
- **ReadTheSecret**: for a password in Secrets Manager. AWS adds six characters to the name in the ARN.
- **DecryptThePassword**: only if you chose a KMS key of your own for it. The condition allows the key to be used
  through these two services and nowhere else.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadTheParameter",
      "Effect": "Allow",
      "Action": "ssm:GetParameter",
      "Resource": "arn:aws:ssm:REGION:ACCOUNT:parameter/clickhouse/CLUSTER/*"
    },
    {
      "Sid": "ReadTheSecret",
      "Effect": "Allow",
      "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:REGION:ACCOUNT:secret:clickhouse/CLUSTER/*"
    },
    {
      "Sid": "DecryptThePassword",
      "Effect": "Allow",
      "Action": "kms:Decrypt",
      "Resource": "arn:aws:kms:REGION:ACCOUNT:key/KEY_ID",
      "Condition": {
        "StringEquals": { "kms:ViaService": ["ssm.REGION.amazonaws.com", "secretsmanager.REGION.amazonaws.com"] }
      }
    }
  ]
}
```

### If the disks use a KMS key of your own

Launching a machine and attaching a disk then need the key as well. The key's own policy must allow this too.

- **UseTheDiskKey**: EC2 uses the key in the name of whoever launches the machine.
- **LetEc2UseTheDiskKey**: to let EC2 go on using the key while the machine runs, and only for AWS resources.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "UseTheDiskKey",
      "Effect": "Allow",
      "Action": [
        "kms:Decrypt",
        "kms:DescribeKey",
        "kms:GenerateDataKeyWithoutPlaintext",
        "kms:ReEncryptFrom",
        "kms:ReEncryptTo"
      ],
      "Resource": "arn:aws:kms:REGION:ACCOUNT:key/KEY_ID"
    },
    {
      "Sid": "LetEc2UseTheDiskKey",
      "Effect": "Allow",
      "Action": "kms:CreateGrant",
      "Resource": "arn:aws:kms:REGION:ACCOUNT:key/KEY_ID",
      "Condition": { "Bool": { "kms:GrantIsForAWSResource": "true" } }
    }
  ]
}
```

## For the nodes

The role of the nodes needs what the SSM agent needs, and it has to read the two secrets that the servers of a cluster
share. It needs nothing else for `kh`.

- **TakeCommands**: to register with SSM, fetch commands, and report results. The agent may log errors about other
  features of SSM that it is not allowed to use.
- **ReadTheClusterSecrets**: a new node reads them itself while it is set up. Put in the two names from `new_nodes` in
  `kh.toml`. Without this, `kh node add` and `kh node replace` cannot finish: the new machine stops with "the cluster
  secrets could not be read", before it touches a data disk. Do not allow a whole folder in which the password of an
  administrator is, too.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TakeCommands",
      "Effect": "Allow",
      "Action": [
        "ssm:UpdateInstanceInformation",
        "ssmmessages:CreateControlChannel",
        "ssmmessages:CreateDataChannel",
        "ssmmessages:OpenControlChannel",
        "ssmmessages:OpenDataChannel",
        "ec2messages:AcknowledgeMessage",
        "ec2messages:DeleteMessage",
        "ec2messages:FailMessage",
        "ec2messages:GetEndpoint",
        "ec2messages:GetMessages",
        "ec2messages:SendReply"
      ],
      "Resource": "*"
    },
    {
      "Sid": "ReadTheClusterSecrets",
      "Effect": "Allow",
      "Action": "ssm:GetParameters",
      "Resource": [
        "arn:aws:ssm:REGION:ACCOUNT:parameter/clickhouse/CLUSTER/interserver-password",
        "arn:aws:ssm:REGION:ACCOUNT:parameter/clickhouse/CLUSTER/cluster-secret"
      ]
    }
  ]
}
```

Add one of these, or both, when they apply:

- **ReadThemFromSecretsManager**: for secrets in Secrets Manager. Their names in `kh.toml` begin with
  `/aws/reference/secretsmanager/`. The node still asks SSM for them, so put these names into `ReadTheClusterSecrets`:
  `parameter/aws/reference/secretsmanager/NAME`. AWS adds a hyphen and six characters to the name in the ARN of the
  secret itself.
- **DecryptTheClusterSecrets**: only if you chose a KMS key of your own for them.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadThemFromSecretsManager",
      "Effect": "Allow",
      "Action": "secretsmanager:GetSecretValue",
      "Resource": [
        "arn:aws:secretsmanager:REGION:ACCOUNT:secret:clickhouse/CLUSTER/interserver-password-??????",
        "arn:aws:secretsmanager:REGION:ACCOUNT:secret:clickhouse/CLUSTER/cluster-secret-??????"
      ]
    },
    {
      "Sid": "DecryptTheClusterSecrets",
      "Effect": "Allow",
      "Action": "kms:Decrypt",
      "Resource": "arn:aws:kms:REGION:ACCOUNT:key/KEY_ID",
      "Condition": {
        "StringEquals": { "kms:ViaService": ["ssm.REGION.amazonaws.com", "secretsmanager.REGION.amazonaws.com"] }
      }
    }
  ]
}
```

Most people attach AWS's managed policy `AmazonSSMManagedInstanceCore` in place of the first policy. It works too, but
it also allows reading every parameter in the account, for every program on the node that can use its role. It does not
cover the second policy. Encrypt parameters that a node must not read with a KMS key that the node's role cannot use.
The key that AWS uses by default does not help, because everyone in the account may use it through SSM.

A file that `kh` writes to a node, such as a user's password, does not pass through Parameter Store or S3, so the node
needs no permission for it. Its contents are encrypted for that one node before they are sent. The command history of
SSM keeps only the encrypted form.

## Backups

The nodes write backups to S3 themselves. [backups.md](backups.md#the-bucket) has the policy for their role.
