# Backups

`kh backup` uses ClickHouse's own `BACKUP` and `RESTORE`. One server of each shard writes straight into an S3 bucket
with the role of its machine. Nothing is installed on the servers, no key is stored anywhere, and plain ClickHouse can
restore the result without `kh`.

It was tested in containers against an S3-compatible store, with some tens of megabytes. It has not run against AWS S3,
and nobody knows yet how long it takes for terabytes.

```console
$ kh backup create --location s3://my-bucket/clickhouse
$ kh backup create --incremental
$ kh backup list
$ kh backup verify 20261224T014327Z-full
$ kh backup restore 20261224T014327Z-full --plan
$ kh backup prune --keep 7
```

Without `--location`, `kh` takes the address `backups` from `kh.toml`.

## What is in a backup

The name of a backup is a moment. Every write that the cluster had acknowledged by then is in it, except for what its
notes name. Later writes may be in it or not, and not at the same moment for every table and shard: ClickHouse cannot
stop the clock for a cluster.

These are not in it:

- server settings, the files in `/etc`, and the data of Keeper
- rows of a table that is not replicated, when they are on another server than the one that makes the backup
- tables and parts that are detached
- users and rights that only another server of the shard has. `kh doctor` finds those
- rows of a `Buffer` table with no table behind it
- named collections, on servers before 26.11

The backup says so in its notes when it had to leave out rows or tables. `kh backup list` shows them. When `kh` ended in
the middle and a second run finished the backup, one general note stands for what the first run knew.

An incremental backup holds what the newest full one lacks, and cannot be restored without that one. It is never built
on another incremental one. `kh backup prune` keeps the full one for as long as a backup needs it, and counts only full
backups that have all their files.

## Restore

A restore needs a cluster with the same shards, by name. Its servers may run a newer version, but not an older one.

- `kh` refuses to restore into a table that has rows, unless you pass `--into-tables-with-rows`. Rows that are in both
  are there twice then.
- A restore that was cut off goes on when you run the same command again.
- A replicated table with a key in its own definition, such as a disk that is described in the `CREATE TABLE`, stops the
  restore on the second replica. `kh` then says how to go on.

A backup that nobody has restored is a hope. `kh backup verify` checks that every object is there and has the right size,
but reads no data. Restore into a spare cluster from time to time.

## The bucket

The role of the machines needs this. Your own role needs nothing on the bucket, because the servers do the work.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListBackups",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::BUCKET"
    },
    {
      "Sid": "ReadAndWriteBackups",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::BUCKET/PATH/*"
    }
  ]
}
```

- **Limit who can read it.** A backup holds password hashes, and every key that is part of a table, a dictionary or a
  named collection.
- **Do not let the bucket expire objects by their age.** An incremental backup needs older ones. Use `kh backup prune`.
- A rule that removes unfinished multipart uploads after some days is fine, and saves money.

## From cron or a workflow

A backup runs `SYSTEM FLUSH` statements and applies waiting updates first, so `kh` asks before it starts. Where nobody
can answer, pass `--yes`:

```console
$ kh backup create --yes
```

Run the same command again when it ends with 75. See [github-actions.md](github-actions.md) for the workflow around it.

## When clickhouse-backup is the better choice

[Altinity's clickhouse-backup](https://github.com/Altinity/clickhouse-backup) is older and does more. Use it when you

- keep backups somewhere other than S3 or a service that speaks its protocol, such as Azure, SFTP or FTP
- need the upload of a very large table to go on where it stopped. `kh` starts that shard again when its server dies
- want the server's configuration files in the backup
- run servers older than 26.3
- want a built-in schedule or a REST API
- need named collections, and run a version before 26.11
- already use it, and it works for you

The two formats are not compatible.
