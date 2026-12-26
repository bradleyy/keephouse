#!/usr/bin/env bash
# Every line of the disk decision, against the real data-volume script with real blkid, wipefs, mkfs,
# e2fsck, mount and mdadm. The disks are sparse files; only lsblk is faked. After every refusal the
# disk must be the same, byte for byte.
#
# Usage: disk-cases.sh [part of a case name]
set -uo pipefail
ONLY=${1:-}
SCRIPT=/usr/local/lib/keephouse/data-volume
MOUNT=/var/lib/clickhouse STATE=/var/lib/keephouse REPORT=/run/keephouse/data-volume
EBS='Amazon Elastic Block Store' LOCAL='Amazon EC2 NVMe Instance Storage'
ME=i-0123456789abcdef0
passed=0 failed=0 skip=no
# On EC2 a container sees the id of the machine below it here, and that would count as its own.
tag=/sys/devices/virtual/dmi/id/board_asset_tag
[[ ! -e $tag ]] || mount --bind /dev/null $tag

case_() { # name kind [disk id] [local disks]
  mountpoint -q $MOUNT && umount $MOUNT
  mdadm --stop /dev/md/keephouse >/dev/null 2>&1
  rm -rf /disks $STATE /run/keephouse $MOUNT /test/disks
  mkdir -p /disks /etc/keephouse $STATE $MOUNT /var/lib/cloud/data
  echo $ME >/var/lib/cloud/data/instance-id
  # The root disk is always there, and it is an EBS volume too.
  truncate -s 8G /disks/nvme0n1
  printf '%s\n' "/disks/nvme0n1|disk||$EBS|vol0root|8589934592|" '/disks/nvme0n1p1|part|/disks/nvme0n1|||8588869120|/' >/test/disks
  name=$1
  printf 'KEEPHOUSE_%s\n' "CLUSTER='prod'" "SHARD='1'" "REPLICA='ch1'" "DISK=$2" "DISK_ID=${3:-}" "LOCAL_DISKS=${4:-0}" DISK_WAIT=0 >/etc/keephouse/node.env
  if [[ $name == *"$ONLY"* ]]; then skip=no; else skip=yes; fi
}
disk() { # name model serial [size] [mounted at]
  truncate -s "${4:-20G}" "/disks/$1"
  echo "/disks/$1|disk||$2|$3|$(stat -c %s "/disks/$1")|${5:-}" >>/test/disks
}
permit() { printf 'machine=%s\ndisk=%s\n' "${2:-$ME}" "$1" >$STATE/format-permit; }
begun() { printf 'machine=%s\ndisk=%s\n' "${2:-$ME}" "$1" >$STATE/format-begun; }
known() { printf 'machine=%s\ndisk=%s\n' "${2:-$ME}" "$1" >$STATE/data-volume.known; }
write_at() { # disk MiB text
  printf '%s' "$3" | dd of="/disks/$1" bs=1M seek="$2" conv=notrunc status=none
}
fill() { # disk command...: run a command inside the disk's filesystem
  local at
  at=$(mktemp -d)
  mount "/disks/$1" "$at" && (cd "$at" && eval "$2")
  umount "$at"
}
MARK='printf "cluster=prod\nshard=1\nreplica=ch1\n" >.keephouse-volume'
DATA='mkdir metadata store; echo precious >store/part; chown -R clickhouse: .'

# What a refusal must not change. Mounting a filesystem updates its own bookkeeping, so there the
# files count; everywhere else, every byte does. Holes in the sparse files are skipped.
fingerprint() {
  local disk type at
  at=$(mktemp -d)
  for disk in /disks/*; do
    type=$(blkid -p -s TYPE -o value "$disk" 2>/dev/null)
    if { [[ $type == ext4 ]] && mount -o ro,noload "$disk" "$at" 2>/dev/null; } || { [[ $type == xfs ]] && mount -o ro,norecovery "$disk" "$at" 2>/dev/null; }; then
      echo "$disk $(blkid -p -s UUID -o value "$disk") $(cd "$at" && find . ! -name lost+found -printf '%p %U ' -type f -exec sha256sum {} + | sort | sha256sum)"
      umount "$at"
    else
      echo "$disk $(python3 /test/hash-data.py "$disk")"
    fi
  done
}
run() {
  before=$(fingerprint)
  output=$(timeout 300 bash $SCRIPT 2>&1)
  code=$?
}
good() { passed=$((passed + 1)); printf 'ok    %-66s %s\n' "$name" "$(head -c 150 $REPORT)"; }
bad() { failed=$((failed + 1)); printf 'FAIL  %-66s %s\n%s\n' "$name" "$1" "$output"; }

refuses() { # code [text in the reason]
  if [[ $skip == yes ]]; then return; fi
  run
  if [[ $code != "$1" ]]; then bad "exit $code instead of $1"
  elif [[ $before != "$(fingerprint)" ]]; then bad 'THE DISK WAS CHANGED'
  elif mountpoint -q $MOUNT; then bad 'left mounted'
  elif [[ $(<$REPORT) != "refused ($1): "*"${2:-}"* ]]; then bad "the report says: $(<$REPORT)"
  elif [[ $1 != 11 && $(stat -c '%U %a' $MOUNT) != 'root 0' ]]; then bad 'ClickHouse could write to the root disk'
  else good; fi
}
mounts() { # file that must be there
  if [[ $skip == yes ]]; then return; fi
  run
  if [[ $code != 0 ]]; then bad "exit $code"
  elif [[ $output == *formatting* ]]; then bad 'IT WAS FORMATTED'
  elif ! mountpoint -q $MOUNT; then bad 'not mounted'
  elif [[ -n ${1:-} && ! -e $MOUNT/$1 ]]; then bad "$1 is gone"
  else ready; fi
}
formats() {
  if [[ $skip == yes ]]; then return; fi
  run
  if [[ $code != 0 ]]; then bad "exit $code"
  elif [[ $output != *formatting* ]]; then bad 'it was not formatted'
  elif [[ $(findmnt -n -o FSTYPE $MOUNT) != ext4 ]]; then bad 'no ext4 is mounted'
  else ready; fi
}
ready() { # what must be true after every success
  if [[ $(stat -c '%U %a' $MOUNT) != 'clickhouse 700' ]]; then bad "owner and mode are $(stat -c '%U %a' $MOUNT)"
  elif [[ $(<$MOUNT/.keephouse-volume) != $'cluster=prod\nshard=1\nreplica=ch1' ]]; then bad 'no marker'
  elif [[ -e $STATE/format-permit || -e $STATE/format-begun ]]; then bad 'the permit can be used again'
  elif [[ -d $MOUNT/metadata && -n $(find $MOUNT ! -user clickhouse ! -path $MOUNT/lost+found ! -path $MOUNT/.keephouse-volume -print -quit) ]]; then bad 'ClickHouse does not own its files'
  elif [[ $(<$REPORT) != 'ok: '* ]]; then bad "the report says: $(<$REPORT)"
  else good; fi
}

# The script writes a file and then calls sync for it. This sync kills the script when the file is the
# marker, or the new file that becomes the marker.
killed_at_marker() {
  if [[ $skip == yes ]]; then return; fi
  mkdir -p /test/deadly
  printf '%s\n' '#!/bin/bash' '[[ $1 != */.keephouse-volume* ]] || kill -KILL $PPID' 'exec /usr/bin/sync "$@"' >/test/deadly/sync
  chmod +x /test/deadly/sync
  output=$(PATH=/test/deadly:$PATH bash $SCRIPT 2>&1); code=$?
  if [[ $code != 137 ]]; then bad "it was not killed, but ended with $code"; skip=yes; fi
}

echo '--- a new network disk'
case_ 'new, blank, permitted' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; formats
case_ 'no permit yet' new; disk nvme1n1 "$EBS" vol0new; refuses 10 'not said yet'
case_ 'permit for another disk' new; disk nvme1n1 "$EBS" vol0new; permit vol-0other; refuses 10 'vol-0other is not attached'
case_ 'permit for another machine, from an image' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new i-0fff; refuses 10 'not said yet'
case_ 'permit, but the machine does not know who it is' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; rm /var/lib/cloud/data/instance-id; refuses 10
case_ 'two disks, the permit picks one' new; disk nvme1n1 "$EBS" vol0a; disk nvme2n1 "$EBS" vol0b; permit vol-0b; formats
if [[ $skip == no ]]; then name='...and the other one is untouched'; if [[ $(blkid -p /disks/nvme1n1; echo $?) == 2 ]]; then good; else bad 'changed'; fi; fi
case_ 'the root disk is named by mistake' new; permit vol-0root; refuses 10 'something else is using it'
case_ 'permitted disk is mounted elsewhere' new; disk nvme1n1 "$EBS" vol0new 4G /backup; permit vol-0new; refuses 10 'something else is using it'
case_ 'permitted serial, but not an EBS disk' new; disk nvme1n1 'QEMU HARDDISK' vol0new; permit vol-0new; refuses 10
case_ 'crash after mkfs: continue' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; mkfs.ext4 -q /disks/nvme1n1; mounts
case_ 'crash after the marker: continue' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$MARK"; mounts
case_ 'killed after mount: continue' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; begun vol-0new; mkfs.ext4 -q /disks/nvme1n1; mount /disks/nvme1n1 $MOUNT; mounts
case_ 'killed while it wrote the marker: continue' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; killed_at_marker; mounts
case_ 'killed while it wrote the marker of a moved disk: continue' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA"; killed_at_marker; mounts store/part
# Here a file that is written in place would stay empty.
case_ 'no room for the marker of a moved disk: continue when there is' existing vol-0old; disk nvme1n1 "$EBS" vol0old 64M; mkfs.ext4 -q -m 0 /disks/nvme1n1
if [[ $skip == no ]]; then
  fill nvme1n1 "$DATA; dd if=/dev/zero of=store/big bs=1k; chown clickhouse: store/big" 2>/dev/null
  run
  if [[ $code == 0 || $output != *'No space left'* ]]; then bad "it was not full, exit $code"; else truncate -s 0 "$MOUNT/store/big"; mounts store/part; fi
fi
case_ 'a "new" disk made from a snapshot' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA"; refuses 15 'should be new'
case_ 'a lost disk is not replaced by an empty one' new; disk nvme1n1 "$EBS" vol0new; known vol-0old; permit vol-0new; refuses 10 'this node had data on vol-0old'
case_ 'a permit for a disk that this node had already' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; permit vol-0new; refuses 13 'should have data'
case_ 'permit for a disk that was moved here' existing vol-0old; disk nvme1n1 "$EBS" vol0old; permit vol-0old; refuses 13 'should have data'

echo '--- a format that was cut off'
# The script writes down which disk it formats, then mkfs fills the disk, and the signature comes last.
cut_off() { # allocated MiB at which everything is killed; fails when mkfs was done before that
  if [[ $skip == yes ]]; then return; fi
  setsid bash $SCRIPT >/dev/null 2>&1 & run=$!
  until (($(stat -c %b /disks/nvme1n1) / 2048 >= $1)); do kill -0 $run 2>/dev/null || break; done
  kill -KILL -- -$run; wait $run 2>/dev/null
  ! blkid -p /disks/nvme1n1 >/dev/null
}
# On a busy machine mkfs can win. When it always does, the disk is mounted as it is, and "formats" says so.
for mib in 1 300 1030; do
  for _ in {1..10}; do case_ "killed after mkfs wrote $mib MiB" new; disk nvme1n1 "$EBS" vol0new 1T; permit vol-0new; cut_off $mib && break; done
  formats
done
for _ in {1..10}; do case_ 'the same on a local disk' local '' 1; disk nvme1n1 "$LOCAL" AWS1 1T; cut_off 300 && break; done
formats
case_ 'another disk was being formatted' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; begun vol-0other; write_at nvme1n1 3 x; refuses 12 'without a known signature'
case_ 'another machine was formatting it' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; begun vol-0new i-0fff; write_at nvme1n1 3 x; refuses 12 'without a known signature'
case_ 'it was being formatted, but kh takes the permit back' new; disk nvme1n1 "$EBS" vol0new; begun vol-0new; write_at nvme1n1 3 x; refuses 10 'not said yet'
case_ 'it was being formatted, and then got files' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; begun vol-0new; mkfs.xfs -q /disks/nvme1n1; fill nvme1n1 "$DATA"; refuses 15 'should be new'
case_ 'it was being formatted, and then got partitions' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; begun vol-0new; printf 'label: gpt\n' | sfdisk -q /disks/nvme1n1; refuses 12 'partition table'

echo '--- permitted, but not blank'
for what in ext4 xfs; do
  case_ "$what with other files" new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; mkfs.$what -q /disks/nvme1n1; fill nvme1n1 'echo x >invoices.csv'; refuses 15 'should be new'
done
case_ 'GPT without partitions' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; printf 'label: gpt\n' | sfdisk -q /disks/nvme1n1; refuses 12 'partition table'
case_ 'partitions' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; echo '/disks/nvme1n1p1|part|/disks/nvme1n1|||1|' >>/test/disks; refuses 12 'partitions'
case_ 'swap' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; mkswap /disks/nvme1n1 >/dev/null 2>&1; refuses 12 'swap'
case_ 'LUKS' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; printf 'LUKS\xba\xbe\x00\x01' | dd of=/disks/nvme1n1 conv=notrunc status=none; refuses 12
case_ 'LVM' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; printf 'LABELONE' | dd of=/disks/nvme1n1 bs=512 seek=1 conv=notrunc status=none; refuses 12
case_ 'two filesystems at once' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; mkfs.ext4 -q /disks/nvme1n1; truncate -s 20G /tmp/xfs; mkfs.xfs -q /tmp/xfs; dd if=/tmp/xfs of=/disks/nvme1n1 bs=512 count=1 conv=notrunc status=none; rm /tmp/xfs; refuses 12 'will not be formatted'
case_ 'one byte of data near the start' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; write_at nvme1n1 3 x; refuses 12 'without a known signature'
case_ 'one byte of data near the end' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; write_at nvme1n1 20474 x; refuses 12 'without a known signature'
case_ 'ext4, start wiped, 500 GB' new; disk nvme1n1 "$EBS" vol0new 500G; permit vol-0new; mkfs.ext4 -q /disks/nvme1n1; dd if=/dev/zero of=/disks/nvme1n1 bs=1M count=16 conv=notrunc status=none; refuses 12 'without a known signature'
case_ 'xfs, start wiped, 500 GB' new; disk nvme1n1 "$EBS" vol0new 500G; permit vol-0new; mkfs.xfs -q /disks/nvme1n1; dd if=/dev/zero of=/disks/nvme1n1 bs=1M count=16 conv=notrunc status=none; refuses 12 'without a known signature'
case_ 'only the first copy of a superblock is left' new; disk nvme1n1 "$EBS" vol0new 500G; permit vol-0new; write_at nvme1n1 128 x; refuses 12 'without a known signature'
case_ '1 GB of raw data in the middle of 100 GB' new; disk nvme1n1 "$EBS" vol0new 100G; permit vol-0new; dd if=/dev/urandom of=/disks/nvme1n1 bs=1M seek=20000 count=1000 conv=notrunc status=none; refuses 12 'without a known signature'
case_ 'the disk ends before it says it does' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; truncate -s 2G /disks/nvme1n1; refuses 12 'cannot be read'
case_ 'too small to be a data disk' new; disk nvme1n1 "$EBS" vol0new 19G; permit vol-0new; refuses 12 'only 19 GiB'

echo '--- a disk that must have data'
case_ 'reboot: our disk' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK"; mounts store/part
case_ 'reboot: our disk is full' new; disk nvme1n1 "$EBS" vol0new 64M; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK; head -c 100M /dev/zero >store/big; chown clickhouse: store/big" 2>/dev/null; mounts store/part
case_ 'reboot: the marker is right and is not written again' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK; chattr +i .keephouse-volume"; mounts store/part
case_ 'reboot: the marker is empty' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; : >.keephouse-volume"; refuses 15 'is empty'
if [[ $skip == no ]]; then fill nvme1n1 'rm .keephouse-volume'; name='...and when it is deleted, as the message says'; mounts store/part; fi
case_ 'moved disk with a link where the new marker is written' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; echo theirs >/test/theirs; ln -s /test/theirs .keephouse-volume.new"; mounts store/part
if [[ $skip == no ]]; then name='...and what the link names is not touched'; if [[ $(</test/theirs) == theirs ]]; then good; else bad 'changed'; fi; fi
case_ 'reboot: names swapped, a blank disk took ours' new; disk nvme1n1 "$EBS" vol0blank; disk nvme2n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme2n1; fill nvme2n1 "$DATA; $MARK"; mounts store/part
case_ 'reboot: our disk reads blank' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; refuses 13 'should have data'
case_ 'reboot: another blank disk instead of ours' new; disk nvme1n1 "$EBS" vol0other; known vol-0new; refuses 10 'vol-0new is not attached'
case_ 'reboot: somebody made a new filesystem on it' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; refuses 15 'it has none'
case_ 'reboot: damaged superblock' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK"; dd if=/dev/zero of=/disks/nvme1n1 bs=1M count=1 conv=notrunc status=none; refuses 12
case_ 'moved disk with ClickHouse data' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA"; mounts store/part
case_ 'moved disk, xfs' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.xfs -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK"; mounts store/part
case_ 'moved disk is blank' existing vol-0old; disk nvme1n1 "$EBS" vol0old; refuses 13 'should have data'
case_ 'moved disk has an empty filesystem' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; refuses 15 'it has none'
case_ 'moved disk of another replica' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; echo replica=ch2 >.keephouse-volume"; refuses 15 'another node: replica=ch2'
case_ 'moved disk not attached yet' existing vol-0old; disk nvme1n1 "$EBS" vol0blank; refuses 10 'vol-0old is not attached'
THEIRS="$DATA; ln -s /etc/passwd store/link; ln -s /nowhere store/dangling; chown -Rh 101:993 .; $MARK"
case_ 'moved disk with an empty marker' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; : >.keephouse-volume"; refuses 15 'is empty'
case_ 'moved disk of a machine with other user ids' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$THEIRS"; mounts store/part
if [[ $skip == no ]]; then name='...and what its links name is not touched'; if [[ $(stat -c %U /etc/passwd) == root ]]; then good; else bad 'changed'; chown root: /etc/passwd; fi; fi
case_ 'killed while the files got their new owner' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$THEIRS; chown clickhouse: store/part"; mount /disks/nvme1n1 $MOUNT; mounts store/part
case_ 'moved disk of another replica keeps its owner' existing vol-0old; disk nvme1n1 "$EBS" vol0old; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$THEIRS; echo replica=ch2 >.keephouse-volume"; refuses 15 'another node: replica=ch2'
case_ 'data belongs to another user id' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$THEIRS"; refuses 17 'user id 101'

echo '--- local disks'
case_ 'first boot' local '' 1; disk nvme1n1 "$LOCAL" AWS1; formats
case_ 'first boot from an image of another node' local '' 1; disk nvme1n1 "$LOCAL" AWS1; known AWS9 i-0fff; formats
case_ 'image of a finished node, new disk' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; echo i-0fff >$STATE/bootstrapped; refuses 11 'made from the node on i-0fff'
case_ 'image of a finished node, local disk' local '' 1; disk nvme1n1 "$LOCAL" AWS1; known AWS9 i-0fff; echo i-0fff >$STATE/bootstrapped; refuses 11 'made from the node on i-0fff'
case_ 'reboot of a finished node' local '' 1; disk nvme1n1 "$LOCAL" AWS1; known AWS1; echo $ME >$STATE/bootstrapped; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK"; mounts store/part
case_ 'first boot, not blank' local '' 1; disk nvme1n1 "$LOCAL" AWS1; write_at nvme1n1 5 x; refuses 12
case_ 'reboot' local '' 1; disk nvme1n1 "$LOCAL" AWS1; known AWS1; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK"; mounts store/part
case_ 'erased by a stop' local '' 1; disk nvme1n1 "$LOCAL" AWS2; known AWS1; refuses 13 'should have data'
case_ 'the machine does not know who it is' local '' 1; disk nvme1n1 "$LOCAL" AWS1; rm /var/lib/cloud/data/instance-id; refuses 11
case_ 'one of two disks is missing' local '' 2; disk nvme1n1 "$LOCAL" AWS1; refuses 10 'expected 2 free local disks, found 1'
case_ 'more disks than expected' local '' 1; disk nvme1n1 "$LOCAL" AWS1; disk nvme2n1 "$LOCAL" AWS2; refuses 10 'found 2'
case_ 'an EBS disk is not a local disk' local '' 1; disk nvme1n1 "$EBS" vol0a; refuses 10 'found 0'

echo '--- several local disks'
loops() { # mdadm wants block devices
  local n
  for n in 1 2; do ln -sf "$(losetup -f --show "/disks/file$n")" "/disks/nvme${n}n1"; done
}
two() {
  truncate -s 20G /disks/file1 /disks/file2
  loops
  printf '%s\n' "/disks/nvme1n1|disk||$LOCAL|AWS1|21474836480|" "/disks/nvme2n1|disk||$LOCAL|AWS2|21474836480|" '/dev/md/keephouse|raid0||||42914021376|' >>/test/disks
}
free_loops() { losetup -d "$(readlink /disks/nvme1n1)" "$(readlink /disks/nvme2n1)"; }
off() { umount $MOUNT; mdadm --stop /dev/md/keephouse >/dev/null 2>&1; }
if [[ -z $ONLY ]]; then
  case_ 'two blank disks become one' local '' 2; two; formats
  mkdir -p $MOUNT/metadata $MOUNT/store && echo precious >$MOUNT/store/part && chown -R clickhouse: $MOUNT
  off; name='reboot: the array is put together again'; mounts store/part
  umount $MOUNT; sed -i 's#raid0||#raid0|/disks/nvme1n1|#' /test/disks
  name='reboot: udev was faster'; mounts store/part
  sed -i 's#raid0|/disks/nvme1n1|#raid0||#' /test/disks
  off; mdadm --zero-superblock "$(readlink /disks/nvme2n1)"; name='one member lost its data'; refuses 12 'complete array'
  mdadm --zero-superblock "$(readlink /disks/nvme1n1)"; name='both members lost their data'; refuses 13
  free_loops
  case_ 'killed while the array was made' local '' 2; two; begun AWS1,AWS2
  mdadm --create /dev/md/keephouse --run --level=0 --chunk=512 --raid-devices=2 /disks/nvme1n1 /disks/nvme2n1 >/dev/null 2>&1
  mdadm --stop /dev/md/keephouse >/dev/null 2>&1; mdadm --zero-superblock "$(readlink /disks/nvme2n1)"; formats
  off
  free_loops
fi

echo '--- on the machine itself'
case_ 'files under the mount point, new disk' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new; mkdir $MOUNT/metadata; refuses 16 'found metadata'
case_ 'files under the mount point, old disk' new; disk nvme1n1 "$EBS" vol0new; known vol-0new; mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK"; mkdir $MOUNT/metadata; refuses 16 'found metadata'
case_ 'run again while mounted' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new
if [[ $skip == no ]]; then run; touch $MOUNT/still-here; mounts still-here; fi
case_ 'run again while mounted, and the marker is empty' new; disk nvme1n1 "$EBS" vol0new; permit vol-0new
if [[ $skip == no ]]; then
  run; : >$MOUNT/.keephouse-volume; run
  if [[ $code == 15 && $(<$REPORT) == *"on $MOUNT is empty"* ]] && mountpoint -q $MOUNT; then good; else bad "exit $code: $(<$REPORT)"; fi
fi
case_ 'another disk is mounted there and in use' new; disk nvme1n1 "$EBS" vol0new; known vol-0new
if [[ $skip == no ]]; then
  truncate -s 1G /disks/other; mkfs.ext4 -q /disks/other; mount /disks/other $MOUNT; exec 7>$MOUNT/open
  run; exec 7>&-
  if [[ $code == 15 && $(<$REPORT) == *'in use'* ]]; then good; else bad "exit $code: $(<$REPORT)"; fi
  umount $MOUNT
fi
case_ 'our disk is mounted in another namespace' new; disk nvme1n1 "$EBS" vol0new; known vol-0new
if [[ $skip == no ]]; then
  # A block device, because only those can be in use.
  mkfs.ext4 -q /disks/nvme1n1; fill nvme1n1 "$DATA; $MARK"; mv /disks/nvme1n1 /disks/file; ln -s "$(losetup -f --show /disks/file)" /disks/nvme1n1
  unshare -m sh -c "mount /disks/nvme1n1 /mnt; touch /disks/ready; sleep 60" & other=$!
  until [[ -e /disks/ready ]]; do sleep 0.1; done
  run
  if [[ $code == 14 && $(<$REPORT) == *'using it'* ]] && ! mountpoint -q $MOUNT; then good; else bad "exit $code: $(<$REPORT)"; fi
  pkill -P $other; wait $other 2>/dev/null; losetup -d "$(readlink /disks/nvme1n1)"
fi
case_ 'a filesystem that fsck cannot repair alone' new; disk nvme1n1 "$EBS" vol0new; known vol-0new
if [[ $skip == no ]]; then
  mkfs.ext4 -q /disks/nvme1n1; debugfs -w -R 'clri <2>' /disks/nvme1n1 >/dev/null 2>&1; debugfs -w -R 'ssv state 2' /disks/nvme1n1 >/dev/null 2>&1
  run
  if [[ $code == 14 && $(<$REPORT) == *damaged* ]] && ! mountpoint -q $MOUNT; then good; else bad "exit $code"; fi
fi

mountpoint -q $MOUNT && umount $MOUNT
echo
echo "passed $passed, failed $failed"
((failed == 0 && passed > 0))
