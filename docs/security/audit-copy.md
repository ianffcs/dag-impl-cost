# Audit copies of the ledger and outbox

**Protection starts only when a checkpoint leaves the account that writes the
files.** The ledger and outbox belong to the account that also runs the agents.
A process in that account can rewrite a record, and it can also rewrite any
checkpoint stored where that account can change it. A checkpoint kept only in
this account protects nothing.

No destination is configured, and nothing is sent or scheduled by these
commands. The owner has to choose a destination and schedule the export.

## Commands

Write a checkpoint to standard output:

```sh
impl-dag audit-checkpoint --ledger <bet-ledger.jsonl> --outbox <outbox-dir>
```

Both options can be repeated. With neither, the command reads the configured
ledger (`IMPL_DAG_LEDGER` or its default) and, when `OBS_OUTBOX_DIR` is set, that
outbox. Outboxes in run directories (`<out-dir>/.observability`) must be named.

Fetch a stored checkpoint and compare the files with it:

```sh
impl-dag audit-verify --checkpoint <checkpoint.json>
```

| Exit | Meaning |
|------|---------|
| 0 | Every line in the checkpoint is unchanged. New lines at the end are accepted. |
| 1 | At least one file is `changed`, `truncated` or `missing`. |
| 2 | The command could not run, for example because the checkpoint is invalid. |

`line` is the first position that differs. An edited, removed, inserted or
reordered line all appear as `changed` from that position; later differences in
the same file are not listed. `truncated` means that the file ends before that
line.

## What a checkpoint contains

The time, and for each file its kind, absolute path, line count, final running
hash and the running hash after each line. Record contents are never included.
Each hash is the SHA-256 of the previous hash followed by the line, so it depends
on every line before it. The size is about 67 bytes per line.

Someone who can guess a whole line exactly can confirm the guess from its hash,
and paths can name users or projects. Choose who may read the copies accordingly.

## Limits

- Changes made before the first exported checkpoint, or between a record being
  written and the next export, are not detected. The export interval is the
  window in which a record can be changed unnoticed.
- A checkpoint shows that a line changed, not what it said. Restoring it needs a
  copy of the file itself.
- A process in the account can stop the export or send a checkpoint of a file it
  has already changed. Keep every checkpoint, verify against the older ones too,
  and treat a missing export as an alert.
- Run the verification from an account and a program copy that the agents cannot
  change. The same process could otherwise alter the result.
- An unfinished last line, left by a crash, is not covered; the command warns
  about it.
- Files are compared as UTF-8 text. Invalid bytes all read as U+FFFD, so swapping
  one for another is not detected.
- Run manifests are rewritten during normal work, so they are not covered.

## Pulling from another host

`scripts/audit-pull.sh STORE` runs on the receiving host. It reads
`STORE/sources` (`NAME REMOTE-PATH SSH-ARGUMENTS...` per line), copies each file
over SSH and checks that the earlier copy is still its exact beginning. It does
not trust any program on the writing host. It exits 1 and keeps the last good
copy when earlier content changed or the file is gone, and exits 3 when a host is
unreachable. Unlike a checkpoint, the store holds the full file content, so keep
it private. After an intended change, remove `NAME.copy` to start a new baseline.

The store must belong to an account that the writing hosts cannot log in to. If
they can log in to the receiving user, use a root-owned store and run the script
as root.

## Destinations to choose from

The destination must let this account add a checkpoint but not change or delete
an earlier one.

| Destination | What it costs | What to watch |
|-------------|---------------|---------------|
| Object storage with a retention lock (for example S3 Object Lock in compliance mode) | A provider account and storage fees; objects cannot be removed before retention ends | Use credentials that can only add objects. Without the lock, or with the right to bypass it, copies can be deleted. |
| Another host that pulls the checkpoint over SSH | A second machine to run and patch | The other host must start the transfer, and this account must have no login there. |
| Append-only file owned by another account on this host (for example the FreeBSD `sappnd` flag) | No fees; needs root to set up and rotate | Root, or loss of this host, defeats it. The flag resists root only at a raised `securelevel`. |
| Git remote that rejects force pushes and branch deletion | Little if a server already exists; history grows with every export | This account must not administer the server or its branch rules. |
| Write-once or offline media | Media and regular manual work | Long intervals leave a long unprotected window. |
