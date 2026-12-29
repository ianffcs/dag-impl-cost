# Approval authority

Status: design note. The digest requirement below is implemented; the recommendation is not.

## What the digest requirement does

`run`, and `validate` with `--routing`, accept `OUT_DIR/dag-review.json` only when it names the SHA-256 digest of the current DAG and routing. Adaptive revisions under `OUT_DIR/.adaptive` were already bound the same way. This stops:

- an approval that never said what it approved;
- an approval left over from an earlier DAG or routing.

**It does not stop a hostile agent running in the operator's account.** The digest is unkeyed: anyone who can read the two files can compute it with `impl-dag adaptive digest`. Agents run in that account, and `OUT_DIR` is writable by it, so an agent can change the DAG, compute the new digest and write a matching approval. The YOLO authorization and per-node approval digests are unkeyed too. An agent in that account can also edit the runner itself, or its environment, and skip the check.

## Where approvals must live

For an approval to be evidence against an agent, it must be stored where no agent can write, and be checked by code that no agent can change. Today neither holds: approvals live in `OUT_DIR`, next to agent output.

## Options

| | A. Separate account and path | B. Signature with a key agents cannot read |
|---|---|---|
| How | Agents run in their own unprivileged account. Approvals are stored outside `OUT_DIR` in a directory owned by the operator, for example `~/.local/state/impl-dag/approvals/`, mode 0700. | The operator signs the digest. The runner verifies the signature against a pinned public key. |
| Forged approval | Stopped by file permissions. | Stopped while the key stays unreadable. A key file in the shared account is readable, so this needs a hardware key with a touch per approval, or another account. |
| Agent edits the runner or the pinned public key | Stopped when the checkout and configuration are not writable by the agent account. | Not stopped in a shared account. |
| Approval copied to another host | Needs a trusted copy. | Can be verified anywhere. |
| Cost | Account setup on every Linux, macOS and FreeBSD host; a controlled way to start agents as that account; group access to the worktree and `OUT_DIR`; separate model credentials for the agent account. | Signing and verification code, key enrolment, rotation and revocation, and a touch or passphrase for every approval, which blocks unattended runs. |

## Recommendation

Choose A. It is the only option of the two that also protects the runner that performs the check, and B needs a separate account or hardware to be meaningful anyway. B can be added later if approvals must travel between hosts.

The main cost of A is operational: every host needs the extra account, and starting an agent has to cross accounts without handing agents a way back. The runner change is smaller: read approvals from the operator's directory, keyed by digest, and start stages through the account switch.

Until A exists, treat an approval as a record of operator intent, not as proof that an agent did not write it.
