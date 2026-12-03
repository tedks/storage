# Shared SSH transports for Storage members

The goal is to reuse one authenticated connection across compatible member roots while preserving each root’s namespace, health, cache identity and replication policy. The mount owns connection lifetime and admission. The adapters own root and filesystem semantics. Existing profiles select the default transport and retain their credential policy.

## Boundary and owner

A mount with three roots reached through the same SSH login should authenticate once and keep one TCP connection during normal service. Each root still appears as a separate Storage member. Two roots can have the same relative filename and unrelated contents, free space, permissions and availability. A host can serve a healthy filesystem alongside an inaccessible one. Transport loss affects all users of that transport.

The mount constructs the host registry from existing member configuration. Existing profile syntax, member ordering, replication identities and persisted cache metadata remain compatible. Host identity and connection lifetime belong to the transport layer. Each filesystem adapter owns path translation, its root probe, and the result of each filesystem operation. Scheduling consumes the host's actual channel budget once. See the [host transport contract](../../contracts/host-filesystems.md).

```mermaid
flowchart LR
  A[Filesystem A] -->|lease| H[Authenticated SSH host]
  B[Filesystem B] -->|lease| H
  W[Watcher and rsync] -->|session channel| H
  H -->|one connection per compatible identity| S[sshd]
```

The first milestone shares the SFTP and metadata transport used by SSH and rsync filesystem adapters. The second milestone offers a mount-wide OpenSSH opt-in (`ssh_transport = "openssh"`) for mounts that need one connection for SFTP, watching and rsync together. The mixed-protocol transport is experimental until this surface is implemented and verified. In this mode OpenSSH owns the host identity, authentication and routing for every channel. A failed session must not silently fall back to another TCP connection. Preserve the existing choice of credentials and route for profiles that use the default transport. Measure the connection count at the server for each stage. The Paramiko baseline uses a separate OpenSSH master for subprocesses when legacy multiplexing is enabled. A startup capability probe and a post-fork serving connection may occur in succession. A pre-fork SSH client must never be used by the child.

## Release evidence

For each milestone, put three roots behind one synthetic SSH identity, give
each a distinct sentinel, and start reads concurrently. Count authenticated
connections on the server while channels are active. Take one root offline,
close a member with a sibling in flight, and repeat after transport recovery.

For each transport being qualified, read another root while bulk requests are
queued and while a transfer moves bytes. Run the active-transfer case under
matched fixture and network conditions against separate per-member
connections. Declare a foreground latency allowance before the run, compare
the observed distributions, and stop that transport's rollout if it exceeds
the allowance.

For the owned OpenSSH opt-in, verify that a failed mux-only attachment cannot
open a replacement connection. Exercise SFTP, watcher and rsync traffic
concurrently on the owned transport.

| Traffic during the server-side count | Expected steady-state connections |
| --- | --- |
| Default transport, shared SFTP for three compatible roots | 1 |
| Same roots with watcher and rsync on one separate OpenSSH master | 2 |
| OpenSSH opt-in with mixed SFTP, watcher and rsync | 1 |
| OpenSSH mixed case with a second active identity | 2 |

Report startup probes and transient reconnect connections separately. Stop if grouping weakens host verification, mixes credentials, or lets one root's path or availability leak into another.
