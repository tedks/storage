# Refresh the current Storage folder from Nautilus

This ExecPlan follows `.planning/PLANS.md`.

## Purpose / Big Picture

A person browsing Storage can deliberately bypass the directory freshness window in the current Nautilus tab. The current view re-enumerates after Storage publishes new server metadata. A subsequent open can revalidate a cached file whose member copy changed even if the file freshness window has much longer to run.

## Progress

- [x] (2026-12-02 18:00Z) Ran the initial Nautilus 46.4 tracer in a private Xvfb and D-Bus session.
- [x] (2026-12-02 18:14Z) Implemented the bounded directory request and lazy cached-child revalidation.
- [x] (2026-12-02 18:17Z) Proved deliberate Ctrl+R gestures and the resulting rows on isolated Nautilus 46.4 and 50.2.2.
- [x] (2026-12-02 18:20Z) Exercised partial refresh, retained rows and gesture expiry with F5 in native Nautilus.
- [x] (2026-12-02 18:26Z) Published PR #210 and received a full gate receipt for its first implementation commit.
- [x] (2026-12-02 18:31Z) Reproduced and corrected the first review findings. The PR records review and gate results for each pushed revision.

## Surprises & Discoveries

The private Nautilus window exported the parameterless `reload` action under `org.gtk.Actions`. Ctrl+R re-enumerated the folder. Rapid gestures can overlap, so enumeration traces cannot count gestures.
Nautilus 50 moved the action into its tab's GTK action group. The bridge observes the documented GTK registration call and then listens to the same GAction activation signal.

## Decision Log

On December 2, Codex chose to test observation of the window's GTK action via its GObject activation signal. This lets tab loads, monitor events, and ordinary filesystem reads proceed independently of intentional Reload. The desktop must expose the active tab and its location before the adapter can count gestures.

## Outcomes & Retrospective

The isolated desktop tests showed the changed rows in the same view and read the replacement bytes on the next open under both day-long windows. The focused control test confirms a partial observation retains failed-member names and attributes and that an all-member outage preserves the previous snapshot.
Review reproduced in-flight child stats and warm-file checks outrunning the scan's observation time. The fix fences both at publication and keeps the observation time for freshness. Ordinary partial retries also keep the offline member's previously visible attributes.
The second review reproduced an overlapping checksum-verification scan publishing older attributes. That scan can still schedule its hashes, while the explicit refresh fences overlapping listing publications. The regression controls both completion orders.

## Context and Orientation

`desktop/nautilus_additions.c` is an opt-in native desktop bridge. It already identifies its mount and the owner-only cache socket. `storage/streaming.py` dispatches commands for that socket, while `storage/namespace.py` owns directory snapshots and member listing workers. `storage/fs.py` revalidates clean cached content when a file is opened.

## Plan of Work

Observe intentional Reload on the active Nautilus tab. On the third activation within five seconds, ask Storage to rescan the virtual directory on the existing socket. Run the scan with the bounded background listing machinery and keep serving the old view until publication. Use the completed result to replay the ordinary Nautilus action with counting suppressed, provided the view is still current.

Publish immediate child names and listing attributes using existing union rules, retaining the contribution of a failed member. Keep the contents of local cache files intact during refresh. A successful explicit listing advances the revalidation deadline for direct children, so the next open uses the existing clean-file checks.

## Concrete Steps

From the worktree run the focused control and revalidation targets.

    nix develop --command bazel test //tests:storage_test_cli_control //tests:storage_test_fs_namespace_integration //tests:storage_test_fs_revalidate --test_output=errors

Build `//desktop:nautilus_bridge` inside the development shell and run the `//desktop/acceptance:refresh_rows` test with the paths to the bridge and Xvfb in `--test_arg=--library=...` and `--test_arg=--xvfb=...`. The test uses temporary members, a private home and D-Bus, and Xvfb. Run `scripts/run-gates.sh` against the clean final commit under the shared gate lock.

## Validation and Acceptance

Under a day-long freshness window, ordinary loads and two gestures leave the member listing unchanged. The third deliberate gesture in the same tab displays an addition, a confirmed removal, and changed metadata in that tab. A newly opened warm file returns the changed bytes after refresh. A failed member leaves its prior contribution and cached bytes available. Cold explicit scans, unrelated directories and dirty files have focused coverage.

## Idempotence and Recovery

Same-directory requests share one active scan. A lost desktop response can be retried without changing mount settings. Use only disposable mounts and data in validation.

## Artifacts and Notes

This branch targets `deploy/host-desktop-20261123`. Integration and deployment belong to the CTO.

## Interfaces and Dependencies

Extend the existing owner socket with a directory-scoped start/status command. Load the adapter into the opted-in Nautilus invocation using the existing bridge launcher.

2026-12-02: Added the initial tracer observations and implementation plan.
2026-12-02: Recorded the Nautilus 50 tab action and isolated acceptance results.
2026-12-02: Recorded publication fencing and continued retention across partial retries.
