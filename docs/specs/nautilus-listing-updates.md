# Live updates in native Nautilus listings

The goal is to show the committed directory view in the same opted-in Nautilus window on a native `file://` path. The mount owns the published revision and its visibility. The desktop adapter owns exact-directory interest, lifecycle and delivery through GIO.

## Boundary and owner

With progressive listings enabled, a cold directory can return as soon as one member answers. A slower member may subsequently contribute a new child. Someone already looking at that directory should see the row appear, with the same `file://` location and without refreshing, navigating or switching focus. On a threaded FUSE mount, a pending listing in another tab must allow updates here to proceed.

Stock Nautilus 46.4 on the tested Linux stack received no GIO event from FUSE entry invalidation alone. A private process-scoped adapter emitted a `CREATED` event on the directory's own GIO monitor and the new row appeared. This is the starting point for an opt-in adapter. The first implementation targets additions from progressive listings. Ordinary filesystem writes keep their normal kernel notification path. See the [original capability experiment](../desktop-listing-delivery-probe.md) and [desktop additions contract](../../contracts/desktop-progressive-additions.md).

```mermaid
flowchart LR
  P[Progressive listing] -->|committed additions| F[Mount change feed]
  F -->|owner-private bounded query| D[Opt-in desktop adapter]
  D -->|event on original monitor context| N[Nautilus directory view]
```

## Native acceptance

Use a private D-Bus session bus, temporary home and XDG directories, and an isolated display or compositor. Check that the Nautilus window belongs to the fixture process on its own bus before interacting with it. Load the opt-in adapter only in that process and subscribe the exact synthetic directory monitor. Use the window's AT-SPI rows or a documented equivalent view-level probe. Release the held member only after the first row appears and a lookup of the held child reports `ENOENT`. Within five seconds of release, the same view should render the second row. In the disabled control, the row stays absent for the same interval, then appears after manual refresh. Keep an unrelated directory open to detect misdelivery. In a separate threaded-mode run, hold a member listing in another tab while the first view receives its new row, and verify that the held listing is still pending. Capture aggregate pass/fail evidence. A client harness proves the part of the chain it actually exercises. The visible-row check in Nautilus is the acceptance test for the desktop claim.

## Before general rollout

Cover the initial enumeration/subscription race, directory navigation, multiple windows, bounded overflow, disconnect and remount, and late callbacks during shutdown. Provide an explicit installation and removal path for tested Nautilus/GIO versions. Measure idle and busy overhead. Extend separately to removals, attribute changes and replacement using the [desktop changes contract](../../contracts/desktop-listing-changes.md). A partial member listing alone cannot establish deletion. Stop if delivery requires a fake filesystem mutation, an untargeted window reload, inspection of real filenames or logs, or changes to user data.
