# Changelog

## v0.2.1

Tests and CI only; the library is the same as v0.2.0.

- `TestNewOnThisKernel` accepts a working ring on kernels before 5.11:
  `New` checks for the feature it needs, and long-term kernels such as
  5.10 have it backported.
- CI checks macOS, Windows and FreeBSD from Linux, by vetting the code and
  compiling the tests, instead of on a macOS runner.

### Why CI failed before

Two reasons, and neither was a bug in the library.

1. **The macOS job ran out of time waiting.** GitHub often had no free
   macOS runner, so the job sat in the queue until the 15-minute job limit
   cancelled it. Those checks now run on Linux, which never waits.
2. **One test was wrong.** On Linux 5.10 the test expected `New` to
   refuse the kernel as too old. That kernel's later updates added the
   io_uring feature `New` needs, so `New` rightly gave a working ring and
   the test failed. The test was fixed.

## v0.2.0

- In-flight sends are tracked by the ring's own slot, not by the caller's
  tag: two sends with one tag no longer unpin each other's buffer.
- `Send` returns `ErrFull` once as many sends as the completion queue holds
  are unreaped.
- Setup flags are tried newest first, with fallbacks: `NO_SQARRAY` (6.6),
  `SUBMIT_ALL` (5.18), `CLAMP`.
- `Submit` with nothing to wait for makes a plain submit call.
- Registered sockets: `RegisterSockets`, `SetSocket`, `SendRegistered`.
  `SetSocket` returns `ErrQueued` while sends are queued.
- A blocked io_uring (Docker's default seccomp profile,
  `kernel.io_uring_disabled`, gVisor) returns `ErrUnsupported`.
- `Reap` consumes each completion before calling `done`; `Close` is safe
  to call twice.
- New tests, including a random-operations test checked against a model,
  and CI on every kernel in cilium/ci-kernels (5.10 to mainline).

## v0.1.0

First release: batched non-blocking socket sends with io_uring.
