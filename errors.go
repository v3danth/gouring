package gouring

import "errors"

// ErrUnsupported means io_uring cannot be used here: the system is not
// Linux, or it is Linux with io_uring blocked, as by Docker's default
// seccomp profile, the kernel.io_uring_disabled sysctl, or a sandbox such
// as gVisor. Fall back to plain writes.
var ErrUnsupported = errors.New("gouring: io_uring unavailable")

// ErrOldKernel means the kernel lacks timed waits (Linux 5.11). Older
// kernels may also park a MSG_DONTWAIT send on a poll instead of failing it
// at once, and a Submit waiting for it could then hang, so New refuses them.
var ErrOldKernel = errors.New("gouring: kernel too old (needs Linux 5.11+)")

// ErrTimeout means sends were still unfinished when Submit gave up waiting.
// The ring may still hold work that refers to the caller's buffers, so the
// ring must be closed, not reused.
var ErrTimeout = errors.New("gouring: sends did not finish in time")

// ErrFull means there is no room for another send: Submit, then Reap.
var ErrFull = errors.New("gouring: submission queue full")

// ErrQueued means SetSocket was called with sends queued but not yet
// submitted, which it would redirect: Submit first.
var ErrQueued = errors.New("gouring: sends are queued; Submit before SetSocket")
