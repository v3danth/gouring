# gouring

Send to thousands of sockets with one system call, from Go, using Linux
io_uring.

Queue a send for each socket with `Send`, hand them all to the kernel with
`Submit`, and read back how each one went with `Reap`. Sends never block: a
full socket answers at once with `EAGAIN` or a short count, so one slow
reader never holds up the batch.

It is small on purpose: one Go file for Linux, a stub for other systems,
`golang.org/x/sys` as the only
dependency, and only socket sends.

It needs **Linux 5.11 or newer**. On other systems, and where io_uring is
blocked (Docker's default seccomp profile, the `kernel.io_uring_disabled`
sysctl, sandboxes such as gVisor), `New` returns `ErrUnsupported`; on older
kernels it returns `ErrOldKernel`. Either way your program can fall back to
plain writes.

```sh
go get github.com/v3danth/gouring
```

## Use it

```go
ring, err := gouring.New(4096) // room for 4,096 sends at a time
if err != nil {
	return err // ErrUnsupported or ErrOldKernel: write the usual way
}
defer ring.Close()

for i, fd := range sockets {
	if err := ring.Send(fd, msg, uint64(i)); err != nil {
		return err // ErrFull: Submit first, then queue the rest
	}
}

done := func(tag uint64, res int32) {
	// res is the number of bytes sent, or a negative errno:
	// -EAGAIN when the socket is full, -EPIPE when the peer has gone.
}
if err := ring.Submit(uint32(len(sockets)), done); err != nil {
	// Final: close the ring and do not reuse the buffers (see below).
}
ring.Reap(done)
```

To get a socket's descriptor from Go's `net` package:

```go
raw, _ := conn.(*net.TCPConn).SyscallConn()
var fd int
raw.Control(func(f uintptr) { fd = int(f) })
```

### Registered sockets

The ring can hold sockets itself. Register a number of places once, put a
socket in a place, and send by place instead of by descriptor:

```go
ring.RegisterSockets(4096)         // once; at most the open-file limit
ring.SetSocket(uint32(i), fd)      // when a connection arrives
ring.SendRegistered(uint32(i), msg, tag)
ring.SetSocket(uint32(i), -1)      // when it goes, before reusing place i
```

Call `SetSocket` only with nothing queued: the kernel finds a place's
socket when a send is submitted, not when it is queued, so `SetSocket`
returns `ErrQueued` rather than redirect queued sends. Submit first.

The ring keeps its own reference to each placed socket, so a send can never
reach a new connection that reused a closed descriptor's number. The kernel
also skips looking the descriptor up on each send, though on loopback that
did not measurably change the speed.

## Rules

- **One goroutine owns a ring.** It is not safe for concurrent use.
- **Tags are yours.** They come back unchanged and need not be unique.
- **Reap to make room.** `Send` returns `ErrFull` when the submission queue
  is full, or when as many sends as the completion queue holds (twice the
  ring size) are still unreaped.
- **Keep each buffer unchanged until its result has been reaped.** The
  kernel reads it after `Send` returns.
- **Resend what the kernel did not take.** A short count or `-EAGAIN`
  means the socket was full. Send the rest later, starting where it
  stopped.
- **Do not close a socket while a send on it is queued.** The descriptor
  number could be reused by a new connection. Registered sockets lift this
  rule; empty a socket's place with `SetSocket(i, -1)` to let it close.
- **Any error from `Submit` is final.** The kernel may still hold sends that
  point at your buffers, so close the ring and start a new one.

## How fast it is

`BenchmarkFanout` sends one 200-byte message to each of 1,000 loopback TCP
sockets, once with a `write` system call per socket and once with one
io_uring call for all of them (Linux 7.2, arm64, ns per whole fan-out):

| | median of 5 runs |
|---|---|
| a `write` per socket | 1.82 ms |
| one io_uring call | 1.69 ms |

(These were measured before the changes taken from liburing and other Go
libraries; in later side-by-side runs the ring was about 6 to 8% faster
than before.)

io_uring is a little faster here, not dramatically. On Linux, entering the
kernel is cheap, and most of the cost of a send is the kernel's own TCP
work, which is the same either way. Expect more where system calls cost
more (virtual machines, kernels with heavy security mitigations) and less
on loopback. Measure it in your own setup:

```sh
go test -run '^$' -bench Fanout ./...
```

In a chat server ([Drift](https://github.com/v3danth/free-chat)), most of
the speed came from writing every socket from one goroutine instead of a
goroutine per connection, and io_uring and plain writes did about the
same. Under heavy overload, plain writes held up better. Design first;
reach for io_uring once that is done and measured.

## How it was checked

- **It follows liburing**, the kernel maintainers' own library, for how it
  fills, submits and reaps the queues: the submission array is set up once,
  each submit offers every entry the kernel has not taken (`tail - head`),
  and the completion head moves only after the results are read.
- **Its structs match the kernel's.** The sizes of the submission entry,
  completion entry and setup parameters are checked when it compiles.
- **It was reviewed against the kernel source** for memory ordering,
  partial submission (`EBUSY`, `EAGAIN`, `EINTR`), what `MSG_DONTWAIT` does
  (the request completes at once instead of waiting on a poll), short
  sends, and how long a descriptor must stay open.
- **It takes liburing's defaults where they apply:** `NO_SQARRAY` on 6.6+
  (the kernel reads entries in order, with no index array to follow), a
  plain submit with no wait arguments when nothing needs waiting for
  (`io_uring_submit`), and empty places registered as `-1`
  (`io_uring_register_files_sparse`). Each set of setup flags it may fall
  back to is tested on the CI kernel.
- **It was compared with other Go libraries**
  ([giouring](https://github.com/pawelgaczynski/giouring),
  [iouring-go](https://github.com/iceber/iouring-go),
  [go-uring](https://github.com/godzie44/go-uring),
  [uring](https://github.com/dshulyak/uring),
  [gain](https://github.com/pawelgaczynski/gain)), and took from them:
  setup flags tried newest first with a fallback (`CLAMP`, and
  `SUBMIT_ALL` on 5.18+), wait arguments kept in heap memory the kernel
  can read safely, and in-flight sends tracked by the ring's own id rather
  than the caller's tag. Thread-bound flags (`SINGLE_ISSUER`,
  `DEFER_TASKRUN`, `COOP_TASKRUN`, registered ring descriptors) are left
  out because Go moves goroutines between threads; libraries that use them
  lock a goroutine to its thread, which this package does not ask of you.
- **Waits are bounded.** A `Submit` gives up after one second with
  `ErrTimeout` instead of hanging, which needs the timed waits of Linux
  5.11; older kernels are refused.

## Tests

Every test uses real TCP sockets on loopback:

| Test | Checks |
|---|---|
| `TestSendsReachTheirSockets` | sends to several sockets in one call arrive whole and in order |
| `TestFullSocketAnswersAtOnce` | a 64 MB send to a socket nobody reads comes back short or `-EAGAIN`, without blocking |
| `TestQueueFull` | `Send` on a full ring returns `ErrFull` |
| `TestRingWrapsAround` | 500 rounds of filling and emptying the ring, so every slot and index wraps |
| `TestTagsComeBackExactly` | 64-bit tags come back unchanged, top bit included |
| `TestErrorsComeBackAsResults` | a bad descriptor gives `-EBADF`, a reset peer `-EPIPE` or `-ECONNRESET`, per send |
| `TestSharedTags` | two sends with one tag both arrive and both release their buffers |
| `TestUnreapedSendsLimit` | `Send` returns `ErrFull` while the completion queue's worth of sends is unreaped |
| `TestPanickingDoneKeepsRingUsable` | a panicking callback loses only its own completion |
| `TestNewCapsEntries` | asking for too many entries gives the largest ring, not an error |
| `TestCloseTwice` | a second `Close` is harmless |
| `TestRegisteredSockets` | sends by place arrive, an empty place gives `-EBADF`, a closed descriptor's socket still works while placed |
| `TestEveryFlagSet` | each set of setup flags `New` may fall back to builds a working ring |
| `TestBlockedMeansUnsupported` | a blocked io_uring (`ENOSYS`, `EPERM`, `EACCES`) gives `ErrUnsupported` |
| `TestRandomOperations` | 8 runs of 4,000 random `Send`, `SendRegistered`, `SetSocket`, `Submit` and `Reap` calls, checked against a model: when `Send` refuses, every tag back once with the right result, every socket gets exactly its bytes in order |
| `TestNewOnThisKernel` | `New` gives a ring on 5.11+, and before that a ring or `ErrOldKernel` (long-term kernels may backport what it needs); with `GOURING_REQUIRED=1` a blocked io_uring fails instead of skipping |
| `TestNewOutsideLinux` | outside Linux, `New` returns `ErrUnsupported` |

```sh
go test -race ./...
```

CI runs them on Ubuntu (with the race detector and the benchmark), vets
and compiles them for macOS, Windows and FreeBSD, and runs them on every kernel [cilium/ci-kernels](https://github.com/cilium/ci-kernels)
keeps, from 5.10 to mainline, each booted in a small VM by
[vimto](https://github.com/lmb/vimto). To run them on one kernel yourself
(Linux with KVM):

```sh
go install lmb.io/vimto@latest
GOURING_REQUIRED=1 vimto -kernel ghcr.io/cilium/ci-kernels:5.15.221 -- go test ./...
```

## License

MIT. See [LICENSE](LICENSE).
