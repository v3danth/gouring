package wsfanout

import (
	"errors"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/v3danth/gouring"
)

// Mode picks how a pass's sends reach the kernel.
type Mode int

const (
	// Auto is the recommended backend, today Writes. It will mean Ring
	// only once Ring matches Writes under overload (see the README).
	Auto Mode = iota
	// Ring hands every send of a pass to the kernel in one io_uring call.
	// Experimental: it ties Writes in steady state, but in a load test at
	// 10,000 connections on one saturated core it fell behind and dropped
	// clients where Writes held. New fails where io_uring is missing.
	Ring
	// Writes makes one non-blocking write system call per socket. It works
	// on every Unix. On Linux, sending is mostly the kernel's TCP work, so
	// a write per socket costs about the same as io_uring; the gain over a
	// goroutine per connection is the single sender.
	Writes
)

// backend sends a pass: queue sends, run them, report each result (bytes
// sent or a negative errno, -EAGAIN for a full socket). gouring.Ring is one.
type backend interface {
	Send(fd int, buf []byte, tag uint64) error
	Submit(wait uint32, done func(tag uint64, res int32)) error
	Reap(done func(tag uint64, res int32)) int
	Close() error
}

func newBackend(m Mode, entries uint32) (backend, error) {
	if m == Ring {
		return gouring.New(entries)
	}
	return &writes{}, nil
}

// writes is the portable backend: each queued send becomes one write.
// Sockets from net are non-blocking, so a full one answers EAGAIN at once.
type writes struct {
	queue []queuedWrite
	done  []writeResult
}

type queuedWrite struct {
	fd  int
	buf []byte
	tag uint64
}

type writeResult struct {
	tag uint64
	res int32
}

func (w *writes) Send(fd int, buf []byte, tag uint64) error {
	w.queue = append(w.queue, queuedWrite{fd, buf, tag})
	return nil
}

func (w *writes) Submit(_ uint32, _ func(uint64, int32)) error {
	for _, q := range w.queue {
		w.done = append(w.done, writeResult{q.tag, write(q.fd, q.buf)})
	}
	clear(w.queue)
	w.queue = w.queue[:0]
	return nil
}

// write is one non-blocking write, retried on EINTR, as a ring result.
func write(fd int, buf []byte) int32 {
	for {
		n, err := unix.Write(fd, buf)
		var errno syscall.Errno
		switch {
		case err == nil:
			return int32(n)
		case errors.As(err, &errno) && errno == syscall.EINTR:
			continue
		case errors.As(err, &errno):
			return -int32(errno)
		default:
			return -int32(syscall.EIO)
		}
	}
}

func (w *writes) Reap(done func(uint64, int32)) int {
	n := len(w.done)
	for _, d := range w.done {
		done(d.tag, d.res)
	}
	w.done = w.done[:0]
	return n
}

func (w *writes) Close() error { return nil }
