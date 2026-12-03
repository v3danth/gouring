package gouring

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"
)

// socketPair is a connected pair of TCP sockets: the fd of one end, and the
// other end to read from.
func socketPair(t *testing.T) (int, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	raw, err := server.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var fd int
	if err := raw.Control(func(f uintptr) { fd = int(f) }); err != nil {
		t.Fatal(err)
	}
	return fd, client
}

// TestSendsReachTheirSockets queues sends to several sockets, submits them
// in one call and checks each socket got exactly its bytes, in order.
func TestSendsReachTheirSockets(t *testing.T) {
	r, err := New(8)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()

	const sockets = 5
	fds, readers := make([]int, sockets), make([]net.Conn, sockets)
	for i := range sockets {
		fds[i], readers[i] = socketPair(t)
	}
	for round := range 3 {
		for i, fd := range fds {
			if err := r.Send(fd, []byte{byte('a' + i), byte('0' + round)}, uint64(i)); err != nil {
				t.Fatal(err)
			}
		}
		got := 0
		check := func(tag uint64, res int32) {
			if res != 2 {
				t.Errorf("send %d: res %d", tag, res)
			}
			got++
		}
		if err := r.Submit(sockets, check); err != nil {
			t.Fatal(err)
		}
		r.Reap(check)
		if got != sockets {
			t.Fatalf("round %d: %d completions, want %d", round, got, sockets)
		}
	}
	for i, c := range readers {
		buf := make([]byte, 6)
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatal(err)
		}
		want := []byte{byte('a' + i), '0', byte('a' + i), '1', byte('a' + i), '2'}
		if !bytes.Equal(buf, want) {
			t.Errorf("socket %d got %q, want %q", i, buf, want)
		}
	}
}

// TestFullSocketAnswersAtOnce checks a send to a socket whose buffer is full
// comes back short or with EAGAIN instead of blocking the batch.
func TestFullSocketAnswersAtOnce(t *testing.T) {
	r, err := New(4)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	fd, _ := socketPair(t) // nobody reads
	big := make([]byte, 64<<20)
	sent := 0
	for range 4 {
		if err := r.Send(fd, big, 1); err != nil {
			t.Fatal(err)
		}
		var res int32
		keep := func(_ uint64, n int32) { res = n }
		if err := r.Submit(1, keep); err != nil {
			t.Fatal(err)
		}
		r.Reap(keep)
		if res == -int32(syscall.EAGAIN) {
			return
		}
		if res < 0 {
			t.Fatalf("send: errno %d", -res)
		}
		sent += int(res)
		if res == int32(len(big)) {
			t.Fatalf("a 64 MB send to a socket nobody reads went through whole")
		}
	}
	if sent == 0 {
		t.Fatal("no progress and no EAGAIN")
	}
}

func TestQueueFull(t *testing.T) {
	r, err := New(2)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	fd, _ := socketPair(t)
	for i := range 2 {
		if err := r.Send(fd, []byte("x"), uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Send(fd, []byte("x"), 9); !errors.Is(err, ErrFull) {
		t.Fatalf("third send on a 2-entry ring: %v, want ErrFull", err)
	}
}

// TestRingWrapsAround fills the ring, checks the next Send is refused, and
// does it again for many rounds, so every slot is reused and the head and
// tail indexes wrap the ring many times over.
func TestRingWrapsAround(t *testing.T) {
	const entries = 8
	r, err := New(entries)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	fd, reader := socketPair(t)
	go func() { _, _ = io.Copy(io.Discard, reader) }()

	for round := range 500 {
		for i := range entries {
			if err := r.Send(fd, []byte("x"), uint64(round*entries+i)); err != nil {
				t.Fatalf("round %d send %d: %v", round, i, err)
			}
		}
		if err := r.Send(fd, []byte("x"), 0); !errors.Is(err, ErrFull) {
			t.Fatalf("round %d: send on a full ring: %v, want ErrFull", round, err)
		}
		got := 0
		count := func(_ uint64, res int32) {
			if res != 1 {
				t.Errorf("round %d: res %d", round, res)
			}
			got++
		}
		if err := r.Submit(entries, count); err != nil {
			t.Fatal(err)
		}
		r.Reap(count)
		if got != entries {
			t.Fatalf("round %d: %d completions, want %d", round, got, entries)
		}
	}
}

// TestTagsComeBackExactly checks a send's 64-bit tag is returned unchanged,
// including values with the top bit set.
func TestTagsComeBackExactly(t *testing.T) {
	r, err := New(4)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	fd, reader := socketPair(t)
	go func() { _, _ = io.Copy(io.Discard, reader) }()
	tags := []uint64{0, 1, 1<<63 | 7, ^uint64(0)}
	for _, tag := range tags {
		if err := r.Send(fd, []byte("x"), tag); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[uint64]bool{}
	note := func(tag uint64, _ int32) { seen[tag] = true }
	if err := r.Submit(uint32(len(tags)), note); err != nil {
		t.Fatal(err)
	}
	r.Reap(note)
	for _, tag := range tags {
		if !seen[tag] {
			t.Errorf("tag %#x did not come back", tag)
		}
	}
}

// TestErrorsComeBackAsResults checks failures are reported per send, as a
// negative errno, without failing the batch: a bad descriptor, and a socket
// whose peer has gone.
func TestErrorsComeBackAsResults(t *testing.T) {
	r, err := New(4)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	submitOne := func(fd int) int32 {
		t.Helper()
		if err := r.Send(fd, []byte("x"), 1); err != nil {
			t.Fatal(err)
		}
		var res int32
		keep := func(_ uint64, n int32) { res = n }
		if err := r.Submit(1, keep); err != nil {
			t.Fatal(err)
		}
		r.Reap(keep)
		return res
	}

	if res := submitOne(-1); res != -int32(syscall.EBADF) {
		t.Errorf("send to fd -1: res %d, want -EBADF", res)
	}

	fd, reader := socketPair(t)
	if err := reader.(*net.TCPConn).SetLinger(0); err != nil { // close with a reset
		t.Fatal(err)
	}
	_ = reader.Close()
	var res int32
	for range 50 { // the reset may take a moment to arrive
		if res = submitOne(fd); res < 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if res != -int32(syscall.EPIPE) && res != -int32(syscall.ECONNRESET) {
		t.Errorf("send after the peer reset: res %d, want -EPIPE or -ECONNRESET", res)
	}
}

// TestSharedTags sends to two sockets under one tag and checks both arrive,
// both completions carry the tag, and every slot is free and cleared after,
// so no buffer stays referenced.
func TestSharedTags(t *testing.T) {
	r, err := New(4)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	fdA, readerA := socketPair(t)
	fdB, readerB := socketPair(t)
	const tag = 42
	if err := r.Send(fdA, []byte("aa"), tag); err != nil {
		t.Fatal(err)
	}
	if err := r.Send(fdB, []byte("bb"), tag); err != nil {
		t.Fatal(err)
	}
	got := 0
	check := func(tg uint64, res int32) {
		if tg != tag || res != 2 {
			t.Errorf("completion tag %d res %d, want tag %d res 2", tg, res, tag)
		}
		got++
	}
	if err := r.Submit(2, check); err != nil {
		t.Fatal(err)
	}
	r.Reap(check)
	if got != 2 {
		t.Fatalf("%d completions, want 2", got)
	}
	for c, want := range map[net.Conn]string{readerA: "aa", readerB: "bb"} {
		buf := make([]byte, 2)
		if _, err := io.ReadFull(c, buf); err != nil || string(buf) != want {
			t.Errorf("read %q, %v; want %q", buf, err, want)
		}
	}
	if len(r.free) != len(r.slots) {
		t.Errorf("%d of %d slots free after reaping all", len(r.free), len(r.slots))
	}
	for i, s := range r.slots {
		if s.buf != nil {
			t.Errorf("slot %d still holds a buffer", i)
		}
	}
}

// TestUnreapedSendsLimit checks Send refuses once as many sends as the
// completion queue holds are unreaped, even with the submission queue
// empty, and accepts again after Reap.
func TestUnreapedSendsLimit(t *testing.T) {
	r, err := New(2)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	fd, reader := socketPair(t)
	go func() { _, _ = io.Copy(io.Discard, reader) }()
	none := func(uint64, int32) { t.Error("Submit reaped with room to spare") }
	for i := range len(r.slots) {
		if err := r.Send(fd, []byte("x"), uint64(i)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		if err := r.Submit(1, none); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Send(fd, []byte("x"), 0); !errors.Is(err, ErrFull) {
		t.Fatalf("send with every slot unreaped: %v, want ErrFull", err)
	}
	if n := r.Reap(func(uint64, int32) {}); n != len(r.slots) {
		t.Fatalf("reaped %d, want %d", n, len(r.slots))
	}
	if err := r.Send(fd, []byte("x"), 0); err != nil {
		t.Fatalf("send after reaping: %v", err)
	}
}

// TestPanickingDoneKeepsRingUsable checks a done that panics loses only
// its own completion: the rest are reaped once, and the ring still works.
func TestPanickingDoneKeepsRingUsable(t *testing.T) {
	r, err := New(4)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	fd, reader := socketPair(t)
	go func() { _, _ = io.Copy(io.Discard, reader) }()
	for i := range 3 {
		if err := r.Send(fd, []byte("x"), uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Submit(3, nil); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { _ = recover() }()
		r.Reap(func(uint64, int32) { panic("boom") })
	}()
	if n := r.Reap(func(uint64, int32) {}); n != 2 {
		t.Fatalf("reaped %d after the panic, want the other 2", n)
	}
	if len(r.free) != len(r.slots) {
		t.Fatalf("%d of %d slots free", len(r.free), len(r.slots))
	}
}

// TestNewCapsEntries checks asking for more entries than the kernel allows
// gives a ring of the largest size, not an error.
func TestNewCapsEntries(t *testing.T) {
	r, err := New(1 << 20)
	if errors.Is(err, ErrOldKernel) || errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatalf("New(1<<20): %v", err)
	}
	defer func() { _ = r.Close() }()
	if r.sqMask+1 >= 1<<20 {
		t.Errorf("ring has %d entries; expected the kernel's cap", r.sqMask+1)
	}
}

func TestCloseTwice(t *testing.T) {
	r, err := New(2)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestRegisteredSockets sends through registered places: the bytes arrive,
// an empty place gives -EBADF, and a socket whose descriptor the caller
// closed still works, because the ring holds its own reference.
func TestRegisteredSockets(t *testing.T) {
	r, err := New(4)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	if err := r.RegisterSockets(4); err != nil {
		t.Fatal(err)
	}
	submitOne := func(index uint32, msg string) int32 {
		t.Helper()
		if err := r.SendRegistered(index, []byte(msg), 7); err != nil {
			t.Fatal(err)
		}
		var res int32
		keep := func(_ uint64, n int32) { res = n }
		if err := r.Submit(1, keep); err != nil {
			t.Fatal(err)
		}
		r.Reap(keep)
		return res
	}

	fd, reader := socketPair(t)
	if err := r.SetSocket(2, fd); err != nil {
		t.Fatal(err)
	}
	if res := submitOne(2, "hi"); res != 2 {
		t.Fatalf("registered send: res %d, want 2", res)
	}
	if res := submitOne(1, "x"); res != -int32(syscall.EBADF) {
		t.Errorf("send to an empty place: res %d, want -EBADF", res)
	}

	// A descriptor of our own, so closing it does not upset the test's conn.
	dup, err := syscall.Dup(fd)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.SetSocket(3, dup); err != nil {
		t.Fatal(err)
	}
	_ = syscall.Close(dup)
	if res := submitOne(3, "yo"); res != 2 {
		t.Fatalf("send after closing the descriptor: res %d, want 2", res)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(reader, buf); err != nil || string(buf) != "hiyo" {
		t.Fatalf("read %q, %v; want \"hiyo\"", buf, err)
	}

	if err := r.SetSocket(2, -1); err != nil {
		t.Fatal(err)
	}
	if res := submitOne(2, "x"); res != -int32(syscall.EBADF) {
		t.Errorf("send to an emptied place: res %d, want -EBADF", res)
	}
}

// TestEveryFlagSet builds a ring with each flag set New may fall back to,
// so the layouts older kernels get (with the index array) are tested here
// too, and checks sends go through on each.
func TestEveryFlagSet(t *testing.T) {
	saved := setupFlags
	defer func() { setupFlags = saved }()
	for _, flags := range saved {
		setupFlags = []uint32{flags}
		r, err := New(4)
		if errors.Is(err, syscall.EINVAL) {
			t.Logf("flags %#x: not supported by this kernel", flags)
			continue
		}
		if err != nil {
			t.Skipf("io_uring unavailable here: %v", err)
		}
		fd, reader := socketPair(t)
		for round := range 10 { // wrap the 4-entry ring
			for i := range 4 {
				if err := r.Send(fd, []byte{byte('a' + i)}, uint64(i)); err != nil {
					t.Fatal(err)
				}
			}
			got := 0
			count := func(_ uint64, res int32) {
				if res == 1 {
					got++
				}
			}
			if err := r.Submit(4, count); err != nil {
				t.Fatal(err)
			}
			r.Reap(count)
			buf := make([]byte, 4)
			if _, err := io.ReadFull(reader, buf); err != nil || got != 4 || string(buf) != "abcd" {
				t.Fatalf("flags %#x round %d: %d ok, read %q %v", flags, round, got, buf, err)
			}
		}
		_ = r.Close()
	}
}

// TestBlockedMeansUnsupported checks the errnos of a blocked io_uring map
// to ErrUnsupported, and others do not.
func TestBlockedMeansUnsupported(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.ENOSYS, syscall.EPERM, syscall.EACCES} {
		if err := setupError(errno); !errors.Is(err, ErrUnsupported) || !errors.Is(err, errno) {
			t.Errorf("%v: got %v, want ErrUnsupported wrapping it", errno, err)
		}
	}
	if err := setupError(syscall.ENOMEM); errors.Is(err, ErrUnsupported) {
		t.Errorf("ENOMEM: got %v, want not ErrUnsupported", err)
	}
}

// TestNewOnThisKernel checks New gives what this kernel should: a ring on
// 5.11 and newer, ErrOldKernel before. Elsewhere a failing New only skips
// tests, so without this a kernel that broke New would pass. ErrUnsupported
// (io_uring blocked, as in a default Docker container) is allowed unless
// GOURING_REQUIRED=1, which CI sets.
func TestNewOnThisKernel(t *testing.T) {
	var u syscall.Utsname
	if err := syscall.Uname(&u); err != nil {
		t.Fatal(err)
	}
	var release []byte
	for _, c := range u.Release {
		if c == 0 {
			break
		}
		release = append(release, byte(c))
	}
	var major, minor int
	if _, err := fmt.Sscanf(string(release), "%d.%d", &major, &minor); err != nil {
		t.Fatalf("kernel release %q: %v", release, err)
	}
	r, err := New(8)
	if err == nil {
		defer func() { _ = r.Close() }()
	}
	if errors.Is(err, ErrUnsupported) && os.Getenv("GOURING_REQUIRED") != "1" {
		t.Skipf("io_uring blocked here: %v", err)
	}
	// New asks the kernel for timed waits (IORING_FEAT_EXT_ARG), not for a
	// version: a long-term kernel may have the feature backported, as the
	// 5.10 kernel in CI does. Before 5.11 either answer is right; from
	// 5.11 on there must be a ring.
	old := major < 5 || major == 5 && minor < 11
	switch {
	case old && err != nil && !errors.Is(err, ErrOldKernel):
		t.Fatalf("Linux %s: New = %v, want a ring or ErrOldKernel", release, err)
	case !old && err != nil:
		t.Fatalf("Linux %s: New = %v, want a ring", release, err)
	}
	t.Logf("Linux %s: New = %v", release, err)
}
