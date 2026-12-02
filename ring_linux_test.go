package gouring

import (
	"bytes"
	"errors"
	"io"
	"net"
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
	defer ln.Close()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })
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
	defer r.Close()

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
	defer r.Close()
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
	defer r.Close()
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
	defer r.Close()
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
	defer r.Close()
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
	defer r.Close()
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
	reader.Close()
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
