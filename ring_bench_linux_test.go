package gouring

import (
	"io"
	"net"
	"syscall"
	"testing"
)

// fanoutSockets opens n connected TCP pairs on loopback with readers that
// discard, and returns the server-side descriptors.
func fanoutSockets(b *testing.B, n int) []int {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	fds := make([]int, n)
	for i := range fds {
		client, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			b.Fatal(err)
		}
		server, err := ln.Accept()
		if err != nil {
			b.Fatal(err)
		}
		go func() { _, _ = io.Copy(io.Discard, client) }()
		b.Cleanup(func() { _ = client.Close(); _ = server.Close() })
		raw, _ := server.(*net.TCPConn).SyscallConn()
		_ = raw.Control(func(f uintptr) { fds[i] = int(f) })
	}
	return fds
}

// BenchmarkFanout sends one 200-byte message to each of 1,000 sockets, the
// shape of a chat line reaching a room: one write system call per socket,
// against one io_uring call for all of them. ns/op is per whole fan-out.
func BenchmarkFanout(b *testing.B) {
	const sockets = 1000
	msg := make([]byte, 200)
	b.Run("write", func(b *testing.B) {
		fds := fanoutSockets(b, sockets)
		b.ResetTimer()
		for b.Loop() {
			for _, fd := range fds {
				_, _ = syscall.Write(fd, msg)
			}
		}
	})
	b.Run("ring", func(b *testing.B) {
		fds := fanoutSockets(b, sockets)
		r, err := New(sockets)
		if err != nil {
			b.Skip(err)
		}
		defer func() { _ = r.Close() }()
		discard := func(uint64, int32) {}
		b.ResetTimer()
		for b.Loop() {
			for i, fd := range fds {
				_ = r.Send(fd, msg, uint64(i))
			}
			_ = r.Submit(sockets, discard)
			r.Reap(discard)
		}
	})
	b.Run("registered", func(b *testing.B) {
		fds := fanoutSockets(b, sockets)
		r, err := New(sockets)
		if err != nil {
			b.Skip(err)
		}
		defer func() { _ = r.Close() }()
		if err := r.RegisterSockets(sockets); err != nil {
			b.Fatal(err)
		}
		for i, fd := range fds {
			if err := r.SetSocket(uint32(i), fd); err != nil {
				b.Fatal(err)
			}
		}
		discard := func(uint64, int32) {}
		b.ResetTimer()
		for b.Loop() {
			for i := range fds {
				_ = r.SendRegistered(uint32(i), msg, uint64(i))
			}
			_ = r.Submit(sockets, discard)
			r.Reap(discard)
		}
	})
}
