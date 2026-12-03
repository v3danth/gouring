package gouring

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"syscall"
	"testing"
)

// model is what the ring should be doing, kept alongside it by
// TestRandomOperations: what is queued, what is unreaped, what each tag
// should come back with, and what each socket should receive.
type model struct {
	sqEntries, slots int
	queued, unreaped int
	want             map[uint64]int32 // tag -> expected res, for sends not yet reaped
	sent             [][]byte         // per socket, every byte that should arrive, in order
	places           []int            // place -> socket index, or -1 when empty
}

func (m *model) full() bool {
	return m.queued == m.sqEntries || m.queued+m.unreaped == m.slots
}

// TestRandomOperations runs long random mixes of Send, SendRegistered,
// SetSocket, Submit and Reap, checking each step against a model: when
// Send must refuse, that every tag comes back exactly once with the right
// result, and that every socket receives exactly its bytes, in order.
func TestRandomOperations(t *testing.T) {
	for seed := range uint64(8) {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) { randomOperations(t, seed, 4000) })
	}
}

func randomOperations(t *testing.T, seed uint64, steps int) {
	const sockets, places = 4, 6
	r, err := New(8)
	if err != nil {
		t.Skipf("io_uring unavailable here: %v", err)
	}
	defer func() { _ = r.Close() }()
	if err := r.RegisterSockets(places); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(seed, 1))

	fds := make([]int, sockets)
	got := make([]bytes.Buffer, sockets)
	var readers sync.WaitGroup
	conns := make([]net.Conn, sockets)
	for i := range fds {
		fds[i], conns[i] = socketPair(t)
		readers.Add(1)
		go func() {
			defer readers.Done()
			_, _ = io.Copy(&got[i], conns[i])
		}()
	}

	m := &model{
		sqEntries: int(r.sqMask) + 1,
		slots:     len(r.slots),
		want:      map[uint64]int32{},
		sent:      make([][]byte, sockets),
		places:    make([]int, places),
	}
	for i := range m.places {
		m.places[i] = -1
	}
	// Buffers stay referenced only by the ring after Send, so a ring that
	// lost one would send garbage the readers would catch.
	nextTag := uint64(0)
	done := func(tag uint64, res int32) {
		want, ok := m.want[tag]
		if !ok {
			t.Fatalf("seed %d: tag %d came back twice or was never sent", seed, tag)
		}
		if res != want {
			t.Fatalf("seed %d: tag %d: res %d, want %d", seed, tag, res, want)
		}
		delete(m.want, tag)
		m.unreaped--
	}

	for step := range steps {
		switch op := rng.IntN(10); {
		case op < 4: // Send or SendRegistered of a fresh, unique message
			msg := fmt.Appendf(nil, "<%d:%d>", seed, nextTag)
			registered := rng.IntN(2) == 0
			var err error
			var sock int
			var want int32
			if registered {
				place := rng.IntN(places)
				err = r.SendRegistered(uint32(place), msg, nextTag)
				sock, want = m.places[place], int32(len(msg))
				if sock < 0 {
					want = -int32(syscall.EBADF)
				}
			} else {
				sock = rng.IntN(sockets)
				err = r.Send(fds[sock], msg, nextTag)
				want = int32(len(msg))
			}
			if m.full() {
				if !errors.Is(err, ErrFull) {
					t.Fatalf("seed %d step %d: send on a full ring: %v, want ErrFull", seed, step, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("seed %d step %d: send: %v", seed, step, err)
			}
			if sock >= 0 {
				m.sent[sock] = append(m.sent[sock], msg...)
			}
			m.want[nextTag] = want
			m.queued++
			nextTag++
		case op < 5: // place a socket, or empty a place
			place, sock := rng.IntN(places), rng.IntN(sockets+1)-1
			fd := -1
			if sock >= 0 {
				fd = fds[sock]
			}
			err := r.SetSocket(uint32(place), fd)
			if m.queued > 0 {
				if !errors.Is(err, ErrQueued) {
					t.Fatalf("seed %d step %d: SetSocket with sends queued: %v, want ErrQueued", seed, step, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("seed %d step %d: SetSocket: %v", seed, step, err)
			}
			m.places[place] = sock
		case op < 8: // Submit, waiting for some of what is outstanding
			wait := rng.IntN(m.queued + m.unreaped + 1)
			m.unreaped += m.queued
			m.queued = 0
			if err := r.Submit(uint32(wait), done); err != nil {
				t.Fatalf("seed %d step %d: Submit(%d): %v", seed, step, wait, err)
			}
		default:
			r.Reap(done)
		}
	}

	// Drain, then close the sending side and compare what arrived.
	m.unreaped += m.queued
	if err := r.Submit(uint32(m.unreaped), done); err != nil {
		t.Fatal(err)
	}
	r.Reap(done)
	if len(m.want) != 0 || m.unreaped != 0 {
		t.Fatalf("seed %d: %d sends never came back", seed, len(m.want))
	}
	if len(r.free) != len(r.slots) {
		t.Fatalf("seed %d: %d of %d slots free at the end", seed, len(r.free), len(r.slots))
	}
	_ = r.Close() // releases the ring's references to placed sockets
	for i := range fds {
		_ = syscall.Shutdown(fds[i], syscall.SHUT_WR)
	}
	readers.Wait()
	for i := range fds {
		if !bytes.Equal(got[i].Bytes(), m.sent[i]) {
			t.Errorf("seed %d socket %d: got %d bytes, want %d; first difference at %d",
				seed, i, got[i].Len(), len(m.sent[i]), firstDiff(got[i].Bytes(), m.sent[i]))
		}
	}
	t.Logf("seed %d: %d sends checked", seed, nextTag)
}

func firstDiff(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}
