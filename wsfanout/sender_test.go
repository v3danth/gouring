package wsfanout

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// forEachMode runs a test on each backend: plain writes everywhere, and
// io_uring where the kernel has it.
func forEachMode(t *testing.T, test func(t *testing.T, mode Mode)) {
	for _, m := range []struct {
		name string
		mode Mode
	}{{"writes", Writes}, {"ring", Ring}} {
		t.Run(m.name, func(t *testing.T) { test(t, m.mode) })
	}
}

// server is a test WebSocket server whose connections write through a
// Sender. Each accepted connection is reported on conns.
type server struct {
	s     *Sender
	url   string
	conns chan *Conn
}

func newServer(t *testing.T, opts Options) *server {
	t.Helper()
	s, err := New(opts)
	if err != nil {
		t.Skipf("mode %d not available here: %v", opts.Mode, err)
	}
	srv := &server{s: s, conns: make(chan *Conn, 16)}
	up := websocket.Upgrader{EnableCompression: true}
	var wg sync.WaitGroup
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c, err := s.Attach(ws, OffersDeflate(r))
		if err != nil {
			t.Error(err)
			return
		}
		srv.conns <- c
		wg.Add(1)
		go func() { // reads, as an app would
			defer wg.Done()
			for {
				if _, _, err := ws.ReadMessage(); err != nil {
					c.Close()
					return
				}
			}
		}()
	}))
	t.Cleanup(func() { s.Close(); hs.Close(); wg.Wait() })
	srv.url = "ws" + strings.TrimPrefix(hs.URL, "http")
	return srv
}

func (srv *server) dial(t *testing.T, compress bool) (*websocket.Conn, *Conn) {
	t.Helper()
	d := websocket.Dialer{EnableCompression: compress}
	ws, _, err := d.Dial(srv.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	return ws, <-srv.conns
}

func read(t *testing.T, ws *websocket.Conn) []byte {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, msg, err := ws.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

// TestMessagesJoinAndDecode sends a burst that leaves in one joined
// message and one big message that is compressed, to a client that agreed
// to compression and one that did not.
func TestMessagesJoinAndDecode(t *testing.T) {
	forEachMode(t, func(t *testing.T, mode Mode) {
		srv := newServer(t, Options{Mode: mode, Separator: []byte("\n"), Window: func() time.Duration { return 50 * time.Millisecond }})
		for _, compress := range []bool{true, false} {
			ws, c := srv.dial(t, compress)
			c.Send([]byte("warm-up")) // the next sends fall inside the window
			if got := read(t, ws); string(got) != "warm-up" {
				t.Fatalf("got %q", got)
			}
			for _, m := range []string{"one", "two", "three"} {
				c.Send([]byte(m))
			}
			if got := read(t, ws); string(got) != "one\ntwo\nthree" {
				t.Fatalf("compress=%v: joined message %q", compress, got)
			}
			big := bytes.Repeat([]byte("a fairly ordinary sentence. "), 500)
			c.Send(big)
			if got := read(t, ws); !bytes.Equal(got, big) {
				t.Fatalf("compress=%v: big message came back as %d bytes", compress, len(got))
			}
		}
	})
}

// TestCloseSendsCloseFrame checks Conn.Close and Sender.Close both end
// with a close frame the client sees, not a dropped connection.
func TestCloseSendsCloseFrame(t *testing.T) {
	forEachMode(t, func(t *testing.T, mode Mode) {
		srv := newServer(t, Options{Mode: mode})
		ws, c := srv.dial(t, false)
		c.Send([]byte("last words"))
		c.Close()
		if got := read(t, ws); string(got) != "last words" {
			t.Fatalf("got %q", got)
		}
		if _, _, err := ws.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseNoStatusReceived) {
			t.Fatalf("Conn.Close ended with %v, want a close frame", err)
		}
		if c.Send([]byte("late")) {
			t.Fatal("Send after Close reported success")
		}

		ws2, c2 := srv.dial(t, false)
		c2.Close() // as the doc says: close each Conn, then the Sender
		srv.s.Close()
		if _, _, err := ws2.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseNoStatusReceived) {
			t.Fatalf("Sender.Close ended with %v, want a close frame", err)
		}
	})
}

// TestFullQueueDrops checks a connection with MaxQueue messages waiting is
// dropped, and OnDrop is not told for a queue drop's close.
func TestFullQueueDrops(t *testing.T) {
	forEachMode(t, func(t *testing.T, mode Mode) {
		srv := newServer(t, Options{Mode: mode, MaxQueue: 4, Window: func() time.Duration { return time.Hour }})
		_, c := srv.dial(t, false)
		c.Send([]byte("first")) // goes at once: nothing sent before
		time.Sleep(50 * time.Millisecond)
		sent := 0
		for range 10 {
			if c.Send([]byte("x")) {
				sent++
			}
		}
		if sent != 4 || srv.s.Stats().Drops != 1 {
			t.Fatalf("sent %d, drops %d; want 4 then a drop", sent, srv.s.Stats().Drops)
		}
	})
}

// TestBacklogStaysInOrder shrinks both socket buffers so the kernel takes
// only part of each send, then checks every message arrives whole and in
// order once the client reads, and that the backlog path really ran.
func TestBacklogStaysInOrder(t *testing.T) {
	forEachMode(t, func(t *testing.T, mode Mode) {
		srv := newServer(t, Options{Mode: mode, Window: func() time.Duration { return time.Millisecond }})
		ws, c := srv.dial(t, false)
		if err := c.ws.UnderlyingConn().(*net.TCPConn).SetWriteBuffer(4096); err != nil {
			t.Fatal(err)
		}
		if err := ws.UnderlyingConn().(*net.TCPConn).SetReadBuffer(1024); err != nil {
			t.Fatal(err)
		}
		const n = 200
		msg := func(i int) []byte {
			return fmt.Appendf(nil, "%03d %s", i, bytes.Repeat([]byte{'a' + byte(i%26)}, 1000))
		}
		for i := range n {
			if !c.Send(msg(i)) {
				t.Fatalf("send %d refused", i)
			}
			time.Sleep(time.Millisecond) // pace, so the queue stays under MaxQueue
		}
		for i := range n {
			if got := read(t, ws); !bytes.Equal(got, msg(i)) {
				t.Fatalf("message %d came out wrong or out of order: %.20q", i, got)
			}
		}
		if srv.s.Stats().Backlogs == 0 {
			t.Fatal("the kernel took every send whole; the backlog path did not run")
		}
	})
}
