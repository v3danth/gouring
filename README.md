# gouring

Send to thousands of sockets with one system call, from Go, using Linux
io_uring.

A chat server that sends one message to 8,000 people normally makes 8,000
`write` system calls, often from 8,000 writer goroutines. With gouring it
queues 8,000 sends and hands them to the kernel in one `io_uring_enter`
call, from one goroutine.

It has two packages:

- **`gouring`**: a small io_uring wrapper for socket sends. `New`, `Send`,
  `Submit`, `Reap`, `Close`. No other dependencies beyond
  `golang.org/x/sys`.
- **`gouring/wsfanout`**: a WebSocket writer built on it, for
  [gorilla/websocket](https://github.com/gorilla/websocket) connections.
  You keep reading as usual and call `Send` instead of `WriteMessage`.

It needs **Linux 5.11 or newer**. On other systems, and on older kernels,
`New` returns an error, so your program can keep its usual writer.

## Results

RESULTS

## Use the WebSocket writer

```go
sender, err := wsfanout.New(wsfanout.Options{
	Separator: []byte("\n"), // join messages that wait together (optional)
})
if err != nil {
	// Not Linux 5.11+: write with gorilla as usual.
}

upgrader := websocket.Upgrader{EnableCompression: true}

http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	conn, err := sender.Attach(ws, wsfanout.OffersDeflate(r))
	if err != nil {
		// No file descriptor (TLS in Go): write with gorilla as usual.
	}
	go func() {
		defer conn.Close()
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}()
	conn.Send([]byte(`{"hello":"world"}`)) // never blocks
})
```

What it does for you:

- **Batching.** Messages that arrive within `Window` (40 ms by default)
  leave together, and every connection's send in a pass goes to the kernel
  in one call.
- **Slow clients.** A send never blocks. When a socket is full, the kernel
  takes what it can, and the rest is sent later from that connection's own
  buffer. A connection that falls too far behind (`MaxQueue` messages or
  `MaxPending` bytes) is dropped.
- **Compression.** Messages of 2 KB or more are compressed when the client
  agreed to it, the same way gorilla does.
- **Pings and closing.** It sends pings, answers pings with pongs, and
  sends a close frame before it closes a socket. All of these go through
  the sender, so nothing else writes to the socket in the middle of a frame.

Rules:

- Attach right after the upgrade, before anything is written.
- Never write to the gorilla connection yourself after `Attach`.
- Do not change a message after passing it to `Send`. You may send the
  same slice to many connections.
- TLS must end before Go (in a proxy such as Caddy or nginx). A `tls.Conn`
  has no file descriptor, so `Attach` returns an error for it.

## Use the ring directly

```go
ring, err := gouring.New(4096)
if err != nil {
	return err // not Linux 5.11+
}
defer ring.Close()

for i, fd := range sockets {
	if err := ring.Send(fd, msg, uint64(i)); err != nil {
		return err // ErrFull: Submit first
	}
}
done := func(tag uint64, res int32) {
	// res is bytes sent, or a negative errno such as -EAGAIN (socket full).
}
if err := ring.Submit(uint32(len(sockets)), done); err != nil {
	// Final: close the ring, and do not reuse the buffers.
}
ring.Reap(done)
```

Things to know:

- Sends use `MSG_DONTWAIT`. A full socket answers at once with `-EAGAIN`
  or a short count, so one slow reader never holds up the batch. Resend the
  rest yourself, starting where the kernel stopped.
- Keep each buffer unchanged until its result has been reaped.
- One goroutine owns a ring.
- Do not close a socket while a send on it is queued: the descriptor number
  could be reused by a new connection.
- Any error from `Submit` is final. The kernel may still hold sends that
  point at your buffers, so close the ring and start a new one.

## How it was checked

- The code follows liburing, the kernel maintainers' own library, for how
  it fills, submits and reaps the queues. The struct sizes are checked when
  it compiles.
- It was reviewed against the kernel's io_uring and networking source for
  memory ordering, partial submission, `EAGAIN` and short sends, and
  descriptor lifetime.
- Tests run against real sockets: many sockets in one call, a full socket,
  a full queue, compression read by gorilla's own client, close frames, and
  a slow client whose messages must arrive whole and in order.
- It was written for [Drift](https://github.com/v3danth/free-chat), a chat
  server, which uses it behind a setting (`SEND_RING`) and keeps normal
  writers as the fallback. The load-test numbers above come from Drift.

## License

MIT. See [LICENSE](LICENSE).
