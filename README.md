# gouring

Send to thousands of sockets from one goroutine in Go.

A chat server that sends one message to 8,000 people usually runs 8,000
writer goroutines, each with a channel, a timer and its own write calls.
With gouring, one goroutine collects every connection's waiting messages
and sends them all in one pass: with one non-blocking write per socket, or,
experimentally, in a single io_uring call.

It has two packages:

- **`gouring`**: a small io_uring wrapper for socket sends. `New`, `Send`,
  `Submit`, `Reap`, `Close`. No other dependencies beyond
  `golang.org/x/sys`.
- **`gouring/wsfanout`**: a shared WebSocket writer for
  [gorilla/websocket](https://github.com/gorilla/websocket) connections.
  You keep reading as usual and call `Send` instead of `WriteMessage`.
  It works on every Unix. Its io_uring mode needs Linux 5.11 or newer.

## Results

Measured in [Drift](https://github.com/v3danth/free-chat), a chat server,
on Linux 7.2, with the server held to one core. The load test keeps the
crowd connected while 100 of them talk, one line every 2.5 s, and every
line goes to everyone (about 425,000 messages a second at 8,000 people).
A trial fails when 1% or more of the lines are lost or take over 5 s. Only
the write path changes between columns.

| People | A writer goroutine each | wsfanout, plain writes | wsfanout, io_uring |
|---|---|---|---|
| 8,000 | fails (6.7%) | **passes** (0%) | **passes** (0%) |
| CPU while holding 8,000 | 70-80% of the core | **35%** | 36% |
| Memory at 8,000 | 1.2 GB | **295 MB** | 290 MB |
| 10,000 | fails (3.6%) | **passes** (0.45%) | fails (47.6%) |

What this shows:

- **The gain is the single sender.** It removes a goroutine, a channel and
  a timer for every connection, which is most of the CPU and memory.
- **io_uring is not faster here.** A benchmark of 1,000 loopback sockets
  costs about 1.25 ms per round with a write per socket and about the same
  with io_uring: on Linux, entering the kernel is cheap, and the kernel's
  TCP work per send is most of the cost.
- **io_uring did worse under overload.** At 10,000 people, with the core
  saturated by people joining, the io_uring mode fell behind and dropped
  clients where plain writes held. Until that is understood and fixed,
  plain writes are the default (`Auto`) and io_uring is an experimental
  option (`Ring`).

## Use the WebSocket writer

```go
sender, err := wsfanout.New(wsfanout.Options{
	Separator: []byte("\n"), // join messages that wait together (optional)
})
if err != nil {
	return err // only Mode: wsfanout.Ring can fail (no io_uring here)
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
  leave together, one send per connection per pass.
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

## Use the ring directly (experimental)

The ring works and is tested, but see the results above before you use it
for speed.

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
- Both backends run the same tests.
- It was written for [Drift](https://github.com/v3danth/free-chat), a chat
  server, which can switch between it and a writer goroutine per
  connection (`SEND_MODE`). The numbers above come from Drift.

## License

MIT. See [LICENSE](LICENSE).
