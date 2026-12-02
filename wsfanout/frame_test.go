package wsfanout

import (
	"bytes"
	"compress/flate"
	"io"
	"net/http/httptest"
	"testing"
)

// TestDeflateMatchesTheStandard checks a compressed payload is what
// permessage-deflate expects: with the tail added back, it inflates to the
// original. Small messages and control frames are never compressed.
func TestDeflateMatchesTheStandard(t *testing.T) {
	fw := newFrameWriter()
	payload := bytes.Repeat([]byte(`{"type":"presence","user":{"name":"asha"}}`), 200)
	frame := fw.appendFrame(nil, opText, payload, true, 2048)
	if frame[0] != 0x80|0x40|opText {
		t.Fatalf("header byte %#x, want FIN|RSV1|text", frame[0])
	}
	body := frame[2:]
	switch frame[1] {
	case 126:
		body = frame[4:]
	case 127:
		body = frame[10:]
	}
	got, err := io.ReadAll(flate.NewReader(io.MultiReader(bytes.NewReader(body), bytes.NewReader(deflateTail))))
	if err != nil && err != io.ErrUnexpectedEOF {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("inflated %d bytes, want %d", len(got), len(payload))
	}
	if small := fw.appendFrame(nil, opText, []byte("hi"), true, 2048); small[0] != 0x80|opText || small[1] != 2 {
		t.Fatalf("a small frame was deflated or mis-sized: % x", small)
	}
	if never := fw.appendFrame(nil, opText, payload, true, -1); never[0]&0x40 != 0 {
		t.Fatal("CompressFrom < 0 still deflated")
	}
}

// TestFrameLengths checks the three length encodings of RFC 6455 5.2.
func TestFrameLengths(t *testing.T) {
	fw := newFrameWriter()
	for _, n := range []int{0, 125, 126, 65535, 65536} {
		f := fw.appendFrame(nil, opText, make([]byte, n), false, -1)
		var head int
		switch {
		case n < 126:
			head = 2
		case n <= 65535:
			head = 4
		default:
			head = 10
		}
		if len(f) != head+n {
			t.Errorf("payload %d: frame %d bytes, want %d", n, len(f), head+n)
		}
	}
}

func TestOffersDeflate(t *testing.T) {
	for header, want := range map[string]bool{
		"permessage-deflate; client_max_window_bits": true,
		"x-webkit-deflate-frame, permessage-deflate": true,
		"Permessage-Deflate":                         false, // gorilla compares exactly
		"":                                           false,
	} {
		r := httptest.NewRequest("GET", "/ws", nil)
		if header != "" {
			r.Header.Set("Sec-WebSocket-Extensions", header)
		}
		if got := OffersDeflate(r); got != want {
			t.Errorf("OffersDeflate(%q) = %v, want %v", header, got, want)
		}
	}
}
