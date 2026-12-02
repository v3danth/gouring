package wsfanout

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"net/http"
	"strings"
)

// WebSocket opcodes (RFC 6455 section 5.2).
const (
	opText  = 0x1
	opClose = 0x8
	opPing  = 0x9
	opPong  = 0xA
)

// deflateLevel matches gorilla's default, so a client sees the same bytes
// whichever writes them.
const deflateLevel = 1

// deflateTail ends every sync-flushed block; permessage-deflate leaves it
// off the wire (RFC 7692 section 7.2.1).
var deflateTail = []byte{0x00, 0x00, 0xff, 0xff}

// frameWriter encodes server-to-client frames for the sender, which writes
// to the socket itself rather than through gorilla. One goroutine owns it,
// so the deflate state is reused without a pool.
type frameWriter struct {
	zw  *flate.Writer
	buf bytes.Buffer
}

func newFrameWriter() *frameWriter {
	fw := &frameWriter{}
	fw.zw, _ = flate.NewWriter(&fw.buf, deflateLevel) // a valid level cannot fail
	return fw
}

// appendFrame appends one complete, unfragmented frame to dst. A text
// payload of compressFrom bytes or more is deflated when deflate is set;
// control frames never are (RFC 7692 section 6.1). Server frames are not
// masked.
func (fw *frameWriter) appendFrame(dst []byte, op byte, payload []byte, deflate bool, compressFrom int) []byte {
	rsv1 := byte(0)
	if deflate && op == opText && compressFrom >= 0 && len(payload) >= compressFrom {
		payload, rsv1 = fw.deflate(payload), 0x40
	}
	dst = append(dst, 0x80|rsv1|op) // FIN: one frame per message
	switch n := len(payload); {
	case n < 126:
		dst = append(dst, byte(n))
	case n <= 0xFFFF:
		dst = append(dst, 126)
		dst = binary.BigEndian.AppendUint16(dst, uint16(n))
	default:
		dst = append(dst, 127)
		dst = binary.BigEndian.AppendUint64(dst, uint64(n))
	}
	return append(dst, payload...)
}

// deflate compresses p as one message with no context carried over, which
// is what gorilla offers (server_no_context_takeover). The result is valid
// until the next call.
func (fw *frameWriter) deflate(p []byte) []byte {
	fw.buf.Reset()
	fw.zw.Reset(&fw.buf)
	_, _ = fw.zw.Write(p) // writes to a bytes.Buffer cannot fail
	_ = fw.zw.Flush()
	return bytes.TrimSuffix(fw.buf.Bytes(), deflateTail)
}

// OffersDeflate reports whether a handshake offers permessage-deflate. A
// gorilla Upgrader with EnableCompression agrees whenever it is offered,
// so pass this to Attach as deflate. It compares the name exactly, as
// gorilla does; a header only a broken client would send can make the two
// disagree, which breaks that client's own connection and nobody else's.
func OffersDeflate(r *http.Request) bool {
	for _, header := range r.Header.Values("Sec-WebSocket-Extensions") {
		for ext := range strings.SplitSeq(header, ",") {
			name, _, _ := strings.Cut(ext, ";")
			if strings.TrimSpace(name) == "permessage-deflate" { // case-sensitive, like gorilla
				return true
			}
		}
	}
	return false
}
