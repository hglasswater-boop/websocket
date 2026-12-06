package websocket

import (
	"encoding/binary"
	"io"
)

type frame struct {
	fin  bool
	op   byte
	data []byte
}
type protocolError struct {
	code   CloseCode
	reason string
}

func (e *protocolError) Error() string        { return e.reason }
func bad(code CloseCode, reason string) error { return &protocolError{code, reason} }

// readFrame checks the declared size before reading or allocating payload bytes.
func readFrame(r io.Reader, limit int64) (frame, error) {
	var f frame
	var h [8]byte
	if _, e := io.ReadFull(r, h[:2]); e != nil {
		return f, e
	}
	f.fin = h[0]&0x80 != 0
	f.op = h[0] & 15
	if h[0]&0x70 != 0 || h[1]&0x80 == 0 {
		return f, bad(1002, "reserved bits or missing mask")
	}
	switch f.op {
	case 0, 1, 2, 8, 9, 10:
	default:
		return f, bad(1002, "unknown opcode")
	}
	n := uint64(h[1] & 127)
	control := f.op >= 8
	if control && (!f.fin || n > 125) {
		return f, bad(1002, "invalid control frame")
	}
	switch n {
	case 126:
		if _, e := io.ReadFull(r, h[:2]); e != nil {
			return f, e
		}
		n = uint64(binary.BigEndian.Uint16(h[:2]))
		if n < 126 {
			return f, bad(1002, "nonminimal length")
		}
	case 127:
		if _, e := io.ReadFull(r, h[:]); e != nil {
			return f, e
		}
		n = binary.BigEndian.Uint64(h[:])
		if n>>63 != 0 || n < 65536 {
			return f, bad(1002, "invalid 64-bit length")
		}
	}
	if !control && n > uint64(limit) {
		return f, bad(1009, "message too large")
	}
	var mask [4]byte
	if _, e := io.ReadFull(r, mask[:]); e != nil {
		return f, e
	}
	var buf [4096]byte
	for left := n; left > 0; {
		size := min(left, uint64(len(buf)))
		got, e := io.ReadFull(r, buf[:int(size)])
		for i := 0; i < got; i++ {
			buf[i] ^= mask[(n-left+uint64(i))%4]
		}
		f.data = append(f.data, buf[:got]...)
		left -= uint64(got)
		if e != nil {
			return f, e
		}
	}
	return f, nil
}
func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, e := w.Write(p)
		if e != nil {
			return e
		}
		if n <= 0 || n > len(p) {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
func writeFrame(w io.Writer, op byte, p []byte) error {
	var h [10]byte
	h[0] = 0x80 | op
	n := len(p)
	size := 2
	switch {
	case n <= 125:
		h[1] = byte(n)
	case n <= 65535:
		h[1] = 126
		binary.BigEndian.PutUint16(h[2:4], uint16(n))
		size = 4
	default:
		h[1] = 127
		binary.BigEndian.PutUint64(h[2:], uint64(n))
		size = 10
	}
	if e := writeAll(w, h[:size]); e != nil {
		return e
	}
	return writeAll(w, p)
}
