package websocket

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func masked(op byte, p []byte) []byte {
	h := []byte{op}
	n := len(p)
	switch {
	case n <= 125:
		h = append(h, 0x80|byte(n))
	case n <= 65535:
		h = append(h, 0xfe, byte(n>>8), byte(n))
	default:
		h = append(h, 0xff)
		h = binary.BigEndian.AppendUint64(h, uint64(n))
	}
	k := []byte{1, 2, 3, 4}
	h = append(h, k...)
	for i, b := range p {
		h = append(h, b^k[i%4])
	}
	return h
}
func TestFrames(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
		code CloseCode
	}{
		{"unmasked", []byte{0x81, 0}, 1002}, {"fragmented control", masked(0x09, nil), 1002}, {"long control", masked(0x89, make([]byte, 126)), 1002}, {"RSV1", masked(0xc1, nil), 1002}, {"RSV2", masked(0xa1, nil), 1002}, {"RSV3", masked(0x91, nil), 1002}, {"opcode", masked(0x87, nil), 1002}, {"huge high bit", []byte{0x81, 0xff, 0x80, 0, 0, 0, 0, 0, 0, 0}, 1002}, {"nonminimal", []byte{0x81, 0xfe, 0, 1}, 1002},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := readFrame(bytes.NewReader(tc.wire), 1000000)
			var pe *protocolError
			if !errors.As(err, &pe) || pe.code != tc.code {
				t.Fatalf("%v", err)
			}
		})
	}
	for _, n := range []int{0, 2, 125, 126, 65535, 65536} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			p := bytes.Repeat([]byte{0xa7}, n)
			f, e := readFrame(bytes.NewReader(masked(0x82, p)), int64(n))
			if e != nil || !f.fin || f.op != 2 || !bytes.Equal(f.data, p) {
				t.Fatalf("frame: %v", e)
			}
			var b bytes.Buffer
			if e = writeFrame(&b, 2, p); e != nil {
				t.Fatal(e)
			}
			w := b.Bytes()
			head := 2
			if n > 125 {
				head = 4
			}
			if n > 65535 {
				head = 10
			}
			if w[0] != 0x82 || w[1]&0x80 != 0 || !bytes.Equal(w[head:], p) {
				t.Fatal("bad encoding")
			}
			switch head {
			case 2:
				if int(w[1]) != n {
					t.Fatal("length")
				}
			case 4:
				if w[1] != 126 || int(binary.BigEndian.Uint16(w[2:4])) != n {
					t.Fatal("length")
				}
			case 10:
				if w[1] != 127 || binary.BigEndian.Uint64(w[2:10]) != uint64(n) {
					t.Fatal("length")
				}
			}
		})
	}
}
func pair(t *testing.T, auto bool) (*Conn, net.Conn, context.Context) {
	t.Helper()
	a, b := net.Pipe()
	c := newConn(a, bufio.NewReader(a), Options{RespondToPing: auto})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(func() { cancel(); a.Close(); b.Close() })
	b.SetDeadline(time.Now().Add(3 * time.Second))
	return c, b, ctx
}
func send(t *testing.T, b net.Conn, p []byte) {
	t.Helper()
	go func() {
		if _, e := b.Write(p); e != nil && !errors.Is(e, io.ErrClosedPipe) {
			t.Error(e)
		}
	}()
}
func TestMessage(t *testing.T) {
	for _, auto := range []bool{true, false} {
		t.Run(fmt.Sprint(auto), func(t *testing.T) {
			c, b, ctx := pair(t, auto)
			go func() {
				b.Write(masked(1, []byte{0xe2}))
				b.Write(masked(0x89, []byte("p!")))
				if auto {
					v := make([]byte, 4)
					if _, e := io.ReadFull(b, v); e != nil || !bytes.Equal(v, []byte{0x8a, 2, 'p', '!'}) {
						t.Errorf("pong %x %v", v, e)
					}
				}
				b.Write(masked(0x80, []byte{0x82, 0xac}))
				b.Write(masked(0x81, []byte("hi")))
			}()
			if !auto {
				mt, p, e := c.ReadMessage(ctx)
				if mt != PingReceived || string(p) != "p!" || e != nil {
					t.Fatalf("ping %v %q %v", mt, p, e)
				}
			}
			for _, want := range []string{"€", "hi"} {
				mt, p, e := c.ReadMessage(ctx)
				if mt != Text || string(p) != want || e != nil {
					t.Fatalf("%v %q %v", mt, p, e)
				}
			}
		})
	}
}
func TestInvalidMessages(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
		code CloseCode
	}{
		{"continuation", masked(0x80, nil), 1002}, {"new data during fragmentation", append(masked(1, nil), masked(0x82, nil)...), 1002}, {"close one", masked(0x88, []byte{1}), 1002}, {"close 1005", masked(0x88, []byte{3, 237}), 1002}, {"close 1006", masked(0x88, []byte{3, 238}), 1002}, {"close invalid reason", masked(0x88, []byte{3, 232, 0xff}), 1007}, {"overlong", masked(0x81, []byte{0xc0, 0xaf}), 1007}, {"surrogate", masked(0x81, []byte{0xed, 0xa0, 0x80}), 1007}, {"above maximum", masked(0x81, []byte{0xf4, 0x90, 0x80, 0x80}), 1007}, {"truncated", masked(0x81, []byte{0xe2, 0x82}), 1007}, {"bad continuation", masked(0x81, []byte{0xe2, 0x41, 0x80}), 1007}, {"too big", []byte{0x81, 0xff, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, 1009},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, b, ctx := pair(t, true)
			go func() {
				b.Write(tc.wire)
				v := make([]byte, 4)
				if _, e := io.ReadFull(b, v); e != nil || v[0] != 0x88 || v[1] != 2 || CloseCode(binary.BigEndian.Uint16(v[2:])) != tc.code {
					t.Errorf("close %x %v", v, e)
				}
			}()
			_, _, e := c.ReadMessage(ctx)
			var ce *CloseError
			if !errors.As(e, &ce) || ce.Code != tc.code {
				t.Fatalf("%v", e)
			}
		})
	}
}
func TestPeerClose(t *testing.T) {
	for _, p := range [][]byte{nil, {3, 232, 'b', 'y', 'e'}, {11, 184}} {
		c, b, ctx := pair(t, true)
		go func() {
			b.Write(masked(0x88, p))
			v := make([]byte, 2+len(p))
			if _, e := io.ReadFull(b, v); e != nil || !bytes.Equal(v, append([]byte{0x88, byte(len(p))}, p...)) {
				t.Errorf("echo %x %v", v, e)
			}
		}()
		_, _, e := c.ReadMessage(ctx)
		var ce *CloseError
		want := CloseCode(1005)
		reason := ""
		if len(p) > 0 {
			want = CloseCode(binary.BigEndian.Uint16(p))
			reason = string(p[2:])
		}
		if !errors.As(e, &ce) || ce.Code != want || ce.Reason != reason {
			t.Fatalf("%v", e)
		}
	}
}
func TestLocalClose(t *testing.T) {
	c, b, ctx := pair(t, true)
	if e := c.Close(ctx, 1005, ""); !errors.Is(e, ErrInvalidCloseCode) {
		t.Fatal(e)
	}
	go func() {
		v := make([]byte, 4)
		if _, e := io.ReadFull(b, v); e != nil || !bytes.Equal(v, []byte{0x88, 2, 3, 232}) {
			t.Errorf("close %x %v", v, e)
		}
		b.Write(masked(0x88, []byte{3, 232}))
	}()
	if e := c.Close(ctx, 1000, ""); e != nil {
		t.Fatal(e)
	}
	if e := c.Close(ctx, 1000, ""); e != nil {
		t.Fatal(e)
	}
	if e := c.WriteMessage(ctx, Text, nil); e == nil {
		t.Fatal("write after close")
	}
}
func TestCancel(t *testing.T) {
	for _, write := range []bool{false, true} {
		c, _, _ := pair(t, true)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			if write {
				done <- c.WriteMessage(ctx, Text, []byte("hi"))
			} else {
				_, _, e := c.ReadMessage(ctx)
				done <- e
			}
		}()
		time.Sleep(10 * time.Millisecond)
		cancel()
		select {
		case e := <-done:
			if !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
		case <-time.After(time.Second):
			t.Fatal("blocked")
		}
	}
}
func TestConcurrentWrite(t *testing.T) {
	c, b, ctx := pair(t, true)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if e := c.WriteMessage(ctx, Binary, bytes.Repeat([]byte{byte(i)}, 256)); e != nil {
				t.Error(e)
			}
		}(i)
	}
	seen := map[byte]bool{}
	for i := 0; i < 16; i++ {
		v := make([]byte, 260)
		if _, e := io.ReadFull(b, v); e != nil {
			t.Fatal(e)
		}
		if !bytes.Equal(v[:4], []byte{0x82, 126, 1, 0}) || !bytes.Equal(v[4:], bytes.Repeat(v[4:5], 256)) || seen[v[4]] {
			t.Fatal("interleaved frames")
		}
		seen[v[4]] = true
	}
	wg.Wait()
}
func TestEOF(t *testing.T) {
	c, b, ctx := pair(t, true)
	b.Close()
	_, _, e := c.ReadMessage(ctx)
	if !errors.Is(e, io.EOF) {
		t.Fatal(e)
	}
}
func TestHandshake(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, e := Upgrade(r.Context(), w, r, DefaultOptions())
		if e == nil {
			c.terminate()
		}
	}))
	defer s.Close()
	for _, version := range []string{"13", "12"} {
		b, e := net.Dial("tcp", strings.TrimPrefix(s.URL, "http://"))
		if e != nil {
			t.Fatal(e)
		}
		b.SetDeadline(time.Now().Add(time.Second))
		fmt.Fprintf(b, "GET / HTTP/1.1\r\nHost: example.com\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: %s\r\n\r\n", version)
		r := bufio.NewReader(b)
		var h strings.Builder
		for {
			l, e := r.ReadString('\n')
			if e != nil {
				t.Fatal(e)
			}
			h.WriteString(l)
			if l == "\r\n" {
				break
			}
		}
		b.Close()
		if version == "13" {
			want := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"
			if h.String() != want {
				t.Fatalf("%q", h.String())
			}
		} else if !strings.HasPrefix(h.String(), "HTTP/1.1 400") || !strings.Contains(h.String(), "Sec-Websocket-Version: 13\r\n") {
			t.Fatal(h.String())
		}
	}
}

func TestHugeTruncatedFrame(t *testing.T) {
	wire := []byte{0x81, 0xff, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1, 2, 3, 4, 'a' ^ 1}
	f, e := readFrame(bytes.NewReader(wire), 1<<63-1)
	if !errors.Is(e, io.ErrUnexpectedEOF) || string(f.data) != "a" || cap(f.data) > 4096 {
		t.Fatalf("payload len=%d cap=%d err=%v", len(f.data), cap(f.data), e)
	}
}
func TestUTF8Boundaries(t *testing.T) {
	for _, s := range []string{"\x00", "\x7f", "\u0080", "\u07ff", "\u0800", "\ud7ff", "\ue000", "\uffff", "\U00010000", "\U0010ffff", "\ufffd"} {
		for i := 0; i <= len(s); i++ {
			n, ok := validateTextPrefix([]byte(s[:i]), false)
			if !ok {
				t.Fatalf("prefix %x", s[:i])
			}
			if _, ok = validateTextPrefix([]byte(s[n:]), true); !ok {
				t.Fatalf("tail %x", s[n:])
			}
		}
	}
	c, b, ctx := pair(t, true)
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.Write(masked(1, []byte{0xff}))
		v := make([]byte, 4)
		if _, e := io.ReadFull(b, v); e != nil || !bytes.Equal(v, []byte{0x88, 2, 3, 239}) {
			t.Errorf("invalid fragment: %x %v", v, e)
		}
	}()
	_, _, e := c.ReadMessage(ctx)
	var ce *CloseError
	if !errors.As(e, &ce) || ce.Code != 1007 {
		t.Fatal(e)
	}
	<-done
}
func TestHandshakeInvalid(t *testing.T) {
	for _, field := range []string{"method", "upgrade", "connection", "key", "duplicate key", "header injection"} {
		t.Run(field, func(t *testing.T) {
			r := httptest.NewRequest("GET", "http://example.com/", nil)
			r.Header.Set("Upgrade", "websocket")
			r.Header.Set("Connection", "Upgrade")
			r.Header.Set("Sec-WebSocket-Version", "13")
			r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
			o := DefaultOptions()
			switch field {
			case "method":
				r.Method = "POST"
			case "upgrade":
				r.Header.Del("Upgrade")
			case "connection":
				r.Header.Del("Connection")
			case "key":
				r.Header.Set("Sec-WebSocket-Key", "bad")
			case "duplicate key":
				r.Header.Add("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
			case "header injection":
				o.Header = http.Header{"X-Test": {"one\r\ntwo"}}
			}
			w := httptest.NewRecorder()
			c, e := Upgrade(context.Background(), w, r, o)
			if c != nil || e == nil || w.Code != 400 {
				t.Fatalf("%v %v %d", c, e, w.Code)
			}
		})
	}
}
func closeBytes(code uint16, reason string) []byte {
	return append(binary.BigEndian.AppendUint16(nil, code), reason...)
}

// TestWireCloseCodes holds the ranges that may appear on the wire. The expected
// values are what wsproto 1.3.2 answered on the app host's CPython 3.11.9 when
// the same frames were fed to it: the codes under 1000, the unassigned reserved
// ones, and everything above 4999 came back as 1002, while 3000 and 4999 were
// delivered untouched. A refused code is answered with our own close, an accepted
// one is echoed, so comparing the frame we wrote against want covers both paths.
func TestWireCloseCodes(t *testing.T) {
	for _, tc := range []struct {
		name string
		code uint16
		want CloseCode
	}{
		{"undefined", 0, 1002},
		{"below the defined range", 999, 1002},
		{"unassigned reserved", 1004, 1002},
		{"reserved for future", 1016, 1002},
		{"reserved for extensions", 2000, 1002},
		{"past the application range", 5000, 1002},
		{"application range low", 3000, 3000},
		{"application range high", 4999, 4999},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, b, ctx := pair(t, true)
			done := make(chan struct{})
			go func() {
				defer close(done)
				b.Write(masked(0x88, closeBytes(tc.code, "")))
				v := make([]byte, 4)
				if _, e := io.ReadFull(b, v); e != nil {
					t.Errorf("no close written: %v", e)
					return
				}
				got := CloseCode(binary.BigEndian.Uint16(v[2:]))
				if v[0] != 0x88 || v[1] != 2 || got != tc.want {
					t.Errorf("wrote %x, want close %d", v, tc.want)
				}
			}()
			_, _, e := c.ReadMessage(ctx)
			var ce *CloseError
			if !errors.As(e, &ce) || ce.Code != tc.want {
				t.Fatalf("%v, want %d", e, tc.want)
			}
			<-done
		})
	}
}

// TestPartialUTF8Prefixes is the other half of that measurement: feeding one
// unfinished text frame to wsproto told us which truncated tails it keeps
// buffering and which it rejects on the spot. Everything here agrees with the
// reference except "surrogate prefix", where we stop at two bytes instead of
// three - see validateTextPrefix for why that cannot change the outcome.
func TestPartialUTF8Prefixes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bytes []byte
		ok    bool
	}{
		{"lead of a three byte rune", []byte{0xe2}, true},
		{"three byte rune prefix", []byte{0xe1, 0x80}, true},
		{"four byte rune prefix", []byte{0xf0, 0x90}, true},
		{"surrogate prefix", []byte{0xed, 0xa0}, false},
		{"bad continuation after lead", []byte{0xe2, 0x41}, false},
		{"invalid start byte", []byte{0xff}, false},
		{"overlong prefix", []byte{0xe0, 0x80}, false},
		{"prefix above the maximum", []byte{0xf4, 0x90}, false},
		{"forbidden lead", []byte{0xc0}, false},
		{"forbidden lead with tail", []byte{0xc1, 0x80}, false},
		{"lead past four bytes", []byte{0xf5}, false},
		{"continuation without a lead", []byte{0x80}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := validateTextPrefix(tc.bytes, false); ok != tc.ok {
				t.Errorf("%x accepted=%v, want %v", tc.bytes, ok, tc.ok)
			}
		})
	}
}

// TestWriteControlFrames covers the calls that answer a ping by hand and keeps
// control payloads within the size the protocol gives them.
func TestWriteControlFrames(t *testing.T) {
	c, b, ctx := pair(t, false)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, want := range [][]byte{{0x89, 2, 'p', '!'}, {0x8a, 2, 'q', '?'}} {
			v := make([]byte, 4)
			if _, e := io.ReadFull(b, v); e != nil || !bytes.Equal(v, want) {
				t.Errorf("control frame %x (%v), want %x", v, e, want)
				return
			}
		}
	}()
	if e := c.WritePing(ctx, []byte("p!")); e != nil {
		t.Fatal(e)
	}
	if e := c.WritePong(ctx, []byte("q?")); e != nil {
		t.Fatal(e)
	}
	if e := c.WritePing(ctx, bytes.Repeat([]byte{'x'}, 126)); !strings.Contains(e.Error(), "control payload") {
		t.Fatalf("oversized ping: %v", e)
	}
	if e := c.WriteMessage(ctx, PingReceived, []byte("no")); e == nil {
		t.Fatal("a received frame type must not name something to send")
	}
	<-done
}

// TestControlAfterClose states that once this side has begun closing there is no
// point sending control frames any more.
func TestControlAfterClose(t *testing.T) {
	c, b, ctx := pair(t, true)
	go func() {
		v := make([]byte, 4)
		_, _ = io.ReadFull(b, v)
		b.Write(masked(0x88, closeBytes(1000, "")))
	}()
	if e := c.Close(ctx, 1000, ""); e != nil {
		t.Fatal(e)
	}
	if e := c.WritePong(ctx, []byte("late")); e == nil {
		t.Fatal("writing after closing must fail")
	}
}
func TestFragmentLimit(t *testing.T) {
	c, b, ctx := pair(t, true)
	c.opts.MaxMessageBytes = 4
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.Write(masked(1, []byte("abc")))
		b.Write([]byte{0x80, 0x82})
		v := make([]byte, 4)
		if _, e := io.ReadFull(b, v); e != nil || !bytes.Equal(v, []byte{0x88, 2, 3, 241}) {
			t.Errorf("limit close: %x %v", v, e)
		}
	}()
	_, _, e := c.ReadMessage(ctx)
	var ce *CloseError
	if !errors.As(e, &ce) || ce.Code != 1009 {
		t.Fatal(e)
	}
	<-done
}
