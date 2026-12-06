package websocket

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"
)

// DefaultMaxMessageBytes is the default incoming message limit.
const DefaultMaxMessageBytes = 1_000_000

// Options configures a server connection.
type Options struct {
	// MaxMessageBytes limits incoming data messages; nonpositive values use the default.
	MaxMessageBytes int64
	// RespondToPing enables automatic pong replies. Use DefaultOptions for the default.
	RespondToPing bool
	// Header adds response headers after Sec-WebSocket-Accept.
	Header http.Header
}

// DefaultOptions returns the recommended options, including automatic pong replies.
func DefaultOptions() Options {
	return Options{MaxMessageBytes: DefaultMaxMessageBytes, RespondToPing: true}
}

// MessageType names what ReadMessage handed back: a complete data message, or,
// with Options.RespondToPing off, a control frame that arrived. It is not a set
// of things to send - use WritePing and WritePong for those, because a name
// ending in "Received" describes what came in, not what goes out.
type MessageType int

const (
	Text MessageType = iota
	Binary
	PingReceived
	PongReceived
)

// CloseCode is a WebSocket status code.
type CloseCode uint16

const (
	CloseCodeNormalClosure      CloseCode = 1000
	CloseCodeGoingAway          CloseCode = 1001
	CloseCodeProtocolError      CloseCode = 1002
	CloseCodeUnsupportedData    CloseCode = 1003
	CloseCodeNoStatusReceived   CloseCode = 1005
	CloseCodeAbnormalClosure    CloseCode = 1006
	CloseCodeInvalidPayload     CloseCode = 1007
	CloseCodePolicyViolation    CloseCode = 1008
	CloseCodeMessageTooBig      CloseCode = 1009
	CloseCodeMandatoryExtension CloseCode = 1010
	CloseCodeInternalError      CloseCode = 1011
	CloseCodeServiceRestart     CloseCode = 1012
	CloseCodeTryAgainLater      CloseCode = 1013
	CloseCodeBadGateway         CloseCode = 1014
	CloseCodeTLSHandshake       CloseCode = 1015
)

// CloseError reports a peer close or a locally detected protocol failure.
type CloseError struct {
	Code   CloseCode
	Reason string
}

func (e *CloseError) Error() string { return fmt.Sprintf("websocket close %d: %s", e.Code, e.Reason) }

// ErrInvalidCloseCode indicates a status code forbidden on the wire.
var ErrInvalidCloseCode = errors.New("websocket: invalid close code")

// Conn is a server-side WebSocket. Only one application goroutine may call
// ReadMessage at a time. Writes and the closing handshake are synchronized.
type Conn struct {
	net         net.Conn
	reader      *bufio.Reader
	opts        Options
	rg, wg      chan struct{}
	done        chan struct{}
	once        sync.Once
	closing     atomic.Bool
	sent        bool // protected by wg
	frag        byte // protected by rg; 0 means no fragmented message
	partial     []byte
	textChecked int // number of validated text bytes in partial
}

func newConn(n net.Conn, r *bufio.Reader, o Options) *Conn {
	if o.MaxMessageBytes <= 0 {
		o.MaxMessageBytes = DefaultMaxMessageBytes
	}
	o.Header = nil
	return &Conn{net: n, reader: r, opts: o, rg: make(chan struct{}, 1), wg: make(chan struct{}, 1), done: make(chan struct{})}
}
func (c *Conn) terminate() { c.once.Do(func() { c.net.Close(); close(c.done) }) }
func (c *Conn) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}
func (c *Conn) lock(ctx context.Context, g chan struct{}) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return net.ErrClosed
	case g <- struct{}{}:
		if e := ctx.Err(); e != nil {
			<-g
			return e
		}
		if c.closed() {
			<-g
			return net.ErrClosed
		}
		return nil
	}
}
func unlock(g chan struct{}) { <-g }

// withDeadline makes cancellation without a context deadline interrupt socket I/O.
// It waits for any running callback before clearing the deadline.
func withDeadline(ctx context.Context, set func(time.Time) error, op func() error) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	d, _ := ctx.Deadline()
	if e := set(d); e != nil {
		return e
	}
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = set(time.Now()); close(finished) })
	e := op()
	if !stop() {
		<-finished
	}
	_ = set(time.Time{})
	if ce := ctx.Err(); ce != nil {
		return ce
	}
	if e != nil && !d.IsZero() && !time.Now().Before(d) {
		var ne net.Error
		if errors.As(e, &ne) && ne.Timeout() {
			return context.DeadlineExceeded
		}
	}
	return e
}
func (c *Conn) write(ctx context.Context, op byte, p []byte) error {
	if e := c.lock(ctx, c.wg); e != nil {
		return e
	}
	defer unlock(c.wg)
	if op == 8 {
		if c.sent {
			return nil
		}
		c.closing.Store(true)
	} else if c.closing.Load() {
		return net.ErrClosed
	}
	e := withDeadline(ctx, c.net.SetWriteDeadline, func() error { return writeFrame(c.net, op, p) })
	if e != nil {
		c.terminate()
		return e
	}
	if op == 8 {
		c.sent = true
	}
	return nil
}

// WriteMessage sends one complete text or binary message. Control frames have
// their own calls: WritePing and WritePong.
func (c *Conn) WriteMessage(ctx context.Context, mt MessageType, data []byte) error {
	var op byte
	switch mt {
	case Text:
		op = 1
		if !utf8.Valid(data) {
			return errors.New("websocket: invalid UTF-8")
		}
	case Binary:
		op = 2
	default:
		return errors.New("websocket: not a message type to send")
	}
	return c.write(ctx, op, data)
}

// WritePing sends a ping frame. The peer answers with a pong, which ReadMessage
// reports as PongReceived when Options.RespondToPing is off; nothing here waits
// for that answer.
func (c *Conn) WritePing(ctx context.Context, payload []byte) error {
	return c.writeControl(ctx, 9, payload)
}

// WritePong answers a ping the application was handed. It is the manual half of
// Options.RespondToPing and has the same 125-byte payload limit.
func (c *Conn) WritePong(ctx context.Context, payload []byte) error {
	return c.writeControl(ctx, 10, payload)
}

// writeControl keeps control frames within the size RFC 6455 allows them. Once
// this side has begun closing there is nobody left to read an answer, so the
// ordinary write path refuses then too.
func (c *Conn) writeControl(ctx context.Context, op byte, payload []byte) error {
	if len(payload) > 125 {
		return errors.New("websocket: control payload too large")
	}
	return c.write(ctx, op, payload)
}
func validClose(code CloseCode) bool {
	switch code {
	case 1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014:
		return true
	default:
		return code >= 3000 && code <= 4999
	}
}
func parseClose(p []byte) (*CloseError, error) {
	if len(p) == 0 {
		return &CloseError{Code: 1005}, nil
	}
	if len(p) == 1 {
		return nil, bad(1002, "one-byte close payload")
	}
	code := CloseCode(binary.BigEndian.Uint16(p))
	if !validClose(code) {
		return nil, bad(1002, "invalid close code")
	}
	if !utf8.Valid(p[2:]) {
		return nil, bad(1007, "invalid close reason")
	}
	return &CloseError{code, string(p[2:])}, nil
}
func closePayload(code CloseCode, reason string) []byte {
	return append(binary.BigEndian.AppendUint16(nil, uint16(code)), reason...)
}
func (c *Conn) fail(ctx context.Context, e error) error {
	var pe *protocolError
	if errors.As(e, &pe) {
		_ = c.write(ctx, 8, closePayload(pe.code, ""))
		c.terminate()
		return &CloseError{pe.code, pe.reason}
	}
	c.terminate()
	if errors.Is(e, io.EOF) || errors.Is(e, io.ErrUnexpectedEOF) || errors.Is(e, io.ErrClosedPipe) || errors.Is(e, net.ErrClosed) || errors.Is(e, syscall.ECONNRESET) {
		return io.EOF
	}
	return e
}
func (c *Conn) next(ctx context.Context) (frame, error) {
	var f frame
	limit := c.opts.MaxMessageBytes - int64(len(c.partial))
	e := withDeadline(ctx, c.net.SetReadDeadline, func() error { var e error; f, e = readFrame(c.reader, limit); return e })
	return f, e
}
func (c *Conn) peerClose(ctx context.Context, p []byte) error {
	ce, e := parseClose(p)
	if e != nil {
		return c.fail(ctx, e)
	}
	_ = c.write(ctx, 8, p)
	c.terminate()
	return ce
}

// validateTextPrefix reports how much of p is settled and whether anything in it
// is already known to be malformed. A complete-but-invalid sequence is refused on
// the spot; a tail that stops in the middle of one is accepted only while
// fragments are still expected, and the whole message is checked again at FIN.
//
// One place is stricter than the reference interpreter on purpose: it refuses the
// two-byte prefix ED A0 now, where Python waits for the third byte. Nothing can
// follow ED A0 and form a valid rune - those code points are surrogates, excluded
// from UTF-8 - so this only moves the close earlier, never changes which streams
// are accepted.
func validateTextPrefix(p []byte, final bool) (int, bool) {
	if final {
		return len(p), utf8.Valid(p)
	}
	i := 0
	for i < len(p) {
		if !utf8.FullRune(p[i:]) {
			return i, true
		}
		r, n := utf8.DecodeRune(p[i:])
		if r == utf8.RuneError && n == 1 {
			return i, false
		}
		i += n
	}
	return i, true
}
func (c *Conn) checkPartialText(final bool) bool {
	if c.frag != 1 {
		return true
	}
	n, ok := validateTextPrefix(c.partial[c.textChecked:], final)
	c.textChecked += n
	return ok
}

// ReadMessage returns one complete data message, joining fragments. With
// automatic pong disabled, it also returns control frames as MessageType values.
// Concurrent application calls to ReadMessage are unsupported.
func (c *Conn) ReadMessage(ctx context.Context) (MessageType, []byte, error) {
	if e := c.lock(ctx, c.rg); e != nil {
		return Text, nil, e
	}
	defer unlock(c.rg)
	for {
		f, e := c.next(ctx)
		if e != nil {
			return Text, nil, c.fail(ctx, e)
		}
		switch f.op {
		case 8:
			return Text, nil, c.peerClose(ctx, f.data)
		case 9, 10:
			if !c.opts.RespondToPing {
				if f.op == 9 {
					return PingReceived, f.data, nil
				}
				return PongReceived, f.data, nil
			}
			if f.op == 9 && !c.closing.Load() {
				if e = c.write(ctx, 10, f.data); e != nil && !c.closing.Load() {
					return Text, nil, e
				}
			}
			continue
		case 0:
			if c.frag == 0 {
				return Text, nil, c.fail(ctx, bad(1002, "unexpected continuation"))
			}
			c.partial = append(c.partial, f.data...)
			if !c.checkPartialText(f.fin) {
				return Text, nil, c.fail(ctx, bad(1007, "invalid UTF-8"))
			}
			if !f.fin {
				continue
			}
			f.op = c.frag
			f.data = c.partial
			c.frag = 0
			c.partial = nil
			c.textChecked = 0
			if f.op == 1 {
				return Text, f.data, nil
			}
			return Binary, f.data, nil
		case 1, 2:
			if c.frag != 0 {
				return Text, nil, c.fail(ctx, bad(1002, "new data during fragmentation"))
			}
			if !f.fin {
				c.frag = f.op
				c.partial = f.data
				if !c.checkPartialText(false) {
					return Text, nil, c.fail(ctx, bad(1007, "invalid UTF-8"))
				}
				continue
			}
		}
		if f.op == 1 {
			if !utf8.Valid(f.data) {
				return Text, nil, c.fail(ctx, bad(1007, "invalid UTF-8"))
			}
			return Text, f.data, nil
		}
		return Binary, f.data, nil
	}
}

// Close sends a closing frame and waits for the peer's closing frame, at most
// five seconds and never past the context deadline. It always closes the socket.
func (c *Conn) Close(ctx context.Context, code CloseCode, reason string) error {
	if c.closed() {
		return nil
	}
	if !validClose(code) {
		return ErrInvalidCloseCode
	}
	if len(reason) > 123 || !utf8.ValidString(reason) {
		return errors.New("websocket: invalid close reason")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if !c.closing.CompareAndSwap(false, true) {
		select {
		case <-c.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer c.terminate()
	if e := c.write(ctx, 8, closePayload(code, reason)); e != nil {
		if c.closed() && errors.Is(e, net.ErrClosed) {
			return nil
		}
		return e
	}
	if e := c.lock(ctx, c.rg); e != nil {
		if c.closed() {
			return nil
		}
		return e
	}
	defer unlock(c.rg)
	// Anything that is not a close frame is dropped here. This side has already
	// begun closing, so a pong would reach a peer that is on its way out, and no
	// message can be handed to the application - whoever calls Close is not the
	// reader. A close with an unusable code is refused just as ReadMessage would.
	for {
		f, e := c.next(ctx)
		if e != nil {
			return c.fail(ctx, e)
		}
		if f.op == 8 {
			_, e = parseClose(f.data)
			if e != nil {
				return c.fail(ctx, e)
			}
			return nil
		}
	}
}
