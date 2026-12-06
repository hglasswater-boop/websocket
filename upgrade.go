package websocket

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

func token(h http.Header, key, want string) bool {
	for _, v := range h.Values(key) {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), want) {
				return true
			}
		}
	}
	return false
}
func single(h http.Header, key string) string {
	vs := h.Values(key)
	if len(vs) != 1 {
		return ""
	}
	return strings.TrimSpace(vs[0])
}
func headerNameOK(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(b))) {
			return false
		}
	}
	return true
}
func extraHeaders(h http.Header) error {
	for k, vs := range h {
		switch strings.ToLower(k) {
		case "upgrade", "connection", "sec-websocket-accept", "sec-websocket-extensions", "sec-websocket-protocol", "sec-websocket-version", "content-length", "transfer-encoding":
			return errors.New("websocket: reserved response header")
		}
		if !headerNameOK(k) {
			return errors.New("websocket: invalid response header name")
		}
		for _, v := range vs {
			for i := 0; i < len(v); i++ {
				if v[i] < 32 && v[i] != '\t' || v[i] == 127 {
					return errors.New("websocket: invalid response header value")
				}
			}
		}
	}
	return nil
}

// Upgrade validates an RFC 6455 handshake and takes ownership of the socket.
// The caller is responsible for origin policy. Errors after hijacking close the
// socket, because a normal HTTP error response is no longer possible.
func Upgrade(ctx context.Context, w http.ResponseWriter, r *http.Request, opts Options) (*Conn, error) {
	reject := func(status int, msg string) (*Conn, error) { http.Error(w, msg, status); return nil, errors.New(msg) }
	if e := ctx.Err(); e != nil {
		http.Error(w, "request canceled", http.StatusRequestTimeout)
		return nil, e
	}
	if single(r.Header, "Sec-WebSocket-Version") != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		return reject(400, "unsupported WebSocket version")
	}
	key := single(r.Header, "Sec-WebSocket-Key")
	decoded, e := base64.StdEncoding.Strict().DecodeString(key)
	if r.Method != "GET" || r.ProtoMajor != 1 || r.ProtoMinor < 1 || r.Host == "" || !token(r.Header, "Connection", "Upgrade") || !token(r.Header, "Upgrade", "websocket") || e != nil || len(decoded) != 16 || strings.ContainsAny(key, "\r\n") {
		return reject(400, "invalid WebSocket handshake")
	}
	if e := extraHeaders(opts.Header); e != nil {
		return reject(400, e.Error())
	}
	sum := sha1.Sum([]byte(key + websocketGUID))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	n, rw, e := http.NewResponseController(w).Hijack()
	if e != nil {
		return reject(500, "cannot hijack HTTP connection")
	}
	if e = n.SetDeadline(time.Time{}); e != nil {
		n.Close()
		return nil, e
	}
	e = withDeadline(ctx, n.SetWriteDeadline, func() error {
		if _, e := fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n", accept); e != nil {
			return e
		}
		if e := opts.Header.Write(rw); e != nil {
			return e
		}
		if _, e := rw.WriteString("\r\n"); e != nil {
			return e
		}
		return rw.Flush()
	})
	if e != nil {
		n.Close()
		return nil, e
	}
	return newConn(n, rw.Reader, opts), nil
}
