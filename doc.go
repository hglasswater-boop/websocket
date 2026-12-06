// Package websocket implements the server side of RFC 6455 using nothing but the
// Go standard library. It exists for an Engine.IO / Socket.IO server: browsers
// connect to us and exchange text frames.
//
// Scope is deliberately narrow.
//
//   - Server only. Dialing out is not implemented; see Upgrade for the entry point.
//   - HTTP/1.1 upgrade requests only. The handshake takes ownership of the socket
//     with http.NewResponseController.Hijack, which an HTTP/2 stream does not
//     support; such a request is answered 500 and never becomes a WebSocket.
//     An origin policy is left to the caller, which has the request.
//   - No extensions. A frame with RSV1..RSV3 set is a protocol error (1002), so
//     permessage-deflate is neither offered nor accepted. Subprotocols are ignored
//     rather than selected, which RFC 6455 permits by omitting the header.
//   - Whole messages, not streams. ReadMessage joins fragments and returns one
//     message up to Options.MaxMessageBytes; a larger declared length is refused
//     with 1009 before payload bytes are read, and no allocation follows the
//     peer's claimed size.
//
// All blocking calls take a context.Context and stop when it ends. A read or
// write interrupted mid-frame leaves framing uncertain, so it terminates the
// connection instead of pretending the stream is intact. Writes may be called
// from several goroutines; they are serialized and each frame goes out whole.
//
// Behaviour that the reference implementation defines was measured against it
// rather than assumed: the reject codes for malformed frames, the close-code
// ranges accepted on the wire, and the exact bytes of the handshake response.
// Where this package differs, it says so next to the code - see DESIGN.md.
package websocket
