# Implementation decisions

Source: PROMPT.md (main, blob 6dfa3531b2d3254e5e8bc2bd16d1f007d10e23da), issue #1.

- A bool cannot distinguish omitted from explicit false. `DefaultOptions()` returns the recommended automatic-pong defaults; an explicit `Options{}` has RespondToPing=false. This keeps the specified field and allows disabling it. `PingReceived` and `PongReceived` name what arrived and are only ever returned by ReadMessage; answering by hand goes through `WritePong`, and starting a keepalive through `WritePing`, so no call takes a name ending in "Received" as an instruction to send.
- Empty peer close payload is echoed empty; the synthetic code 1005 is never written. Invalid wire close codes follow the wsproto reserved-code rules; 1010 is accepted/echoed as required by the specification.
- Local close waits up to five seconds, bounded by caller context. Concurrent Close calls wait for the first operation. The reader and close handshake coordinate via a context-aware read gate. A canceled or failed in-flight read/write terminates the connection because framing may be partially consumed/written; cancellation before taking a gate does not terminate it. The caller must not concurrently call ReadMessage twice.
- Incoming over-limit declared lengths are rejected before reading the payload; accepted frames allocate only in proportion to received data. Nonminimal length encodings are rejected (RFC 6455 section 5.2).
- UTF-8 is validated as fragments arrive, so a malformed sequence inside an unfinished message closes at that frame rather than at FIN. One prefix is refused earlier than the reference interpreter does: ED A0, which cannot complete to a code point under any continuation. Same verdict, earlier close.
- While Close waits for the peer's closing frame it drops frames that are not a close. This side is already shutting down, so a pong has nobody left to read it and a message would arrive where no reader expects one.
- Upgrade validates before hijacking. An error after hijack closes the socket, since a reliable HTTP error cannot then be emitted. Additional headers cannot override handshake headers or negotiate extensions/subprotocols.
- Minimum module version is Go 1.23 (available local toolchain), with no newer features needed by target Go 1.27. Windows execution and target-version verification require those environments.
- A TCP reset while reading counts as an ended connection (io.EOF), the same as a clean close without a closing frame.
