# Go 実装のための指示書（RFC 6455 サーバー側 WebSocket）

このファイルが仕様です。このとおりに Go のコード一式を書いてください。
出力はファイル単位で、各自の先頭に `// path` を示す見出しを付けてください（こちらでファイルに分けます）。

## 前提

- 言語は Go。モジュールパスは `github.com/hglasswater-boop/websocket`、package 名は `websocket`。
- import は **標準ライブラリだけ**。`golang.org/x/...` を含む外部依存を一切追加しないこと。
- 対象ツールチェーンは Go 1.27。ただし `go vet` と `go test` が通りさえすれば新しい機能は使わなくてよい。cgo・assembly・`unsafe` は使わない。
- コメントと doc comment は英語。RFC の節番号を引用してよい。プレースホルダや `TODO` を残さない。
- このライブラリは Engine.IO / Socket.IO のサーバ（ブラウザが接続してくる方向）の上で使われます。**データはほぼ text frame** です。

## 公開 API（この形で）

```go
// Upgrade は r の WebSocket Upgrade を成立させ、接続を引き受ける。
// 失敗したときは HTTP のエラーを書いたうえで nil, err を返す。
func Upgrade(ctx context.Context, w http.ResponseWriter, r *http.Request, opts Options) (*Conn, error)

type Options struct {
	// 受けるメッセージ一の上限。0 か負なら DefaultMaxMessageBytes。
	// 超えた接続は CloseCodeMessageTooBig で閉じる。
	MaxMessageBytes int64
	// true（既定）のあいだ、ping frame を受け取った読み取り側が自動で pong を返す。
	// false のときは PingReceived / PongReceived を ReadMessage に返させる。
	RespondToPing bool
	// 101 の応答に添える追加ヘッダ（Cookie を返す等）。 nil でなし。
	Header http.Header
}

const DefaultMaxMessageBytes = 1_000_000 // Engine.IO の maxPayload と同じ

type MessageType int

const (
	Text MessageType = iota // 0x1
	Binary                  // 0x2
)

// ReadMessage はデータメッセージを一つ読む。fragmented でも結合して返す。
// 読み取り中に制御フレームが出たら、RespondToPing に従って処理する。
// 相手が close を送ってきたときは *CloseError を返す。
// TCP が close frame なしで切れたときは io.EOF を返す。
func (c *Conn) ReadMessage(ctx context.Context) (MessageType, []byte, error)

// WriteMessage は一つのメッセージを送る。内部で直列化するので、
// 複数の goroutine から同時に書いても順序はロックを取った順になる。
func (c *Conn) WriteMessage(ctx context.Context, mt MessageType, data []byte) error

// Close は closing handshake を行い、ソケットを閉じる。
// 既に閉じていれば nil。ctx の取消を待つ。
func (c *Conn) Close(ctx context.Context, code CloseCode, reason string) error

type CloseCode uint16 // RFC 6455 §7.4 の数値

// 相手が送ってきた close を表す。io.EOF などと同じように errors.As で取る。
type CloseError struct {
	Code   CloseCode
	Reason string
}

// 送信に使えないコード（1005, 1006 など）を Close に渡したときのエラー。
var ErrInvalidCloseCode = errors.New("...")
```

`PingReceived` / `PongReceived` のような読み取り結果の型をどう表すかは任せるが、**公開する型と関数は上のとおり**に保ってください。

## 守る挙動 — 実測基準

下の表は、本番と同じ venv（python-engineio 4.13.1 / wsproto 1.3.2）で `wsproto` に直接流して取った反応です。
Go の実装も **close code を同じにする**こと。reason の文字列までは問わず、close を送るかどうかと code が一致すればよい。

| 受け取ったもの | 実測の反応 | Go ですること |
| --- | --- | --- |
| mask された text frame（FIN=1） | `TextMessage(data='hi', message_finished=True)` | メッセージとして渡す |
| mask の無い data frame | close **1002** | 1002 で閉じる |
| control frame を FIN=0 で | close **1002** | 1002 |
| control frame の payload が 125 バイト超 | close **1002** | 1002 |
| text の本文が不正な UTF-8 | close **1007** | 1007 |
| RSV1（または 2, 3）が立っている（拡張を negotiate していない） | close **1002** | 1002 |
| 未知の opcode（例 0x7） | close **1002** | 1002 |
| continuation がメッセージ開始なしで来た | close **1002** | 1002 |
| 同じ接続に data frame が連続する | それぞれ別のメッセージとして届く | そのまま別々に返す |
| fragmented message の途中で ping | ping を先に届け、続きで message を完成させる | 自動応答してから続きを読む |
| close: code=1000 + reason | code と reason をそのまま届ける | `CloseError{1000, "bye"}` |
| close: payload 空 | code **1005**、reason なし | `CloseError{1005, ""}` |
| close: payload が 1 バイトだけ | close **1002** | 1002 |
| close: code=3000 + reason なし | そのまま 3000 を届ける | 通す |
| close: code=1005 を相手が送った | close **1002**（自分側専用のコードは受けない） | 1002 |
| close: reason が不正な UTF-8 | close **1007** | 1007 |

送信側（サーバが出すフレーム）は次を実測で確認しています。これも同じにしてください。

- サーバのフレームは **mask しない**。
- payload 長は 125 まで 1 バイト、65535 まで `126` + 2 バイト big-endian、それ以上は `127` + 8 バイト big-endian。
  - 例: text "hi" → `81 02 68 69`、bytes `\x00\x01` → `82 02 00 01`、ping "p!" → `89 02 70 21`、close 1000 → `88 02 03 e8`。
  - 127 を使った 64bit 長さの上位ビットが立っている値（2^63 以上）は**不正として閉じる**こと。この機の他単位と同じ規則で、黙って折り返さない。
- handshake の応答は次の並びと綴りのまま（`Server:` ヘッダなど余計なものは出さない）。追加ヘッダは `Sec-WebSocket-Accept` の後ろに出す。

```
HTTP/1.1 101 Switching Protocols\r
Upgrade: websocket\r
Connection: Upgrade\r
Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r
\r
```

- `Sec-WebSocket-Accept` は RFC 6455 §1.3 とおりに（key + `258EAFA5-E914-47DA-95CA-C5AB0DC85B11` の SHA-1 を base64）。
- handshake が不成りなときは WebSocket にしないこと。`Sec-WebSocket-Version` が 13 でなければ RFC §5.0.2 のとおり `Sec-WebSocket-Version: 13` を添えて 400、他の不足も 400、本文は短い平文でよい。
- `Origin` の可否は判断しない（呼び出し側が r を見て決める）。ヘッダは要求どおり揃っていないものも通さない。

## closing handshake

- こちらから close を送るとき：frame を送り、相手の close を **一度だけ**待って（ctx に従って）、それからソケットを閉じる。相手が返さなくても ctx が生きているうちに一定の扱いで打ち切って閉じてよい（その選択はコメントに書く）。
- 相手の close を受けたとき：同じ code を **そのまま** echo して close frame を返し、閉じる。1005 / 1006 を受け取ったときは上の表のとおり 1002。
- close を送ったあとの WriteMessage はエラーにする。読み取り側が close を見た後は ReadMessage もエラー。
- TCP が急に切れたら、`ReadMessage` は io.EOF、`WriteMessage` は送信エラー。goroutine を残さないこと。

## 作るうえで

- メッセージ長の申告分だけ先に確保しない。相手が 2^63-1 を宣言しても、届いた分だけ読む。
- UTF-8 は RFC 3629 の範囲を厳しく検証する（overlong、surrogate、U+10FFFF 超、切り詰め、continuation byte の不正を区別して拒否）。Go の `utf8.Valid` に逃げてもよいが、**境界のケースを表でテストする**こと。
- int64 の範囲を超える数は拒否する。足し算・比較で折り返さない。
- すべてのブロッキング操作は第一引数の `context.Context` に従う。ctx が終わったら待たずに戻る。`net.Conn` の deadline に頼るなら ctx の取消も同時に効くようにする。
- `Conn` は読み取り一 goroutine 前提（ReadMessage を同時二つ呼んだら不定になることを doc に書く）、書き込みは内部ロックで直列化。
- Engine.IO は WebSocket の制御フレームではなく自分の ping/pong（text の "2"/"3"）で生きます。なので自動 pong は既定 true で置くけれど、無効化できること。

## テスト

- `go test` が **Windows と Linux の両方**で通ること。race detector はこの環境に gcc が無いので当てにしない（CI では走らせてよい）。
- パースと送出は、ネットワークを使わず**バイト列を直接与える表引きテスト**にすること。上の表の各行と、frame header の長さ別エンコーディング、mask key の適用、fragment の結合、制御フレームの混入、不正 UTF-8 の境界を含める。
- handshake は `httptest` 経由で実際のヘッダを検証する（101 の status line と 4 ヘッダの並び、Accept の値、Version 違いで 400 + `Sec-WebSocket-Version: 13`）。
- in-process（`net.Pipe`）で close の往復、ctx 取消で読み書きが止まること、write 並行の直列化を確認する。
- 上限を超える申告長でも確保しないことを示すテスト（相手が大きな長さを宣言して途中で切る）。

## 含まないもの

- permessage-deflate など拡張の negotiate はしない（RSV が立っていたら 1002）。
- クライアント（接続する側）は公開 API に含めない。テストで必要なら `_test` 内に限って書く。
- subprotocol は要求があっても選ばない（RFC は選ばない場合ヘッダを出さない、に従う）。
-Engine.IO / Socket.IO の単語（packet の型や JSON）はこのライブラリに一切持ち込まない。
