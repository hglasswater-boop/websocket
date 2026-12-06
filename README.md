# websocket

RFC 6455 のサーバー側 WebSocket を、Go の標準ライブラリだけで書いた実装です。
[github_backup-go](https://github.com/hglasswater-boop/github_backup-go) の Web 画面（Engine.IO / Socket.IO のサーバ）を Python から移すために作っています。Go には標準の WebSocket 実装がありません（`golang.org/x/net/websocket` は deprecated です）。

## 使い方

```go
func handler(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Upgrade(r.Context(), w, r, websocket.DefaultOptions())
	if err != nil {
		return // Upgrade が HTTP のエラーを書いてある
	}
	defer c.Close(context.Background(), websocket.CloseCodeNormalClosure, "")
	for {
		kind, msg, err := c.ReadMessage(r.Context())
		if err != nil {
			return // io.EOF か *websocket.CloseError
		}
		_ = kind
		_ = msg
	}
}
```

- `ReadMessage` はメッセージを一つ返します（断片は結合）。上限は `Options.MaxMessageBytes`（既定 1,000,000 ＝ Engine.IO の maxPayload と同じ）で、超える申告長は payload を読む前に 1009 で閉じます。
- すべて呼び出しの `context.Context` に従います。read/write が途中で切れたら framed が不確かになるので接続を終了させます。
- `WriteMessage` は text / binary のみ。 ping・pong を送るなら `WritePing` / `WritePong` を使ってください（`PingReceived` / `PongReceived` は読み取り結果の名前です）。
- HTTP/1.1 の Upgrade 専用です。HTTP/2 のストリームは hijack できないので 500 になります。Origin 判定は呼び出し側（リクエストを持ってる方）の仕事です。
- 拡張は扱いません（RSV が立っていれば 1002）。サブプロトコルは選ばず header を出しません。

## 進め方と検証

- [`PROMPT.md`](PROMPT.md) が仕様書です。実装の初稿は ChatGPT（チャットモード）に書かせ、こちらでレビューして直しています。
- `PROMPT.md` の「実測基準」の表は、本番と同じ venv（python-engineio 4.13.1 / wsproto 1.3.2 / CPython 3.11.9）に `wsproto` へ直接フレームを流して取った反応で、テストはそのとおりに刻まれています（close code の受理範囲、境界の UTF-8、handshake の応答バイト列を含む）。
- Engine.IO は WebSocket の制御フレームではなく自分自身の ping/pong（text の `2` / `3`）で生きますが、ブラウザからの ping には自動で pong を返す既定にしています（`Options.RespondToPing = false` で手動にできます）。
- 判断事項は [`DESIGN.md`](DESIGN.md) に書いてあります。参照実装より先に閉じる場所など、違うところはそこに明記します。
- CI は `.github/workflows/ci.yml`（ubuntu と windows の両方で gofmt・vet・test、race detector は C ツールチェーンのある方だけ）。

今の状態: 実装は `impl/rfc6455` ブランチ、レビューは [PR #2](https://github.com/hglasswater-boop/websocket/pull/2) でやっています。main はまだ仕様書だけです。
