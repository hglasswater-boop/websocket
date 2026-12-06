# websocket

RFC 6455 のサーバー側 WebSocket を、Go の標準ライブラリだけで書いた実装です。
[github_backup-go](https://github.com/hglasswater-boop/github_backup-go) の Web 画面（Engine.IO / Socket.IO のサーバ）を Python から移すために作っています。Go には標準の WebSocket 実装がありません（`golang.org/x/net/websocket` は deprecated です）。

## 進め方

- [`PROMPT.md`](PROMPT.md) が仕様書です。これを ChatGPT（チャットモード）に渡して実装を書いてもらい、こちらでレビューして取り込みます。
- `PROMPT.md` の「実測基準」の表は、本番と同じ venv（python-engineio 4.13.1 / wsproto 1.3.2 / CPython 3.11.9）に `wsproto` へ直接フレームを流して取った反応です。close code はこれに合わせます。
- handshake の応答形と送出フレームのバイト列も同じ interpreter で実測済みです。

## 予定している使い方

Engine.IO の websocket transport として、text frame を主に往復させます。Engine.IO は WebSocket の制御フレームではなく自分自身の ping/pong（text の `2` / `3`）で生きますが、ブラウザからの ping には自動で pong を返す既定にしています（無効化もできます）。

まだ実装はありません。PROMPT.md に対応したコードが来て、レビューを通過したらここに残ります。
