# quic-on-workers

Cloudflare Workers の [inbound UDP（public beta）](https://developers.cloudflare.com/changelog/post/2026-12-16-inbound-udp/) を使って、
**Worker の中で QUIC を終端し HTTP/3 サーバを動かす**実験です。

```
QUIC client ──UDP──▶ Spectrum (本番) / wrangler dev (ローカル)
                         │  1 UDP フロー = connect() 1 回
                         ▼
                 Worker connect(socket)          … 状態なし。接続 ID を見て転送するだけ
                   src/routing.ts
                         │  WebSocket（1 メッセージ = 1 データグラム）
                         ▼
                 Durable Object QuicConnection   … QUIC 接続 1 本につき 1 個
                   src/quic.ts      … タイマー・fetch 呼び出し
                   quic-core (WASM) … quinn-proto + rustls + h3（I/O なしの状態機械）
                         │  Request
                         ▼
                   src/app.ts       … 普通の fetch 形式のハンドラ
```

- QUIC / TLS 1.3 は [quinn-proto](https://crates.io/crates/quinn-proto) + rustls (ring)、HTTP/3 は [h3](https://crates.io/crates/h3) を WebAssembly にしたもの。
- WASM 側は I/O を一切せず、「受信データグラムを入れる → 送信データグラム・次のタイマー・HTTP リクエストを取り出す」だけの API です。
- HTTP/3 リクエストは `Request` に変換され、`src/app.ts` のハンドラが返した `Response` がストリーミングで返ります（フロー制御に合わせてバックプレッシャあり）。

### クライアントのアドレス変更（コネクションマイグレーション）

UDP フローは「クライアント IP + ポート」ごとに別の `connect()` 呼び出しになるので、フロー側に QUIC の状態を置くと、アドレスが変わった瞬間に接続が切れます。そこで状態は Durable Object に置き、**接続 ID でルーティング**しています。

- サーバが発行する接続 ID は 16 バイトで、先頭 8 バイトが Durable Object の名前です。
- `connect()` はフローの最初のパケットの宛先接続 ID を見て、その Durable Object に WebSocket で繋ぎ、以後データグラムを中継します。新規接続（Initial パケット）ならランダムな名前で新しい Durable Object を作ります。
- クライアントのアドレスが変わると新しいフローになりますが、パケットの接続 ID は同じなので同じ Durable Object に届きます。あとは quinn が新しい経路を検証して接続を続けます。

同梱クライアントの `--rebind` で確認できます（1 本の接続でリクエスト → UDP ポートを変更 → もう一度リクエスト）。

```bash
npm run client -- -k --connect 127.0.0.1:4433 --rebind https://localhost:4433/stream
```

## 必要なもの

- Node.js 22+
- Rust + `wasm32-unknown-unknown` ターゲット、clang（ring のビルドに必要）
- wasm-bindgen CLI（crate と同じバージョン）

```bash
rustup target add wasm32-unknown-unknown
```

```bash
cargo install wasm-bindgen-cli --version 0.2.130 --locked
```

```bash
npm install
```

## ローカルで動かす

`wrangler.toml` の `[[connect]]` により、`wrangler dev` が UDP 4433 で待ち受けます（WASM は自動でビルドされます）。

```bash
npm run dev
```

別のターミナルから、同梱の HTTP/3 クライアントで確認します。証明書を設定していない場合は自己署名証明書になるので `-k` を付けます。

```bash
npm run client -- -k --connect 127.0.0.1:4433 https://localhost:4433/
```

```bash
npm run client -- -k --connect 127.0.0.1:4433 -d 'hello quic' https://localhost:4433/echo
```

```bash
npm run client -- -k --connect 127.0.0.1:4433 https://localhost:4433/stream
```

HTTP/3 対応の curl があれば `curl -k --http3-only https://localhost:4433/` でも構いません。

| パス | 内容 |
| --- | --- |
| `/` | リクエスト情報を JSON で返す |
| `/echo` | リクエストボディをそのまま返す |
| `/stream` | 200ms ごとに 1 行ずつストリーミング |
| `/bytes/<n>` | n バイトのダミーデータ |

## Chrome で開く

Chromium 158 で、ページ表示・200KB の POST・ストリーミング・3MB × 6 本の並列ダウンロードがすべて `h3` で通ることを確認しています。

ローカルでは、Chrome が信頼できる固定の証明書が必要です。次のコマンドが自己署名証明書を `.dev.vars` に書き、Chrome の起動フラグを表示します。

```bash
npm run dev:cert
```

`npm run dev` を再起動し、表示されたフラグ（`--origin-to-force-quic-on` など）を付けて Chrome を起動して `https://localhost:4433/` を開きます。

本番では正規の証明書に加えて、ブラウザに「ここで h3 が話せる」と知らせる必要があります（ブラウザは最初から QUIC では繋ぎに来ません）。`ALT_SVC` 変数を設定すると、Worker の通常の HTTP レスポンスに `Alt-Svc` ヘッダが付きます。

```toml
[vars]
ALT_SVC = 'h3="quic.example.com:443"; ma=86400'
```

この場合、Worker が出す証明書は `Alt-Svc` を返した側のホスト名（ページの URL のホスト名）に対して有効である必要があります。また、ゾーンの HTTP/3 設定が有効だと Cloudflare 自身も `Alt-Svc` を付けるので、無効にしておきます。この本番での経路は未検証です。

## デプロイ

1. Worker をデプロイします。

   ```bash
   npm run deploy
   ```

2. Spectrum のホスト名用の証明書（例: Let's Encrypt を DNS-01 で取得）を PEM のままシークレットに入れます。Spectrum は UDP の TLS を終端しないので、証明書は Worker 自身が提示します。

   ```bash
   npx wrangler secret put TLS_CERT < fullchain.pem
   ```

   ```bash
   npx wrangler secret put TLS_KEY < privkey.pem
   ```

3. Worker をオリジンにした Spectrum UDP アプリケーションを作ります（ダッシュボードの **Spectrum → Create an Application → Workers / UDP** でも可）。`origin_worker_id` は Worker 名ではなく **Worker タグ**です。

   ```bash
   curl -X POST "https://api.cloudflare.com/client/v4/zones/$ZONE_ID/spectrum/apps" \
     -H "Authorization: Bearer $CLOUDFLARE_API_TOKEN" -H "Content-Type: application/json" \
     -d '{"dns":{"type":"CNAME","name":"quic.example.com"},"protocol":"udp/443","traffic_type":"worker","origin_worker_id":"<WORKER_TAG>"}'
   ```

4. 確認します。

   ```bash
   npm run client -- https://quic.example.com/
   ```

Pro / Business ゾーンでは Worker オリジンの UDP アプリはゾーンあたり 1 つ（単一ポート）です。

## 制限・注意

- **本番（Spectrum 経由）では未検証**です。ローカルの `wrangler dev`（workerd 同梱の UDP リスナー）でのみ動作確認しています。
- ドキュメントでは `socket.readable` のチャンクは `Uint8Array` ですが、wrangler 4.175 同梱の workerd では `Datagram`（`.data` を持つ）で届きます。`src/index.ts` は両方に対応し、受け取った形式に合わせて返信します。
- 接続 ID の先頭 8 バイトは接続中ずっと同じなので、経路上の観測者はアドレス変更の前後を同じ接続だと関連付けられます（QUIC が本来避けたい性質です）。0-RTT は使いません。
- ハンドシェイク完了前にアドレスが変わった場合は追従できません。
- 新しいフローの Initial パケット 1 個ごとに Durable Object が 1 つ起動します。送信元を詐称した大量の Initial に対する防御（Retry など）は入っていません。
- パケットは Worker → Durable Object を WebSocket で 1 段経由します。ローカルでは 30MB のダウンロードが約 2.0 秒から約 3.3 秒になりました。
- QUIC のデータグラムは 1200 バイトから始め、経路 MTU 探索（DPLPMTUD）で最大 1452 バイトまで広げます。Spectrum は断片化した UDP を落としますが、プローブはクライアントが ACK したときだけ採用されるので、通らない経路では 1200 のままです。
- リクエストボディはメモリにバッファします（上限 8 MiB）。レスポンスはストリーミングです。
- TLS ハンドシェイクを WASM で行うので、CPU 時間の上限が小さいプラン（Workers Free の 10ms）では足りない可能性があります。
- `h3` は 0.0.8 に固定しています（0.0.9 は `std::time::Instant` を使っており `wasm32-unknown-unknown` で panic するため）。

## 構成

| パス | 内容 |
| --- | --- |
| `src/index.ts` | Worker エントリ（`connect()` と `fetch()`）と Durable Object |
| `src/routing.ts` | 接続 ID によるパケットのルーティング |
| `src/quic.ts` | データグラム ⇄ WASM の橋渡し |
| `src/app.ts` | アプリ本体（fetch 形式） |
| `crates/quic-core` | QUIC + HTTP/3 の sans-IO サーバ（Rust → WASM） |
| `crates/h3-client` | テスト用 HTTP/3 クライアント |
