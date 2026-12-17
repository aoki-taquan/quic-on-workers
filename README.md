# quic-on-workers

Cloudflare Workers の [inbound UDP（public beta）](https://developers.cloudflare.com/changelog/post/2026-12-16-inbound-udp/) を使って、
**Worker の中で QUIC を終端し HTTP/3 サーバを動かす**実験です。

```
QUIC client ──UDP──▶ Spectrum (本番) / wrangler dev (ローカル)
                         │  1 UDP フロー = connect() 1 回
                         ▼
                 Worker connect(socket)   src/flow.ts
                   接続を開いたフロー（オーナー）がその場で QUIC を動かす
                     src/quic.ts      … タイマー・fetch 呼び出し
                     quic-core (WASM) … quinn-proto + rustls + h3（I/O なしの状態機械）
                     src/app.ts       … 普通の fetch 形式のハンドラ
                         ▲
                         │  WebSocket（アドレス変更後のパケットだけ）
                 Durable Object QuicConnection   src/durable.ts
                         ▲  接続 ID で探す
                 別アドレスからのフローの connect()
```

- QUIC / TLS 1.3 は [quinn-proto](https://crates.io/crates/quinn-proto) + rustls (ring)、HTTP/3 は [h3](https://crates.io/crates/h3) を WebAssembly にしたもの。
- WASM 側は I/O を一切せず、「受信データグラムを入れる → 送信データグラム・次のタイマー・HTTP リクエストを取り出す」だけの API です。
- HTTP/3 リクエストは `Request` に変換され、`src/app.ts` のハンドラに渡ります。リクエストボディもレスポンスボディもストリーミングで、QUIC のフロー制御と連動します（アプリが読まなければクライアントの送信が止まり、クライアントが読まなければアプリの送信が止まります）。

### アプリから見た動き

`src/app.ts` は普通の Workers の fetch ハンドラ（`request, env, ctx`）です。HTTP/3 のリクエストは `ctx.exports` 経由で Worker 自身のエントリポイント（`H3App`）を呼ぶので、通常の HTTP リクエストと同じ扱いになります。

- リクエストごとに独立した呼び出しになり、CPU 時間やサブリクエスト数の上限もリクエスト単位です。
- `ctx.waitUntil` はそのまま使えます。
- クライアントの IP は `cf-connecting-ip`（と `x-real-ip`）ヘッダで渡ります。クライアントが送ってきた `cf-*` ヘッダは捨てます。アドレス変更後は新しいアドレスになります。
- レスポンスを返し終えた時点でアップロードが残っていれば打ち切ります（クライアントには `H3_NO_ERROR` でストリームの停止を通知）。

### クライアントのアドレス変更（コネクションマイグレーション）

UDP フローは「クライアント IP + ポート」ごとに別の `connect()` 呼び出しになるので、そのままではアドレスが変わった瞬間に接続が切れます。そこで **接続 ID でルーティング**して、別のフローから元の接続に辿り着けるようにしています。

- サーバが発行する接続 ID は 16 バイトで、先頭 8 バイトが Durable Object の名前です。
- 接続を開いたフロー（Initial パケットを受けたフロー）がオーナーになり、QUIC の状態を自分の `connect()` の中に持ちます。開始時に 1 回だけ Durable Object に WebSocket で登録し、以後そのフローのパケットは Durable Object を通りません。
- クライアントのアドレスが変わると新しいフローになります。そのフローはパケットの接続 ID から同じ Durable Object を見つけ、Durable Object 経由でオーナーにパケットを中継します。あとは quinn が新しい経路を検証して接続を続けます。
- オーナーは自分のフローが閉じた後も、接続が閉じるかタイムアウト（30 秒無通信）するまで残ります。

`QUIC_STATE = "durable-object"` にすると、状態を Durable Object 側に置き、全パケットが Durable Object を経由する構成に切り替わります。遅くなりますが、フローが閉じた後の `connect()` の寿命に依存しません。

```toml
[vars]
QUIC_STATE = "durable-object"
```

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
| `/echo` | リクエストボディをそのまま返す（送受信とも逐次） |
| `/upload` | リクエストボディを読み捨ててバイト数を返す |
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
- ドキュメントでは `socket.readable` のチャンクは `Uint8Array` ですが、wrangler 4.175 同梱の workerd では `Datagram`（`.data` を持つ）で届きます。`src/flow.ts` は両方に対応し、受け取った形式に合わせて返信します。
- 接続 ID の先頭 8 バイトは接続中ずっと同じなので、経路上の観測者はアドレス変更の前後を同じ接続だと関連付けられます（QUIC が本来避けたい性質です）。0-RTT は使いません。
- ハンドシェイク完了前にアドレスが変わった場合は追従できません。
- 新しいフローの Initial パケット 1 個ごとに Durable Object が 1 つ起動し、WebSocket が 1 本張られます。送信元を詐称した大量の Initial に対する防御（Retry など）は入っていません。
- 既定の構成は「自分の UDP フローが閉じた後も `connect()` の呼び出しが生き続け、タイマーと WebSocket が動く」ことに依存しています。ローカルの workerd では動きますが、本番でどこまで生きられるかは未確認です。だめな場合は `QUIC_STATE = "durable-object"` に切り替えてください。
- ローカルでの 30MB ダウンロードは、既定の構成で約 2.1 秒、`durable-object` で約 3.0 秒でした。アドレス変更後は既定の構成でも Durable Object 経由になります。
- QUIC のデータグラムは 1200 バイトから始め、経路 MTU 探索（DPLPMTUD）で最大 1452 バイトまで広げます。Spectrum は断片化した UDP を落としますが、プローブはクライアントが ACK したときだけ採用されるので、通らない経路では 1200 のままです。
- アプリの呼び出しは、接続を持っている `connect()`（または Durable Object）から見るとサブリクエスト 1 回です。そのため 1 本の接続で処理できるリクエスト数は、その呼び出しのサブリクエスト上限までです。
- `request.cf`（国や ASN など）は付きません。トレーラは送受信とも非対応です。
- TLS ハンドシェイクを WASM で行うので、CPU 時間の上限が小さいプラン（Workers Free の 10ms）では足りない可能性があります。
- `h3` は 0.0.8 に固定しています（0.0.9 は `std::time::Instant` を使っており `wasm32-unknown-unknown` で panic するため）。

## 構成

| パス | 内容 |
| --- | --- |
| `src/index.ts` | Worker エントリ（`connect()` と `fetch()`） |
| `src/flow.ts` | UDP フローの処理（オーナー / 中継） |
| `src/durable.ts` | Durable Object（中継の交換台、または状態の置き場所） |
| `src/routing.ts` | 接続 ID によるパケットのルーティング |
| `src/quic.ts` | データグラム ⇄ WASM の橋渡し |
| `src/app.ts` | アプリ本体（fetch 形式） |
| `crates/quic-core` | QUIC + HTTP/3 の sans-IO サーバ（Rust → WASM） |
| `crates/h3-client` | テスト用 HTTP/3 クライアント |
