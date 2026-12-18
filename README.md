# quic-on-workers

Cloudflare Workers の [inbound UDP（public beta）](https://developers.cloudflare.com/changelog/post/2026-12-16-inbound-udp/) を使って、
**Worker の中で QUIC を終端し HTTP/3 サーバを動かす**実験です。

```
QUIC client ──UDP──▶ Spectrum (本番) / wrangler dev (ローカル)
                         │  1 UDP フロー = connect() 1 回
                         ▼
                 Worker connect(socket)   src/flow.ts
                   src/quic.ts      … データグラムの受け渡し・タイマー・fetch 呼び出し
                   quic-core (WASM) … quinn-proto + rustls + h3（I/O なしの状態機械）
                         │  Request
                         ▼
                   src/app.ts       … 普通の fetch 形式のハンドラ
```

- QUIC / TLS 1.3 は [quinn-proto](https://crates.io/crates/quinn-proto) + rustls (ring)、HTTP/3 は [h3](https://crates.io/crates/h3) を WebAssembly にしたもの。
- WASM 側は I/O を一切せず、「受信データグラムを入れる → 送信データグラム・次のタイマー・HTTP リクエストを取り出す」だけの API です。
- HTTP/3 リクエストは `Request` に変換され、`src/app.ts` のハンドラに渡ります。リクエストボディもレスポンスボディもストリーミングで、QUIC のフロー制御と連動します（アプリが読まなければクライアントの送信が止まり、クライアントが読まなければアプリの送信が止まります）。

### アプリから見た動き

`src/app.ts` は普通の Workers の fetch ハンドラと同じ形（`request, env, ctx`）です。HTTP/3 のリクエストでは、QUIC 接続を持っている `connect()` の呼び出しの中から直接呼ばれます。

- 同じ接続のリクエストは 1 回の呼び出しを共有するので、CPU 時間やサブリクエスト数の上限は接続単位で効きます。
- `ctx.waitUntil` は使えます（`connect()` の呼び出しを延命します）。
- クライアントの IP は `cf-connecting-ip`（と `x-real-ip`）ヘッダで渡ります。クライアントが送ってきた `cf-*` ヘッダは捨てます。
- レスポンスを返し終えた時点でアップロードが残っていれば打ち切ります（クライアントには `H3_NO_ERROR` でストリームの停止を通知）。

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

QUIC には証明書が必須です。最初に 1 回、ローカル用の自己署名証明書を `.dev.vars` に作ります（Chrome 用の起動フラグも表示されます）。

```bash
npm run dev:cert
```

`wrangler.toml` の `[[connect]]` により、`wrangler dev` が UDP 4433 で待ち受けます（WASM は自動でビルドされます）。

```bash
npm run dev
```

別のターミナルから、同梱の HTTP/3 クライアントで確認します。ローカルの証明書は自己署名なので `-k` を付けます。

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

## テスト

`wrangler dev` を起動し、同梱クライアントで実際に UDP 越しの HTTP/3 を話して結果を確かめるスモークテストです（GET、POST、ストリーミングのアップロードとダウンロード、404、アップロード途中のレスポンス）。GitHub Actions でも push ごとに走ります。

```bash
npm test
```

## Chrome で開く

Chromium 158 で、ページ表示・200KB の POST・ストリーミング・3MB × 6 本の並列ダウンロードがすべて `h3` で通ることを確認しています。

ローカルでは、`npm run dev:cert` が表示したフラグ（`--origin-to-force-quic-on` など）を付けて Chrome を起動し、`https://localhost:4433/` を開きます。証明書を作り直すとフラグの値も変わります。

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

2. Spectrum のホスト名用の証明書（例: Let's Encrypt を DNS-01 で取得）を PEM のままシークレットに入れます。Spectrum は UDP の TLS を終端しないので、証明書は Worker 自身が提示します。`TLS_CERT` と `TLS_KEY` が無い場合、Worker は UDP フローを閉じてエラーをログに出します（勝手に自己署名証明書で動くことはありません）。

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
- UDP フロー（クライアント IP + ポート）ごとに `connect()` が別々に呼ばれ、QUIC の状態はその呼び出しの中にしかありません。そのため**コネクションマイグレーションは無効**で、クライアントのアドレスが変わると再接続になります。0-RTT も使いません。Durable Object を使って接続 ID でルーティングし、アドレス変更に追従する版はコミット `9d1cc8e` にあります（複雑さに対して得が小さいので外しました）。
- QUIC のデータグラムは 1200 バイトから始め、経路 MTU 探索（DPLPMTUD）で最大 1452 バイトまで広げます。Spectrum は断片化した UDP を落としますが、プローブはクライアントが ACK したときだけ採用されるので、通らない経路では 1200 のままです。
- `request.cf`（国や ASN など）は付きません。トレーラは送受信とも非対応です。
- TLS ハンドシェイクを WASM で行うので、CPU 時間の上限が小さいプラン（Workers Free の 10ms）では足りない可能性があります。
- `h3` は 0.0.8 に固定しています（0.0.9 は `std::time::Instant` を使っており `wasm32-unknown-unknown` で panic するため）。

## 構成

| パス | 内容 |
| --- | --- |
| `src/index.ts` | Worker エントリ（`connect()` と `fetch()`） |
| `src/flow.ts` | UDP フロー 1 本の処理 |
| `src/quic.ts` | データグラム ⇄ WASM の橋渡し |
| `src/app.ts` | アプリ本体（fetch 形式） |
| `crates/quic-core` | QUIC + HTTP/3 の sans-IO サーバ（Rust → WASM） |
| `crates/h3-client` | テスト用 HTTP/3 クライアント |
| `scripts/smoke-test.sh` | スモークテスト（`npm test`） |
