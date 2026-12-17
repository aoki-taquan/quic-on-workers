import { DurableObject } from "cloudflare:workers";
import { app } from "./app";
import { QuicEngine } from "./quic";
import { prefixFromKey, routePacket } from "./routing";

interface Env {
	QUIC: DurableObjectNamespace<QuicConnection>;
	/** PEM certificate chain for the Spectrum hostname (secret). */
	TLS_CERT?: string;
	/** PEM private key (secret). */
	TLS_KEY?: string;
	/**
	 * Alt-Svc value advertised on plain HTTP responses so browsers discover
	 * the QUIC endpoint, e.g. `h3="quic.example.com:443"; ma=86400`.
	 */
	ALT_SVC?: string;
}

/**
 * Owns the QUIC connection state. UDP flows attach over a WebSocket (one
 * binary message per datagram); a client that changes address simply shows
 * up as another flow attached to the same object.
 */
export class QuicConnection extends DurableObject<Env> {
	#engine?: QuicEngine;
	/** Attached UDP flows, by client address. */
	#flows = new Map<string, WebSocket>();

	async fetch(request: Request): Promise<Response> {
		const url = new URL(request.url);
		const remote = url.searchParams.get("remote");
		const key = url.searchParams.get("key");
		if (request.headers.get("upgrade") !== "websocket" || !remote || !key) {
			return new Response("expected a UDP flow attachment\n", { status: 400 });
		}

		this.#engine ??= new QuicEngine({
			cidPrefix: prefixFromKey(key),
			cert: this.env.TLS_CERT,
			key: this.env.TLS_KEY,
			fetch: (request) => app(request, "h3-in-worker"),
			send: (remote, datagram) => this.#flows.get(remote)?.send(datagram),
			finished: () => {
				this.#engine = undefined;
				for (const flow of this.#flows.values()) flow.close(1000, "connection closed");
				this.#flows.clear();
			},
		});

		const { 0: client, 1: flow } = new WebSocketPair();
		flow.accept();
		flow.binaryType = "arraybuffer";
		this.#flows.get(remote)?.close(1000, "replaced");
		this.#flows.set(remote, flow);
		flow.addEventListener("message", (event) => {
			if (event.data instanceof ArrayBuffer) {
				this.#engine?.recv(remote, new Uint8Array(event.data));
			}
		});
		const detach = () => {
			if (this.#flows.get(remote) === flow) this.#flows.delete(remote);
		};
		flow.addEventListener("close", detach);
		flow.addEventListener("error", detach);
		return new Response(null, { status: 101, webSocket: client });
	}
}

export default {
	// Inbound UDP flow (Spectrum, or the [[connect]] trigger in `wrangler dev`).
	// The flow itself holds no QUIC state: it forwards each datagram to the
	// Durable Object named by the packet's connection ID and relays replies.
	async connect(socket: Socket, env: Env): Promise<void> {
		if (socket.protocol !== "udp") {
			await socket.close();
			return;
		}
		const { remoteAddress } = await socket.opened;
		if (!remoteAddress) return;
		const reader = (socket.readable as ReadableStream<Uint8Array | Datagram>).getReader();
		const writer = socket.writable.getWriter();
		let upstream: WebSocket | undefined;
		// Depending on the runtime version a chunk is either the raw payload
		// or a Datagram wrapper; replies must use the same shape.
		let wrapDatagrams = false;

		const attach = async (packet: Uint8Array): Promise<WebSocket | undefined> => {
			const key = routePacket(packet);
			if (!key) return undefined;
			const stub = env.QUIC.get(env.QUIC.idFromName(key));
			const query = new URLSearchParams({ key, remote: remoteAddress });
			const response = await stub.fetch(`https://quic/flow?${query}`, {
				headers: { upgrade: "websocket" },
			});
			const ws = response.webSocket;
			if (!ws) return undefined;
			ws.accept();
			ws.binaryType = "arraybuffer";
			ws.addEventListener("message", (event) => {
				if (!(event.data instanceof ArrayBuffer)) return;
				const datagram = new Uint8Array(event.data);
				writer.write(wrapDatagrams ? new Datagram(datagram) : datagram).catch(() => {});
			});
			const detach = () => {
				if (upstream === ws) upstream = undefined;
			};
			ws.addEventListener("close", detach);
			ws.addEventListener("error", detach);
			return ws;
		};

		try {
			for (;;) {
				const { value, done } = await reader.read();
				if (done) break;
				let packet: Uint8Array;
				if (value instanceof Uint8Array) {
					packet = value;
				} else {
					wrapDatagrams = true;
					packet = value.data;
				}
				upstream ??= await attach(packet);
				upstream?.send(packet);
			}
		} finally {
			upstream?.close(1000, "flow ended");
			reader.releaseLock();
			writer.releaseLock();
		}
	},

	// The same app over the Worker's regular HTTP entrypoint.
	async fetch(request: Request, env: Env): Promise<Response> {
		const response = await app(request, "http");
		if (!env.ALT_SVC) return response;
		const headers = new Headers(response.headers);
		headers.set("alt-svc", env.ALT_SVC);
		return new Response(response.body, { status: response.status, statusText: response.statusText, headers });
	},
} satisfies ExportedHandler<Env>;
