import { DurableObject } from "cloudflare:workers";
import { app } from "./app";
import type { Env } from "./env";
import { QuicEngine } from "./quic";
import { decodeFrame, encodeFrame, prefixFromKey } from "./routing";

/**
 * The meeting point for all UDP flows of one QUIC connection, found by
 * connection ID. It works in one of two ways, chosen by whoever attaches:
 *
 * - Switchboard (`/owner` + `/relay`): the connection state lives in the
 *   connect() invocation that opened the connection (the owner). Flows from
 *   other client addresses attach as relays and their datagrams are passed
 *   to the owner and back.
 * - Host (`/flow`): the connection state lives here and every flow is a relay.
 *
 * All attachments are WebSockets carrying one datagram per binary message.
 */
export class QuicConnection extends DurableObject<Env> {
	/** Relaying flows, by client address. */
	#relays = new Map<string, WebSocket>();
	#owner?: WebSocket;
	#engine?: QuicEngine;

	async fetch(request: Request): Promise<Response> {
		const url = new URL(request.url);
		const remote = url.searchParams.get("remote");
		const key = url.searchParams.get("key");
		if (request.headers.get("upgrade") !== "websocket") {
			return new Response("expected a WebSocket\n", { status: 400 });
		}

		if (url.pathname === "/owner") {
			return this.#accept((socket) => {
				this.#owner?.close(1000, "replaced");
				this.#owner = socket;
				// Owner → client: frames tagged with the destination address.
				socket.addEventListener("message", (event) => {
					if (!(event.data instanceof ArrayBuffer)) return;
					const { remote, datagram } = decodeFrame(new Uint8Array(event.data));
					this.#relays.get(remote)?.send(datagram);
				});
				return () => {
					if (this.#owner !== socket) return;
					this.#owner = undefined;
					this.#closeRelays();
				};
			});
		}

		if (!remote) return new Response("missing client address\n", { status: 400 });

		if (url.pathname === "/relay") {
			if (!this.#owner) return new Response("unknown connection\n", { status: 404 });
			// Client → owner: frames tagged with the source address.
			return this.#attachRelay(remote, (datagram) => {
				this.#owner?.send(encodeFrame(remote, datagram));
			});
		}

		if (url.pathname === "/flow" && key) {
			this.#engine ??= new QuicEngine({
				cidPrefix: prefixFromKey(key),
				cert: this.env.TLS_CERT,
				key: this.env.TLS_KEY,
				fetch: (request) => app(request, this.env, this.ctx, "h3-in-worker"),
				send: (remote, datagram) => this.#relays.get(remote)?.send(datagram),
				finished: () => {
					this.#engine = undefined;
					this.#closeRelays();
				},
			});
			return this.#attachRelay(remote, (datagram) => this.#engine?.recv(remote, datagram));
		}

		return new Response("not found\n", { status: 404 });
	}

	#attachRelay(remote: string, receive: (datagram: Uint8Array) => void): Response {
		return this.#accept((socket) => {
			this.#relays.get(remote)?.close(1000, "replaced");
			this.#relays.set(remote, socket);
			socket.addEventListener("message", (event) => {
				if (event.data instanceof ArrayBuffer) receive(new Uint8Array(event.data));
			});
			return () => {
				if (this.#relays.get(remote) === socket) this.#relays.delete(remote);
			};
		});
	}

	#accept(setup: (socket: WebSocket) => () => void): Response {
		const { 0: client, 1: socket } = new WebSocketPair();
		socket.accept();
		socket.binaryType = "arraybuffer";
		const detach = setup(socket);
		socket.addEventListener("close", detach);
		socket.addEventListener("error", detach);
		return new Response(null, { status: 101, webSocket: client });
	}

	#closeRelays(): void {
		for (const relay of this.#relays.values()) relay.close(1000, "connection closed");
		this.#relays.clear();
	}
}
