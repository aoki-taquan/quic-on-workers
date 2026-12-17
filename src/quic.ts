import wasmModule from "../pkg/quic_core_bg.wasm";
import { canonicalAddress, initSync, QuicServer } from "../pkg/quic_core.js";

initSync({ module: wasmModule });

/** Pause reading a response body while this much is waiting on flow control. */
const HIGH_WATER_MARK = 256 * 1024;

export interface QuicOptions {
	/** Routing prefix (8 bytes) placed at the start of every connection ID. */
	cidPrefix: Uint8Array;
	/** Certificate chain and private key in PEM. Omit both for a self-signed dev certificate. */
	cert?: string;
	key?: string;
	/** Called for every HTTP/3 request. The request body is streamed. */
	fetch(request: Request): Response | Promise<Response>;
	/** Send one datagram to the client address `remote` (`ip:port`). */
	send(remote: string, datagram: Uint8Array): void;
	/** Called once every connection has fully closed. */
	finished(): void;
}

/** Client address in the exact form `QuicOptions.send` reports destinations. */
export function normalizeAddress(address: string): string | undefined {
	return canonicalAddress(address);
}

interface QuicRequest {
	id: number;
	method: string;
	url: string;
	headers: [string, string][];
	/** Client address (`ip:port`) the request came from. */
	remote: string;
}

/** `203.0.113.7:1234` → `203.0.113.7`, `[2001:db8::1]:1234` → `2001:db8::1`. */
function ipOf(address: string): string {
	return address.slice(0, address.lastIndexOf(":")).replace(/^\[|\]$/g, "");
}

/**
 * QUIC + HTTP/3 server driven by datagrams.
 *
 * The protocol state machine lives in WebAssembly and does no I/O; this class
 * feeds it datagrams, runs its timers, and turns HTTP/3 requests into
 * `fetch()` calls. Datagrams may arrive from any client address: connections
 * follow a client that changes address.
 */
export class QuicEngine {
	#server: QuicServer;
	#options: QuicOptions;
	#abort = new AbortController();
	#timer: number | null = null;
	#waiters: (() => void)[] = [];
	#closed = false;

	constructor(options: QuicOptions) {
		this.#options = options;
		this.#server = new QuicServer(options.cidPrefix, options.cert, options.key);
	}

	/** Feed one datagram received from the client address `remote`. */
	recv(remote: string, datagram: Uint8Array): void {
		if (this.#closed) return;
		this.#server.recv(remote, datagram);
		this.#pump();
	}

	close(): void {
		if (this.#closed) return;
		this.#closed = true;
		clearTimeout(this.#timer);
		this.#abort.abort();
		for (const wake of this.#waiters) wake();
		this.#server.free();
	}

	// Flush everything the state machine wants to do after any input.
	#pump(): void {
		if (this.#closed) return;
		const server = this.#server;
		for (let datagram; (datagram = server.pollTransmit()); ) {
			this.#options.send(server.transmitDestination(), datagram);
		}
		for (let request; (request = server.pollRequest() as QuicRequest | undefined); ) {
			void this.#handle(request);
		}
		clearTimeout(this.#timer);
		const delay = server.nextTimeout();
		if (delay !== undefined) {
			this.#timer = setTimeout(() => {
				if (this.#closed) return;
				server.handleTimeout();
				this.#pump();
			}, Math.ceil(delay) + 1);
		}
		const woken = this.#waiters;
		this.#waiters = [];
		for (const wake of woken) wake();
		if (server.isFinished()) {
			this.close();
			this.#options.finished();
		}
	}

	/** The upload for request `id`, read on demand so the client is paced by the app. */
	#requestBody(id: number, exchange: { answered: boolean }): ReadableStream<Uint8Array> {
		return new ReadableStream<Uint8Array>({
			pull: async (controller) => {
				for (;;) {
					// Once the response is complete the rest of the upload is
					// abandoned; nobody is left to care, so just end the stream.
					if (exchange.answered) return controller.close();
					if (this.#closed) return controller.error(new Error("connection closed"));
					const chunk = this.#server.readBody(id) as Uint8Array | null | undefined | false;
					if (chunk instanceof Uint8Array) {
						controller.enqueue(chunk);
						this.#pump(); // reading frees flow control credit to send
						return;
					}
					if (chunk === null) return controller.close();
					if (chunk === false) return controller.error(new Error("upload aborted"));
					await new Promise<void>((resolve) => this.#waiters.push(resolve));
				}
			},
		});
	}

	async #handle(incoming: QuicRequest): Promise<void> {
		const server = this.#server;
		const { id, method } = incoming;
		const exchange = { answered: false };
		let response: Response;
		try {
			await null; // never re-enter #pump() synchronously
			// Only this server may say who the client is.
			const headers = new Headers(incoming.headers.filter(([name]) => !name.startsWith("cf-")));
			const ip = ipOf(incoming.remote);
			headers.set("cf-connecting-ip", ip);
			headers.set("x-real-ip", ip);
			const hasBody = method !== "GET" && method !== "HEAD";
			const request = new Request(incoming.url, {
				method,
				headers,
				body: hasBody ? this.#requestBody(id, exchange) : undefined,
				signal: this.#abort.signal,
			});
			response = await this.#options.fetch(request);
		} catch (error) {
			console.error("request handler failed", error);
			response = new Response("Internal Server Error\n", { status: 500 });
		}

		try {
			if (this.#closed || !server.respond(id, response.status, [...response.headers])) {
				await response.body?.cancel();
				return;
			}
			this.#pump();
			if (response.body && method !== "HEAD") {
				const body = response.body.getReader();
				for (;;) {
					const { value, done } = await body.read();
					if (done) break;
					if (this.#closed || !server.sendBody(id, value)) {
						await body.cancel();
						return;
					}
					this.#pump();
					while (!this.#closed && server.backlog(id) > HIGH_WATER_MARK) {
						await new Promise<void>((resolve) => this.#waiters.push(resolve));
					}
				}
			}
			if (!this.#closed) server.finish(id);
		} catch (error) {
			// A response cut short by the connection going away is not news.
			if (!this.#closed) {
				console.error("response stream failed", error);
				server.abort(id);
			}
		} finally {
			exchange.answered = true;
		}
		this.#pump();
	}
}
