import wasmModule from "../pkg/quic_core_bg.wasm";
import { initSync, QuicServer } from "../pkg/quic_core.js";

initSync({ module: wasmModule });

/** Pause reading a response body while this much is waiting on flow control. */
const HIGH_WATER_MARK = 256 * 1024;

export interface QuicOptions {
	/** Certificate chain and private key in PEM. Omit both for a self-signed dev certificate. */
	cert?: string;
	key?: string;
	/** Called for every HTTP/3 request. */
	fetch(request: Request): Response | Promise<Response>;
}

interface QuicRequest {
	id: number;
	method: string;
	url: string;
	headers: [string, string][];
	body: Uint8Array;
}

/**
 * Terminate QUIC + HTTP/3 on one inbound UDP flow.
 *
 * The protocol state machine lives in WebAssembly and does no I/O; this
 * function shuttles datagrams between it and the socket, runs its timers,
 * and turns HTTP/3 requests into `fetch()` calls. Resolves when the flow ends.
 */
export async function serveQuic(socket: Socket, options: QuicOptions): Promise<void> {
	const { remoteAddress } = await socket.opened;
	const server = new QuicServer(remoteAddress ?? "0.0.0.0:0", options.cert, options.key);
	const reader = (socket.readable as ReadableStream<Uint8Array | Datagram>).getReader();
	const writer = socket.writable.getWriter();
	const abort = new AbortController();
	let timer: number | null = null;
	let waiters: (() => void)[] = [];
	let closed = false;
	let wrapDatagrams = false;

	// Flush everything the state machine wants to do after any input.
	const pump = (): void => {
		if (closed) return;
		for (let datagram; (datagram = server.pollTransmit()); ) {
			writer.write(wrapDatagrams ? new Datagram(datagram) : datagram).catch(() => {});
		}
		for (let request; (request = server.pollRequest() as QuicRequest | undefined); ) {
			void handle(request);
		}
		clearTimeout(timer);
		const delay = server.nextTimeout();
		if (delay !== undefined) {
			timer = setTimeout(() => {
				server.handleTimeout();
				pump();
			}, Math.ceil(delay) + 1);
		}
		const woken = waiters;
		waiters = [];
		for (const wake of woken) wake();
		if (server.isFinished()) {
			// Every connection on this flow has closed: end the handler.
			reader.cancel().catch(() => {});
		}
	};

	const handle = async (incoming: QuicRequest): Promise<void> => {
		const { id, method } = incoming;
		let response: Response;
		try {
			await null; // never re-enter pump() synchronously
			const hasBody = method !== "GET" && method !== "HEAD" && incoming.body.byteLength > 0;
			const request = new Request(incoming.url, {
				method,
				headers: incoming.headers,
				body: hasBody ? incoming.body : undefined,
				signal: abort.signal,
			});
			response = await options.fetch(request);
		} catch (error) {
			console.error("request handler failed", error);
			response = new Response("Internal Server Error\n", { status: 500 });
		}

		try {
			if (!server.respond(id, response.status, [...response.headers])) {
				await response.body?.cancel();
				return;
			}
			pump();
			if (response.body && method !== "HEAD") {
				const body = response.body.getReader();
				for (;;) {
					const { value, done } = await body.read();
					if (done) break;
					if (closed || !server.sendBody(id, value)) {
						await body.cancel();
						return;
					}
					pump();
					while (!closed && server.backlog(id) > HIGH_WATER_MARK) {
						await new Promise<void>((resolve) => waiters.push(resolve));
					}
				}
			}
			if (!closed) server.finish(id);
		} catch (error) {
			console.error("response stream failed", error);
			if (!closed) server.abort(id);
		}
		pump();
	};

	try {
		for (;;) {
			const { value, done } = await reader.read();
			if (done) break;
			// Depending on the runtime version a chunk is either the raw
			// payload or a Datagram wrapper; replies must use the same shape.
			if (value instanceof Uint8Array) {
				server.recv(value);
			} else {
				wrapDatagrams = true;
				server.recv(value.data);
			}
			pump();
		}
	} finally {
		closed = true;
		clearTimeout(timer);
		abort.abort();
		for (const wake of waiters) wake();
		reader.releaseLock();
		writer.releaseLock();
		server.free();
	}
}
