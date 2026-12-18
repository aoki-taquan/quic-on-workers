import { QuicEngine } from "./quic";

export interface FlowOptions {
	/** Certificate chain and private key in PEM. Omit both for a self-signed dev certificate. */
	cert?: string;
	key?: string;
	/** Called for every HTTP/3 request. */
	fetch(request: Request): Response | Promise<Response>;
}

/**
 * Serve QUIC + HTTP/3 on one inbound UDP flow (all packets from one client
 * IP and port). All connection state lives in this invocation, so a client
 * that changes address starts over with a new connection on a new flow.
 * Resolves when the flow ends or every connection on it has closed.
 */
export async function handleFlow(socket: Socket, options: FlowOptions): Promise<void> {
	const { remoteAddress } = await socket.opened;
	if (!remoteAddress) return;
	const reader = (socket.readable as ReadableStream<Uint8Array | Datagram>).getReader();
	const writer = socket.writable.getWriter();
	// Depending on the runtime version a chunk is either the raw payload or a
	// Datagram wrapper; replies must use the same shape.
	let wrapDatagrams = false;

	const engine = new QuicEngine({
		...options,
		remote: remoteAddress,
		send: (datagram) => {
			writer.write(wrapDatagrams ? new Datagram(datagram) : datagram).catch(() => {});
		},
		finished: () => {
			reader.cancel().catch(() => {});
		},
	});

	try {
		for (;;) {
			const { value, done } = await reader.read();
			if (done) break;
			if (value instanceof Uint8Array) {
				engine.recv(value);
			} else {
				wrapDatagrams = true;
				engine.recv(value.data);
			}
		}
	} finally {
		engine.close();
		reader.releaseLock();
		writer.releaseLock();
	}
}
