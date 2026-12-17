import type { Env } from "./env";
import { normalizeAddress, QuicEngine } from "./quic";
import { decodeFrame, encodeFrame, prefixFromKey, type Route, routePacket } from "./routing";

/** Hands an HTTP/3 request to the application. */
export type FetchApp = (request: Request) => Promise<Response>;

/** Open a WebSocket to the Durable Object for a connection. */
async function attach(env: Env, route: Route, path: string, remote: string): Promise<WebSocket | undefined> {
	const stub = env.QUIC.get(env.QUIC.idFromName(route.key));
	const query = new URLSearchParams({ key: route.key, remote });
	const response = await stub.fetch(`https://quic/${path}?${query}`, {
		headers: { upgrade: "websocket" },
	});
	const socket = response.webSocket;
	if (!socket) return undefined;
	socket.accept();
	socket.binaryType = "arraybuffer";
	return socket;
}

/**
 * Handle one inbound UDP flow (all packets from one client IP and port).
 *
 * The flow whose first packet opens a QUIC connection becomes that
 * connection's owner and runs it right here, so its packets never leave this
 * invocation. It also registers with the connection's Durable Object. If the
 * client later changes address, its packets arrive on a different flow, which
 * finds the same Durable Object by connection ID and relays through it to the
 * owner.
 */
export async function handleFlow(socket: Socket, env: Env, fetchApp: FetchApp): Promise<void> {
	const { remoteAddress } = await socket.opened;
	const remote = remoteAddress && normalizeAddress(remoteAddress);
	if (!remote) return;
	const stateInFlow = env.QUIC_STATE !== "durable-object";
	const reader = (socket.readable as ReadableStream<Uint8Array | Datagram>).getReader();
	const writer = socket.writable.getWriter();
	// Depending on the runtime version a chunk is either the raw payload or a
	// Datagram wrapper; replies must use the same shape.
	let wrapDatagrams = false;

	const read = async (): Promise<Uint8Array | undefined> => {
		const { value, done } = await reader.read();
		if (done) return undefined;
		if (value instanceof Uint8Array) return value;
		wrapDatagrams = true;
		return value.data;
	};
	const reply = (datagram: Uint8Array): void => {
		writer.write(wrapDatagrams ? new Datagram(datagram) : datagram).catch(() => {});
	};

	try {
		let upstream: WebSocket | undefined;
		for (let packet; (packet = await read()); ) {
			if (!upstream) {
				const route = routePacket(packet);
				if (!route) continue;
				if (stateInFlow && route.fresh) {
					await ownConnection(env, fetchApp, route, remote, packet, read, reply, () => reader.cancel());
					return;
				}
				const relay = await attach(env, route, stateInFlow ? "relay" : "flow", remote);
				if (!relay) continue;
				relay.addEventListener("message", (event) => {
					if (event.data instanceof ArrayBuffer) reply(new Uint8Array(event.data));
				});
				const detach = () => {
					if (upstream === relay) upstream = undefined;
				};
				relay.addEventListener("close", detach);
				relay.addEventListener("error", detach);
				upstream = relay;
			}
			upstream.send(packet);
		}
		upstream?.close(1000, "flow ended");
	} finally {
		reader.releaseLock();
		writer.releaseLock();
	}
}

/** Run the QUIC connection(s) opened on this flow until they have all closed. */
async function ownConnection(
	env: Env,
	fetchApp: FetchApp,
	route: Route,
	remote: string,
	firstPacket: Uint8Array,
	read: () => Promise<Uint8Array | undefined>,
	reply: (datagram: Uint8Array) => void,
	stopReading: () => Promise<void>,
): Promise<void> {
	// Where flows from the client's other addresses will find us.
	const board = await attach(env, route, "owner", remote);
	let flowOpen = true;
	let finish!: () => void;
	const finished = new Promise<void>((resolve) => (finish = resolve));

	const engine = new QuicEngine({
		cidPrefix: prefixFromKey(route.key),
		cert: env.TLS_CERT,
		key: env.TLS_KEY,
		fetch: fetchApp,
		send: (destination, datagram) => {
			if (flowOpen && destination === remote) {
				reply(datagram);
			} else if (board?.readyState === WebSocket.OPEN) {
				board.send(encodeFrame(destination, datagram));
			}
		},
		finished: () => {
			finish();
			stopReading().catch(() => {});
		},
	});
	board?.addEventListener("message", (event) => {
		if (!(event.data instanceof ArrayBuffer)) return;
		const { remote, datagram } = decodeFrame(new Uint8Array(event.data));
		engine.recv(remote, datagram);
	});

	try {
		engine.recv(remote, firstPacket);
		for (let packet; (packet = await read()); ) {
			engine.recv(remote, packet);
		}
		// The flow has gone quiet, but the client may have moved to another
		// address: stay until the connections close or time out.
		flowOpen = false;
		await finished;
	} finally {
		engine.close();
		board?.close(1000, "connection closed");
	}
}
