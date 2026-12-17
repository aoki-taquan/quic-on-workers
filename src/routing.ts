/**
 * Stateless packet routing by QUIC connection ID.
 *
 * Every connection ID the server issues is 16 bytes and starts with an 8-byte
 * prefix naming the Durable Object that owns the connection. A packet can
 * therefore be routed without any per-client state, which is what lets a
 * connection survive the client changing IP address or port: the new UDP
 * flow carries the same connection ID and lands on the same object.
 */

export const CID_PREFIX_LEN = 8;
const CID_LEN = 16;

const hex = (bytes: Uint8Array): string =>
	Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");

export function prefixFromKey(key: string): Uint8Array {
	return Uint8Array.from(key.match(/../g) ?? [], (byte) => parseInt(byte, 16));
}

export interface Route {
	/** Name of the Durable Object for the connection. */
	key: string;
	/** True if the packet starts a new connection (the key was just made up). */
	fresh: boolean;
}

/**
 * Route the first packet of a UDP flow, or return undefined if the packet
 * cannot belong to any connection.
 */
export function routePacket(packet: Uint8Array): Route | undefined {
	if (packet.byteLength < 1 + CID_LEN) return undefined;
	const first = packet[0];

	if ((first & 0x80) === 0) {
		// Short header: the destination connection ID is one of ours.
		return { key: hex(packet.subarray(1, 1 + CID_PREFIX_LEN)), fresh: false };
	}

	// Long header: flags, version (4), DCID length (1), DCID.
	const version = new DataView(packet.buffer, packet.byteOffset).getUint32(1);
	const isInitial = (first & 0x30) === 0x00;
	if (version === 0 || isInitial) {
		// A new connection (its DCID was chosen by the client): new key.
		return { key: hex(crypto.getRandomValues(new Uint8Array(CID_PREFIX_LEN))), fresh: true };
	}
	// Handshake packets are addressed to a connection ID we issued.
	if (packet[5] !== CID_LEN || packet.byteLength < 6 + CID_LEN) return undefined;
	return { key: hex(packet.subarray(6, 6 + CID_PREFIX_LEN)), fresh: false };
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** Tag a datagram with a client address: [address length][address][datagram]. */
export function encodeFrame(remote: string, datagram: Uint8Array): Uint8Array {
	const address = encoder.encode(remote);
	const frame = new Uint8Array(1 + address.byteLength + datagram.byteLength);
	frame[0] = address.byteLength;
	frame.set(address, 1);
	frame.set(datagram, 1 + address.byteLength);
	return frame;
}

export function decodeFrame(frame: Uint8Array): { remote: string; datagram: Uint8Array } {
	const end = 1 + frame[0];
	return { remote: decoder.decode(frame.subarray(1, end)), datagram: frame.subarray(end) };
}
