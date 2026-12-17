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

/**
 * Pick the Durable Object key for the first packet of a UDP flow, or
 * undefined if the packet cannot belong to any connection.
 */
export function routePacket(packet: Uint8Array): string | undefined {
	if (packet.byteLength < 1 + CID_LEN) return undefined;
	const first = packet[0];

	if ((first & 0x80) === 0) {
		// Short header: the destination connection ID is one of ours.
		return hex(packet.subarray(1, 1 + CID_PREFIX_LEN));
	}

	// Long header: flags, version (4), DCID length (1), DCID.
	const version = new DataView(packet.buffer, packet.byteOffset).getUint32(1);
	const isInitial = (first & 0x30) === 0x00;
	if (version === 0 || isInitial) {
		// A new connection (its DCID was chosen by the client): new object.
		return hex(crypto.getRandomValues(new Uint8Array(CID_PREFIX_LEN)));
	}
	// Handshake packets are addressed to a connection ID we issued.
	if (packet[5] !== CID_LEN || packet.byteLength < 6 + CID_LEN) return undefined;
	return hex(packet.subarray(6, 6 + CID_PREFIX_LEN));
}
