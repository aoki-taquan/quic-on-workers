import type { QuicConnection } from "./durable";

export interface Env {
	QUIC: DurableObjectNamespace<QuicConnection>;
	/** PEM certificate chain for the Spectrum hostname (secret). */
	TLS_CERT?: string;
	/** PEM private key (secret). */
	TLS_KEY?: string;
	/**
	 * Where QUIC connection state lives.
	 * - "flow" (default): in the connect() invocation of the UDP flow that
	 *   opened the connection. Packets skip the Durable Object unless the
	 *   client has changed address.
	 * - "durable-object": in the Durable Object. Every packet goes through it.
	 */
	QUIC_STATE?: "flow" | "durable-object";
	/**
	 * Alt-Svc value advertised on plain HTTP responses so browsers discover
	 * the QUIC endpoint, e.g. `h3="quic.example.com:443"; ma=86400`.
	 */
	ALT_SVC?: string;
}
