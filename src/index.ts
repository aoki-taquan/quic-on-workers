import { app } from "./app";
import { serveQuic } from "./quic";

interface Env {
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

export default {
	// Inbound UDP flow (Spectrum, or the [[connect]] trigger in `wrangler dev`).
	async connect(socket: Socket, env: Env): Promise<void> {
		if (socket.protocol !== "udp") {
			await socket.close();
			return;
		}
		await serveQuic(socket, {
			cert: env.TLS_CERT,
			key: env.TLS_KEY,
			fetch: (request) => app(request, "h3-in-worker"),
		});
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
