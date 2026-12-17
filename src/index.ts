import { app } from "./app";
import { serveQuic } from "./quic";

interface Env {
	/** PEM certificate chain for the Spectrum hostname (secret). */
	TLS_CERT?: string;
	/** PEM private key (secret). */
	TLS_KEY?: string;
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
	fetch(request: Request): Promise<Response> {
		return app(request, "http");
	},
} satisfies ExportedHandler<Env>;
