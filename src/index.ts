import { app } from "./app";
import type { Env } from "./env";
import { handleFlow } from "./flow";

export default {
	// Inbound UDP flow (Spectrum, or the [[connect]] trigger in `wrangler dev`).
	async connect(socket: Socket, env: Env, ctx: ExecutionContext): Promise<void> {
		if (socket.protocol !== "udp") {
			await socket.close();
			return;
		}
		if (!env.TLS_CERT || !env.TLS_KEY) {
			// Never fall back to a made-up certificate: clients would rightly
			// reject it, and nothing would point at the missing secrets.
			console.error("QUIC is disabled: set the TLS_CERT and TLS_KEY secrets (locally: npm run dev:cert)");
			await socket.close();
			return;
		}
		await handleFlow(socket, {
			cert: env.TLS_CERT,
			key: env.TLS_KEY,
			fetch: (request) => app(request, env, ctx, "h3-in-worker"),
		});
	},

	// The same app over the Worker's regular HTTP entrypoint.
	async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
		const response = await app(request, env, ctx, "http");
		if (!env.ALT_SVC) return response;
		const headers = new Headers(response.headers);
		headers.set("alt-svc", env.ALT_SVC);
		return new Response(response.body, { status: response.status, statusText: response.statusText, headers });
	},
} satisfies ExportedHandler<Env>;
