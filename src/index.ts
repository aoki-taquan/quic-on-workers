import { WorkerEntrypoint } from "cloudflare:workers";
import { app } from "./app";
import type { Env } from "./env";
import { handleFlow } from "./flow";

export { QuicConnection } from "./durable";

/**
 * Entrypoint for HTTP/3 requests. The QUIC code calls it through
 * `ctx.exports`, so every request runs as its own invocation with its own
 * `ctx.waitUntil` and limits, exactly like a request to `fetch()` below.
 * It is not reachable from outside the Worker.
 */
export class H3App extends WorkerEntrypoint<Env> {
	fetch(request: Request): Promise<Response> {
		return app(request, this.env, this.ctx, "h3-in-worker");
	}
}

export default {
	// Inbound UDP flow (Spectrum, or the [[connect]] trigger in `wrangler dev`).
	async connect(socket: Socket, env: Env, ctx: ExecutionContext): Promise<void> {
		if (socket.protocol !== "udp") {
			await socket.close();
			return;
		}
		await handleFlow(socket, env, (request) => ctx.exports.H3App.fetch(request));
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
