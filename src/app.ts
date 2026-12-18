import type { Env } from "./env";

/** The part of the execution context an app handler can rely on. */
export type AppContext = Pick<ExecutionContext, "waitUntil">;

/**
 * The application: an ordinary Workers fetch handler. It serves both HTTP/3
 * requests arriving over the QUIC connections this Worker terminates and
 * requests to the Worker's normal HTTP entrypoint.
 *
 * For HTTP/3 it is called directly from the connect() invocation that holds
 * the QUIC connection, so all requests on one connection share that
 * invocation's limits, and `ctx.waitUntil` extends that invocation.
 */
export async function app(
	request: Request,
	env: Env,
	ctx: AppContext,
	transport: "h3-in-worker" | "http",
): Promise<Response> {
	const url = new URL(request.url);

	if (url.pathname === "/") {
		return Response.json({
			message: "Hello from a QUIC server running inside a Cloudflare Worker!",
			transport,
			method: request.method,
			url: request.url,
			clientIp: request.headers.get("cf-connecting-ip"),
			headers: Object.fromEntries(request.headers),
		});
	}

	// Consume a streamed upload and report its size.
	if (url.pathname === "/upload") {
		let bytes = 0;
		if (request.body) {
			for await (const chunk of request.body) bytes += chunk.byteLength;
		}
		return Response.json({ bytes });
	}

	if (url.pathname === "/echo") {
		return new Response(request.body, {
			headers: { "content-type": request.headers.get("content-type") ?? "application/octet-stream" },
		});
	}

	// Streamed response: one line every 200 ms.
	if (url.pathname === "/stream") {
		const encoder = new TextEncoder();
		let n = 0;
		const body = new ReadableStream<Uint8Array>({
			async pull(controller) {
				if (n === 5) return controller.close();
				await new Promise((resolve) => setTimeout(resolve, 200));
				controller.enqueue(encoder.encode(`chunk ${++n} at ${new Date().toISOString()}\n`));
			},
		});
		return new Response(body, { headers: { "content-type": "text/plain" } });
	}

	// /bytes/<n>: n bytes of filler, to exercise flow control.
	const bytes = url.pathname.match(/^\/bytes\/(\d+)$/);
	if (bytes) {
		let remaining = Math.min(Number(bytes[1]), 64 * 1024 * 1024);
		const block = new Uint8Array(16 * 1024).fill(0x61);
		const body = new ReadableStream<Uint8Array>({
			pull(controller) {
				if (remaining === 0) return controller.close();
				const size = Math.min(remaining, block.byteLength);
				remaining -= size;
				controller.enqueue(block.slice(0, size));
			},
		});
		return new Response(body, { headers: { "content-type": "application/octet-stream" } });
	}

	return new Response("Not Found\n", { status: 404 });
}
