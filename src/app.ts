/**
 * The application. It is an ordinary fetch-style handler and is served both
 * over HTTP/3 (QUIC terminated inside the Worker) and over the Worker's
 * normal HTTP entrypoint.
 */
export async function app(request: Request, transport: "h3-in-worker" | "http"): Promise<Response> {
	const url = new URL(request.url);

	if (url.pathname === "/") {
		return Response.json({
			message: "Hello from a QUIC server running inside a Cloudflare Worker!",
			transport,
			method: request.method,
			url: request.url,
			headers: Object.fromEntries(request.headers),
		});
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
