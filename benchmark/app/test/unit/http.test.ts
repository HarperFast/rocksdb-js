import { UpstreamError } from '../../lib/errors.ts';
import { fetchBounded } from '../../lib/http.ts';
import assert from 'node:assert';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, describe, test } from 'node:test';

describe('fetchBounded', () => {
	let server: Server;
	let base: string;
	const limits = { timeoutMs: 1000, maxBytes: 16 };

	before(async () => {
		server = createServer((request, response) => {
			const path = new URL(request.url ?? '/', 'http://localhost').pathname;
			if (path === '/redirect') {
				response.writeHead(302, { location: 'http://example.com/' }).end();
			} else if (path === '/large') {
				response.writeHead(200).end('x'.repeat(17));
			} else if (path === '/chunked') {
				response.writeHead(200);
				response.write('x'.repeat(10));
				response.end('x'.repeat(10));
			} else if (path === '/slow') {
				setTimeout(() => response.writeHead(200).end('late'), 2000);
			} else {
				response.writeHead(404).end('{}');
			}
		});
		await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
		base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
	});

	after(() => {
		server.closeAllConnections();
		server.close();
	});

	const failsWith = (pattern: RegExp) => (error: unknown) =>
		error instanceof UpstreamError && pattern.test(error.message);

	test('returns the status and body', async () => {
		const response = await fetchBounded(new URL(`${base}/missing`), {}, limits);
		assert.strictEqual(response.status, 404);
		assert.strictEqual(response.body.toString(), '{}');
	});

	test('treats a redirect as a failure instead of following it', async () => {
		await assert.rejects(
			fetchBounded(new URL(`${base}/redirect`), {}, limits),
			failsWith(/redirected/)
		);
	});

	test('caps the body by declared length and by bytes read', async () => {
		await assert.rejects(
			fetchBounded(new URL(`${base}/large`), {}, limits),
			failsWith(/more than 16/)
		);
		await assert.rejects(
			fetchBounded(new URL(`${base}/chunked`), {}, limits),
			failsWith(/more than 16/)
		);
	});

	test('times out', async () => {
		await assert.rejects(
			fetchBounded(new URL(`${base}/slow`), {}, { ...limits, timeoutMs: 100 }),
			failsWith(/failed/)
		);
	});

	test('names neither the query nor credentials in errors', async () => {
		await assert.rejects(
			fetchBounded(
				new URL(`${base}/redirect?secret=1`),
				{ headers: { authorization: 'token' } },
				limits
			),
			(error: Error) => !error.message.includes('secret') && !error.message.includes('token')
		);
	});

	test('a body that fails to cancel is still an upstream failure', async () => {
		const failingBody = () =>
			new ReadableStream({
				cancel() {
					throw new Error('cancel failed');
				},
			});
		for (const response of [
			() => new Response(failingBody(), { status: 302, headers: { location: '/elsewhere' } }),
			() => new Response(failingBody(), { status: 200, headers: { 'content-length': '17' } }),
		]) {
			await assert.rejects(
				fetchBounded(new URL(`${base}/any`), {}, limits, async () => response()),
				failsWith(/redirected|more than 16/)
			);
		}
	});
});
