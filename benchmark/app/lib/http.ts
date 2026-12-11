import { UpstreamError } from './errors.ts';

export interface BoundedResponse {
	status: number;
	body: Buffer;
}

export interface FetchLimits {
	timeoutMs: number;
	maxBytes: number;
}

export type Fetch = typeof fetch;

/**
 * One outbound request with a deadline covering the body, a body size cap, and no redirects: a
 * redirect is an upstream failure, so a credential sent to GitHub or npm never follows it elsewhere.
 * The error names only the origin and path, never a query or credential.
 */
export async function fetchBounded(
	url: URL,
	init: RequestInit,
	limits: FetchLimits,
	doFetch: Fetch = fetch
): Promise<BoundedResponse> {
	const target = `${init.method ?? 'GET'} ${url.origin}${url.pathname}`;
	let response: Response;
	try {
		response = await doFetch(url, {
			...init,
			redirect: 'manual',
			signal: AbortSignal.timeout(limits.timeoutMs),
		});
	} catch (error) {
		throw new UpstreamError(`${target} failed: ${(error as Error).message}`, { cause: error });
	}
	if (response.status >= 300 && response.status < 400) {
		await discard(response);
		throw new UpstreamError(`${target} redirected (HTTP ${response.status})`);
	}
	const declared = Number(response.headers.get('content-length'));
	if (declared > limits.maxBytes) {
		await discard(response);
		throw new UpstreamError(`${target} returned more than ${limits.maxBytes} bytes`);
	}
	const chunks: Uint8Array[] = [];
	let size = 0;
	try {
		for await (const chunk of response.body ?? []) {
			size += chunk.byteLength;
			if (size > limits.maxBytes) {
				throw new UpstreamError(`${target} returned more than ${limits.maxBytes} bytes`);
			}
			chunks.push(chunk);
		}
	} catch (error) {
		if (error instanceof UpstreamError) {
			throw error;
		}
		throw new UpstreamError(`${target} failed: ${(error as Error).message}`, { cause: error });
	}
	return { status: response.status, body: Buffer.concat(chunks) };
}

/** The request already failed; a body that also fails to cancel changes nothing about why. */
async function discard(response: Response): Promise<void> {
	try {
		await response.body?.cancel();
	} catch {}
}

export function parseJsonBody(response: BoundedResponse, what: string): unknown {
	try {
		return JSON.parse(response.body.toString('utf8'));
	} catch (error) {
		throw new UpstreamError(`${what} returned invalid JSON`, { cause: error });
	}
}

export function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === 'object' && !Array.isArray(value);
}
