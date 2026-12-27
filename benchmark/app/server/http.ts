import { ApiError, UpstreamError } from '../lib/errors.ts';
import type { ErrorResponse } from '../shared/contract.ts';
import { logger } from 'harper';

export interface RequestContext {
	user?: { username?: string };
	headers: { get(name: string): string | null | undefined };
	/**
	 * Harper's client address: the socket's peer, or the PROXY protocol source a trusted front proxy
	 * sends. `X-Forwarded-For` counts only on the socket from Harper's own proxy, which sets it.
	 */
	ip?: string;
}

/** Never passed to `search()`. */
export interface RequestTarget {
	get(name: string): string | null;
	/** The path below the resource's own, such as `/{runId}/hidden`. */
	pathname?: string;
}

export function json(status: number, body: unknown): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: { 'content-type': 'application/json', 'cache-control': 'no-store' },
	});
}

function errorResponse(status: number, code: string, message: string): Response {
	const body: ErrorResponse = { error: message, code };
	return json(status, body);
}

export async function respond(handler: () => Promise<Response>): Promise<Response> {
	try {
		return await handler();
	} catch (error) {
		if (error instanceof ApiError) {
			if (error.statusCode >= 500 && error.code !== 'busy') {
				logger.error?.(`Request refused: ${error.message}`, error.cause);
			}
			return errorResponse(error.statusCode, error.code, error.message);
		}
		if (error instanceof UpstreamError) {
			logger.warn?.(`Upstream request failed: ${error.message}`);
			return errorResponse(
				502,
				'upstream-unavailable',
				'GitHub or npm could not be reached; try again later'
			);
		}
		// A contended record lock (423) or a write refused under one (409) clears on retry.
		const status = (error as { statusCode?: unknown })?.statusCode;
		if (status === 423 || status === 409) {
			return errorResponse(503, 'busy', 'The server is busy; try again');
		}
		logger.error?.('Request failed', error);
		return errorResponse(500, 'internal', 'Internal server error');
	}
}

export async function readJsonBody(data: unknown, context: RequestContext): Promise<unknown> {
	let body: unknown;
	try {
		body = await data;
	} catch (error) {
		// Harper's body cap (`http.maxRequestBodySize`) surfaces here, as a rejection with status 413.
		if ((error as { statusCode?: unknown }).statusCode === 413) {
			throw new ApiError(413, 'payload-too-large', 'The request body is too large');
		}
		throw new ApiError(400, 'invalid-request', 'The request body could not be parsed');
	}
	if (!/^application\/json\s*(;|$)/i.test(context.headers.get('content-type') ?? '')) {
		throw new ApiError(415, 'unsupported-media-type', 'Send the request body as application/json');
	}
	return body;
}
