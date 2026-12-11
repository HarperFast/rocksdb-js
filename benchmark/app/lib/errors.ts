/** A refusal the API reports to the caller as an `ErrorResponse` with this status and code. */
export class ApiError extends Error {
	readonly statusCode: number;
	readonly code: string;

	constructor(statusCode: number, code: string, message: string, options?: ErrorOptions) {
		super(message, options);
		this.name = 'ApiError';
		this.statusCode = statusCode;
		this.code = code;
	}
}

/** GitHub or npm failed, timed out, or answered with something unexpected; the request fails closed. */
export class UpstreamError extends Error {
	constructor(message: string, options?: ErrorOptions) {
		super(message, options);
		this.name = 'UpstreamError';
	}
}
