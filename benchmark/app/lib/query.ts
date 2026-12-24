import { ApiError } from './errors.ts';

/** The canonical decimal form the CLI and the dashboard send, within the nine digits a stored major has. */
export function parseRuntimeMajor(value: string): number {
	if (!/^(0|[1-9]\d{0,8})$/.test(value)) {
		throw new ApiError(
			400,
			'invalid-request',
			'runtimeMajor must be an integer from 0 to 999999999'
		);
	}
	return Number(value);
}
