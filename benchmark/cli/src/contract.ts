/**
 * The results-server API, version 1. The site keeps a synced copy of this contract; a change here
 * lands together with the server change in one PR.
 */
export const ROUTES = {
	/** GET, authenticated. */
	whoami: '/api/v1/whoami',
	/** POST a `ResultDocument`, authenticated. GET (public) lists run summaries for `status`. */
	runs: '/api/v1/runs',
} as const;

export interface WhoamiResponse {
	login: string;
	githubId: number;
	member: boolean;
	tokenExpiresAt: string | null;
}

export interface SubmitResponse {
	runId: string;
	/** The same user already submitted this exact document; nothing was stored. */
	duplicate: boolean;
}

export interface RunsQuery {
	login: string;
	profileHash?: string;
	runtime?: 'node' | 'bun';
}

export interface RunSummary {
	runId: string;
	login: string;
	profileHash: string;
	rocksdbJsVersion: string;
	runtime: { name: 'node' | 'bun'; version: string };
	suite: { version: string; mode: 'essential' | 'full' };
	/** A skipped result carries the result document's reason, which tells a feature skip from a `skipIf`. */
	results: Array<
		| { id: string; workloadHash: string; status: 'ok' }
		| { id: string; workloadHash: string; status: 'skipped'; reason: string }
	>;
	submittedAt: string;
}

export interface RunsResponse {
	runs: RunSummary[];
}

export interface ErrorResponse {
	error: string;
	code: string;
}
