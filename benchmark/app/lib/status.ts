import {
	MAX_STATUS_VERSIONS,
	RESPONSE_TOO_LARGE_CODE,
	type RunSummary,
	type StatusQuery,
	type StatusResponse,
	TOO_MANY_RUNS_CODE,
} from '../shared/contract.ts';
import { runMatches, STABLE_VERSION } from '../shared/rules.ts';
import { ApiError } from './errors.ts';
import { parseRuntimeMajor } from './query.ts';
import { type RunRecord, runSummary } from './runs.ts';

interface QueryParameters {
	get(name: string): string | null;
}

function invalid(message: string): ApiError {
	return new ApiError(400, 'invalid-request', message);
}

function positiveInteger(value: string, name: string): number {
	const parsed = /^\d{1,15}$/.test(value) ? Number(value) : NaN;
	if (!Number.isSafeInteger(parsed)) {
		throw invalid(`${name} must be a non-negative integer`);
	}
	return parsed;
}

/**
 * Rows one request reads across all its versions. The store narrows by account, release, runtime
 * and, when given, runtime major; rows the profile and mode filters refuse count too.
 */
export const MAX_STATUS_REQUEST_ROWS = 5 * MAX_STATUS_VERSIONS;
/** A summary can carry thousands of results, so the row budget alone does not bound the body. */
export const MAX_STATUS_RESPONSE_BYTES = 8 * 1024 * 1024;

export function parseStatusQuery(parameters: QueryParameters): StatusQuery {
	const githubId = positiveInteger(parameters.get('githubId') ?? '', 'githubId');
	if (githubId === 0) {
		throw invalid('githubId must be positive');
	}
	const versions = (parameters.get('versions') ?? '').split(',').map((version) => version.trim());
	if (versions.length > MAX_STATUS_VERSIONS) {
		throw invalid(`At most ${MAX_STATUS_VERSIONS} versions per request`);
	}
	if (versions.some((version) => !STABLE_VERSION.test(version))) {
		throw invalid('versions must be comma-separated stable release versions');
	}
	if (new Set(versions).size !== versions.length) {
		throw invalid('versions must not repeat');
	}
	const runtime = parameters.get('runtime');
	if (runtime !== 'node' && runtime !== 'bun') {
		throw invalid('runtime must be node or bun');
	}
	const mode = parameters.get('mode');
	if (mode !== 'essential' && mode !== 'full') {
		throw invalid('mode must be essential or full');
	}
	const query: StatusQuery = { githubId, versions, runtime, mode };
	const runtimeMajor = parameters.get('runtimeMajor');
	if (runtimeMajor !== null) {
		query.runtimeMajor = parseRuntimeMajor(runtimeMajor);
	}
	const profileHash = parameters.get('profileHash');
	if (profileHash !== null) {
		if (!/^[0-9a-f]{64}$/.test(profileHash)) {
			throw invalid('profileHash must be 64 lowercase hex digits');
		}
		query.profileHash = profileHash;
	}
	return query;
}

/**
 * The visible runs of `query.githubId` for one release on `query.runtime` (and `query.runtimeMajor`,
 * when set), newest first, at most `limit` of them. Runs `couldMatch` refuses are skipped, though
 * they still count against the request's row budget.
 */
type RunCandidates = (
	query: StatusQuery,
	version: string,
	limit: number
) => AsyncIterable<RunRecord>;

function couldMatch(record: RunRecord, query: StatusQuery): boolean {
	return (
		!record.hidden &&
		(query.runtimeMajor === undefined || record.runtimeMajor === query.runtimeMajor) &&
		(query.profileHash === undefined || record.profileHash === query.profileHash) &&
		(query.mode === 'essential' || record.suiteMode === 'full')
	);
}

function tooManyRows(): ApiError {
	return new ApiError(
		422,
		TOO_MANY_RUNS_CODE,
		`More than ${MAX_STATUS_REQUEST_ROWS} runs to search for this request; ask for fewer versions`
	);
}

function tooLarge(): ApiError {
	return new ApiError(
		422,
		RESPONSE_TOO_LARGE_CODE,
		`The response would exceed ${MAX_STATUS_RESPONSE_BYTES} bytes; ask for fewer versions`
	);
}

export async function readStatus(
	query: StatusQuery,
	candidates: RunCandidates
): Promise<StatusResponse> {
	const runtime = { name: query.runtime, major: query.runtimeMajor };
	let rows = 0;
	// The envelope and every entry, misses included, so the body cannot pass the cap.
	let bytes = Buffer.byteLength(JSON.stringify({ releases: [] }));
	const charge = (entry: StatusResponse['releases'][number]) => {
		bytes += Buffer.byteLength(JSON.stringify(entry)) + 1;
		if (bytes > MAX_STATUS_RESPONSE_BYTES) {
			throw tooLarge();
		}
	};
	const find = async (version: string): Promise<RunSummary | null> => {
		// One past the remaining budget, so a request that needs more is refused rather than cut short.
		for await (const record of candidates(query, version, MAX_STATUS_REQUEST_ROWS - rows + 1)) {
			if (++rows > MAX_STATUS_REQUEST_ROWS) {
				throw tooManyRows();
			}
			if (!couldMatch(record, query)) {
				continue;
			}
			const summary = runSummary(record);
			if (runMatches(summary, version, query.mode, runtime)) {
				return summary;
			}
		}
		return null;
	};
	const releases: StatusResponse['releases'] = [];
	for (const version of query.versions) {
		const entry = { version, run: await find(version) };
		charge(entry);
		releases.push(entry);
	}
	return { releases };
}
