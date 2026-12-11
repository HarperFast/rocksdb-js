import {
	MAX_STATUS_VERSIONS,
	type RunSummary,
	type StatusQuery,
	type StatusResponse,
} from '../shared/contract.ts';
import { runMatches, STABLE_VERSION } from '../shared/rules.ts';
import { ApiError } from './errors.ts';
import { type RunRecord, runSummary } from './runs.ts';

export interface QueryParameters {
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
 * Rows read for one release before the lookup gives up. A miss past it would read as "no run" and
 * make the CLI re-run the release, so the request fails instead.
 */
export const MAX_STATUS_SCAN_ROWS = 100;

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
		query.runtimeMajor = positiveInteger(runtimeMajor, 'runtimeMajor');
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

/** The runs of `query.githubId` for one release on `query.runtime` (and profile, when set), newest first. */
export type RunCandidates = (query: StatusQuery, version: string) => AsyncIterable<RunRecord>;

/** One entry per requested version, in request order, so the answer is complete without paging. */
export async function readStatus(
	query: StatusQuery,
	candidates: RunCandidates
): Promise<StatusResponse> {
	const runtime = { name: query.runtime, major: query.runtimeMajor };
	const find = async (version: string): Promise<RunSummary | null> => {
		let scanned = 0;
		for await (const record of candidates(query, version)) {
			if (++scanned > MAX_STATUS_SCAN_ROWS) {
				throw new ApiError(
					422,
					'too-many-runs',
					`More than ${MAX_STATUS_SCAN_ROWS} runs of ${version} to search; narrow the query with profileHash`
				);
			}
			if (record.hidden || (query.profileHash && record.profileHash !== query.profileHash)) {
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
		releases.push({ version, run: await find(version) });
	}
	return { releases };
}
