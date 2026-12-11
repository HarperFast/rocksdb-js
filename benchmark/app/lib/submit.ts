import type { SubmitResponse } from '../shared/contract.ts';
import type { RuleManifest } from '../shared/rules.ts';
import { runKey } from './canonical-json.ts';
import {
	checkAgainstManifest,
	checkDocument,
	type ResultDocument,
	validateDocument,
	validateManifest,
} from './documents.ts';
import { ApiError } from './errors.ts';
import type { GithubClient } from './github.ts';
import { fetchSuiteManifest, type NpmClient, verifyRelease } from './npm.ts';
import { type CounterStore, RATE_RULES, reserve } from './rate-limit.ts';
import { type RunRecord, runRecord } from './runs.ts';
import { assertSubmissionsOpen, type Settings } from './settings.ts';

export interface ManifestCache {
	get(version: string): Promise<RuleManifest | undefined>;
	put(version: string, manifest: RuleManifest, integrity: string, fetchedAt: number): Promise<void>;
}

export interface RunStore {
	exists(id: string): Promise<boolean>;
	/** Stores the run and its document together unless the id exists; true when it stored them. */
	admit(record: RunRecord, document: ResultDocument): Promise<boolean>;
}

export interface SubmitDeps {
	settings: Settings;
	now: () => number;
	quota: CounterStore;
	github: Pick<GithubClient, 'membership'>;
	npm: NpmClient;
	manifests: ManifestCache;
	runs: RunStore;
}

/** The caller's current login, or a 403 when the account is not an active HarperFast member. */
export async function requireMember(
	github: Pick<GithubClient, 'membership'>,
	githubId: number
): Promise<string> {
	const { login, member } = await github.membership(githubId);
	if (!member || !login) {
		throw new ApiError(403, 'not-a-member', 'Only HarperFast organization members may do this');
	}
	return login;
}

/** The suite's manifest, from the cache or else from its verified npm tarball, which is then cached. */
export async function loadManifest(
	deps: Pick<SubmitDeps, 'npm' | 'manifests' | 'now'>,
	version: string
): Promise<RuleManifest> {
	const cached = await deps.manifests.get(version);
	if (cached) {
		return cached;
	}
	const fetched = await fetchSuiteManifest(deps.npm, version);
	const manifest = validateManifest(fetched.manifest, version);
	await deps.manifests.put(version, manifest, fetched.integrity, deps.now());
	return manifest;
}

/**
 * Admits a result document for `githubId`. Every check runs before anything is stored: the
 * submissions switch, the schema and local checks, the quota (reserved before any GitHub or npm
 * call, so a refused request costs nothing upstream), membership, the npm release, and the suite
 * manifest. Resubmitting a stored document is reported as a duplicate.
 */
export async function submitRun(
	deps: SubmitDeps,
	githubId: number,
	body: unknown
): Promise<{ created: boolean; response: SubmitResponse }> {
	assertSubmissionsOpen(deps.settings, githubId);
	const document = validateDocument(body);
	checkDocument(document);
	await reserve(deps.quota, RATE_RULES.submit, githubId, deps.now());
	const login = await requireMember(deps.github, githubId);
	const runId = runKey(githubId, document);
	if (await deps.runs.exists(runId)) {
		return { created: false, response: { runId, duplicate: true } };
	}
	await verifyRelease(deps.npm, document);
	checkAgainstManifest(document, await loadManifest(deps, document.suite.version));
	const created = await deps.runs.admit(
		runRecord(runId, githubId, login, document, deps.now()),
		document
	);
	return { created, response: { runId, duplicate: !created } };
}
