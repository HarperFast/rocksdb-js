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
	/** False, storing nothing, when the id exists; the run and its document are stored together. */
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

// Per cache and worker thread, so concurrent first submits of one suite fetch its tarball once.
const manifestLoads = new WeakMap<ManifestCache, Map<string, Promise<RuleManifest>>>();

export function loadManifest(
	deps: Pick<SubmitDeps, 'npm' | 'manifests' | 'now'>,
	version: string
): Promise<RuleManifest> {
	let loads = manifestLoads.get(deps.manifests);
	if (!loads) {
		loads = new Map();
		manifestLoads.set(deps.manifests, loads);
	}
	const pending = loads.get(version);
	if (pending) {
		return pending;
	}
	const load = readManifest(deps, version).finally(() => loads.delete(version));
	loads.set(version, load);
	return load;
}

async function readManifest(
	deps: Pick<SubmitDeps, 'npm' | 'manifests' | 'now'>,
	version: string
): Promise<RuleManifest> {
	const cached = await deps.manifests.get(version);
	if (cached) {
		try {
			return validateManifest(cached, version);
		} catch {
			// A row an older validator admitted is replaced from npm, which stays authoritative.
		}
	}
	const fetched = await fetchSuiteManifest(deps.npm, version);
	const manifest = validateManifest(fetched.manifest, version);
	await deps.manifests.put(version, manifest, fetched.integrity, deps.now());
	return manifest;
}

/**
 * Every check runs before anything is stored. The request quota is taken before the document is
 * validated, and the submit quota before any GitHub or npm call, so a refused request costs nothing
 * upstream. A resubmitted document is answered before the submit quota and membership: the caller
 * already holds a valid token for this account, the answer names only a run id derived from what it
 * sent, and nothing is stored.
 */
export async function submitRun(
	deps: SubmitDeps,
	githubId: number,
	body: unknown
): Promise<{ created: boolean; response: SubmitResponse }> {
	assertSubmissionsOpen(deps.settings, githubId);
	await reserve(deps.quota, RATE_RULES.submitRequest, githubId, deps.now());
	const document = validateDocument(body);
	checkDocument(document);
	const runId = runKey(githubId, document);
	if (await deps.runs.exists(runId)) {
		return { created: false, response: { runId, duplicate: true } };
	}
	await reserve(deps.quota, RATE_RULES.submit, githubId, deps.now());
	const login = await requireMember(deps.github, githubId);
	await verifyRelease(deps.npm, document);
	checkAgainstManifest(document, await loadManifest(deps, document.suite.version));
	const created = await deps.runs.admit(
		runRecord(runId, githubId, login, document, deps.now()),
		document
	);
	return { created, response: { runId, duplicate: !created } };
}
