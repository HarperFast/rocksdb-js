import { DASHBOARD_ROUTES, parseSeriesQuery, readProfiles, readSeries } from '../lib/dashboard.ts';
import { ApiError } from '../lib/errors.ts';
import { exchangeToken } from '../lib/exchange.ts';
import { createGate, type Gate } from '../lib/gate.ts';
import { isRecord } from '../lib/http.ts';
import { RATE_RULES, addressSubject, reserve, reserveForAddress } from '../lib/rate-limit.ts';
import { githubAuthResponse } from '../lib/settings.ts';
import { parseStatusQuery, readStatus } from '../lib/status.ts';
import { requireMember, submitRun } from '../lib/submit.ts';
import { authenticate } from '../server/auth.ts';
import {
	json,
	readJsonBody,
	type RequestContext,
	type RequestTarget,
	respond,
} from '../server/http.ts';
import { currentSettings, githubClient, npmClient } from '../server/services.ts';
import { counters, inTransaction, manifestCache, runStore, tokenStore } from '../server/store.ts';
import { type HideResponse, ROUTES, type WhoamiResponse } from '../shared/contract.ts';
import { logger, Resource } from 'harper';

/**
 * Harper types `Resource`'s static verbs as its transactional wrappers, which a plain static override
 * cannot satisfy. Each method authorizes its own requests, since a submit token arrives as the
 * permissionless `bench_submitter` user.
 */
const ApiResource = Resource as unknown as abstract new () => object;

export class Whoami extends ApiResource {
	static path = ROUTES.whoami;

	static async get(_target: RequestTarget, context: RequestContext): Promise<Response> {
		return respond(async () => {
			const now = Date.now();
			const token = await authenticate(context, now);
			await reserve(counters, RATE_RULES.account, token.githubId, now);
			const { login, member } = await githubClient(currentSettings()).membership(token.githubId);
			if (!login) {
				throw new ApiError(403, 'not-a-member', 'GitHub no longer has this account');
			}
			const body: WhoamiResponse = {
				login,
				githubId: token.githubId,
				member,
				tokenExpiresAt: new Date(token.expiresAt).toISOString(),
			};
			return json(200, body);
		});
	}
}

async function submit(data: unknown, context: RequestContext): Promise<Response> {
	const token = await authenticate(context, Date.now());
	const body = await readJsonBody(data, context);
	const settings = currentSettings();
	const { created, response } = await submitRun(
		{
			settings,
			now: Date.now,
			quota: counters,
			github: githubClient(settings),
			npm: npmClient(settings),
			manifests: manifestCache,
			runs: runStore,
		},
		token.githubId,
		body
	);
	return json(created ? 201 : 200, response);
}

async function setHidden(runId: string, data: unknown, context: RequestContext): Promise<Response> {
	const now = Date.now();
	const token = await authenticate(context, now);
	const body = await readJsonBody(data, context);
	if (!isRecord(body) || typeof body.hidden !== 'boolean') {
		throw new ApiError(400, 'invalid-request', 'Expected { hidden: boolean }');
	}
	await reserve(counters, RATE_RULES.account, token.githubId, now);
	await requireMember(githubClient(currentSettings()), token.githubId);
	const run = await runStore.get(runId);
	if (!run) {
		throw new ApiError(404, 'not-found', 'No such run');
	}
	if (run.githubId !== token.githubId) {
		throw new ApiError(403, 'not-owner', 'Only the submitter may hide a run');
	}
	await runStore.setHidden(run, body.hidden);
	const response: HideResponse = { runId, hidden: body.hidden };
	return json(200, response);
}

/** Also serves `ROUTES.runHidden`, which Harper 5.4 routes here as a sub-path (DESIGN.md). */
export class Runs extends ApiResource {
	static path = ROUTES.runs;

	static async post(
		target: RequestTarget,
		data: unknown,
		context: RequestContext
	): Promise<Response> {
		return respond(async () => {
			const subPath = target.pathname ?? '';
			if (subPath === '' || subPath === '/') {
				return submit(data, context);
			}
			const hidden = /^\/([0-9a-f]{64})\/hidden$/.exec(subPath);
			if (!hidden) {
				throw new ApiError(404, 'not-found', 'No such route');
			}
			return setHidden(hidden[1], data, context);
		});
	}
}

export class Status extends ApiResource {
	static path = ROUTES.status;

	static async get(target: RequestTarget, context: RequestContext): Promise<Response> {
		return respond(async () => {
			const query = parseStatusQuery(target);
			return gatedRead(statusReads, context, async () => {
				await reserveForAddress(
					counters,
					RATE_RULES.statusAddress,
					context.ip,
					Date.now(),
					RATE_RULES.statusUnaddressed
				);
				// The rollout checklist reads this to confirm Fabric keeps client addresses apart.
				logger.debug?.(`Status request from ${context.ip ?? 'no address'}`);
				const response = await inTransaction((context) =>
					readStatus(query, (statusQuery, version, limit) =>
						runStore.candidates(statusQuery, version, limit, context)
					)
				);
				return json(200, response);
			});
		});
	}
}

/** Harper hands a resource every path below its own; these reads answer only their exact path. */
function requireExactPath(target: RequestTarget): void {
	const subPath = target.pathname ?? '';
	if (subPath !== '' && subPath !== '/') {
		throw new ApiError(404, 'not-found', 'No such route');
	}
}

async function reserveRead(context: RequestContext): Promise<void> {
	await reserveForAddress(
		counters,
		RATE_RULES.readAddress,
		context.ip,
		Date.now(),
		RATE_RULES.readUnaddressed
	);
}

/** Separate admission queues, so a burst of either read cannot take the other's slots. */
const dashboardReads = createGate({ running: 2, queued: 32, perSubject: 4, maxWaitMs: 5000 });
const statusReads = createGate({ running: 2, queued: 32, perSubject: 4, maxWaitMs: 5000 });

/**
 * Per worker thread: a burst of reads would otherwise hold that many decoded windows or status
 * bodies at once. Callers reserve quota inside `work`, so a refused burst spends neither quota nor a
 * counter transaction; the per-client share is keyed by the same subject as the quota, and requests
 * with no address share one.
 */
function gatedRead(
	gate: Gate,
	context: RequestContext,
	work: () => Promise<Response>
): Promise<Response> {
	return gate.run(context.ip ? addressSubject(context.ip) : 'unaddressed', work);
}

function dashboardRead(context: RequestContext, work: () => Promise<Response>): Promise<Response> {
	return gatedRead(dashboardReads, context, async () => {
		await reserveRead(context);
		return work();
	});
}

export class Profiles extends ApiResource {
	static path = DASHBOARD_ROUTES.profiles;

	static async get(target: RequestTarget, context: RequestContext): Promise<Response> {
		return respond(async () => {
			requireExactPath(target);
			return dashboardRead(context, async () =>
				json(200, await inTransaction((txn) => readProfiles(runStore.recent(txn))))
			);
		});
	}
}

export class Series extends ApiResource {
	static path = DASHBOARD_ROUTES.series;

	static async get(target: RequestTarget, context: RequestContext): Promise<Response> {
		return respond(async () => {
			requireExactPath(target);
			const query = parseSeriesQuery(target);
			return dashboardRead(context, async () =>
				json(200, await inTransaction((txn) => readSeries(runStore.recent(txn), query)))
			);
		});
	}
}

export class GithubAuth extends ApiResource {
	static path = ROUTES.githubAuth;

	static async get(): Promise<Response> {
		return respond(async () => {
			return json(200, githubAuthResponse(currentSettings()));
		});
	}
}

export class Tokens extends ApiResource {
	static path = ROUTES.tokens;

	static async post(
		_target: RequestTarget,
		data: unknown,
		context: RequestContext
	): Promise<Response> {
		return respond(async () => {
			const body = await readJsonBody(data, context);
			const response = await exchangeToken(
				{
					now: Date.now,
					quota: counters,
					github: githubClient(currentSettings()),
					tokens: tokenStore,
					warn: (message) => logger.warn?.(message),
				},
				context.ip,
				body
			);
			return json(201, response);
		});
	}
}

export class CurrentToken extends ApiResource {
	static path = ROUTES.currentToken;

	/** No membership check and no write but the revocation, so it works for a removed member and during outages. */
	static async delete(_target: RequestTarget, context: RequestContext): Promise<Response> {
		return respond(async () => {
			const now = Date.now();
			const token = await authenticate(context, now, { recordUse: false });
			await tokenStore.revoke(token.id, now);
			return new Response(null, { status: 204 });
		});
	}
}
