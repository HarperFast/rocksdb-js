import { ApiError } from '../lib/errors.ts';
import { exchangeToken } from '../lib/exchange.ts';
import { isRecord } from '../lib/http.ts';
import { RATE_RULES, reserve } from '../lib/rate-limit.ts';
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
import { currentSettings, githubClient, githubClientId, npmClient } from '../server/services.ts';
import { counters, inTransaction, manifestCache, runStore, tokenStore } from '../server/store.ts';
import {
	type GithubAuthResponse,
	type HideResponse,
	ROUTES,
	type WhoamiResponse,
} from '../shared/contract.ts';
import { logger, Resource } from 'harper';

/**
 * The base of the v1 API's resources (`shared/contract.ts`). Each static method owns its
 * authorization: an anonymous request arrives with no user, and a submit token arrives as the
 * permissionless `bench_submitter` user. Harper types `Resource`'s static verbs as its
 * transactional wrappers, which a plain static override cannot satisfy; at runtime these classes
 * extend `Resource` unchanged.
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
	await runStore.setHidden(runId, body.hidden);
	const response: HideResponse = { runId, hidden: body.hidden };
	return json(200, response);
}

/**
 * Serves `ROUTES.runs` and `ROUTES.runHidden`. Harper 5.4 routes a request under a static resource
 * path to that resource ahead of a parameterized route that matches it in full
 * (`Resources.getMatch`), so `/api/v1/runs/{runId}/hidden` arrives here as a sub-path.
 */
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

	static async get(target: RequestTarget): Promise<Response> {
		return respond(async () => {
			const query = parseStatusQuery(target);
			const response = await inTransaction((context) =>
				readStatus(query, (statusQuery, version) =>
					runStore.candidates(statusQuery, version, context)
				)
			);
			return json(200, response);
		});
	}
}

export class GithubAuth extends ApiResource {
	static path = ROUTES.githubAuth;

	static async get(): Promise<Response> {
		return respond(async () => {
			const body: GithubAuthResponse = { clientId: githubClientId(currentSettings()) };
			return json(200, body);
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

	/** Needs no membership check, so a removed member, or anyone during a GitHub outage, can revoke. */
	static async delete(_target: RequestTarget, context: RequestContext): Promise<Response> {
		return respond(async () => {
			const now = Date.now();
			const token = await authenticate(context, now);
			await tokenStore.revoke(token.id, now);
			return new Response(null, { status: 204 });
		});
	}
}
