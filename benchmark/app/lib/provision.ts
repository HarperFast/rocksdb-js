import { SUBMITTER_USERNAME } from './tokens.ts';
import { randomBytes } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

/** Declared in `roles.yaml`, which Harper reconciles on every deploy. */
export const SUBMITTER_ROLE = 'bench_submitter';
/** The role's permission as `roles.yaml` declares it and `list_users` reports it; keep them equal. */
const SUBMITTER_PERMISSION = { super_user: false };
const ATTEMPTS = 60;
export const SUBMITTER_RECHECK_MS = 60_000;
/** Shorter, so one failed read of the submitter user refuses tokens only briefly. */
export const SUBMITTER_FAILED_RECHECK_MS = 5_000;

interface ProvisionDeps {
	/** A Harper operation run without authorization (`server.operation(body, {}, false)`). */
	operation: (body: Record<string, unknown>) => Promise<unknown>;
	sleep: (ms: number) => Promise<unknown>;
	error: (message: string) => void;
}

interface ListedUser {
	username?: unknown;
	active?: unknown;
	role?: { role?: unknown; permission?: unknown } | null;
}

/**
 * True when the user every submit token authenticates as exists with exactly the permissionless
 * role and is active. An existing user is read back rather than trusted: one created earlier with
 * another role would hand that role to every submit token. Retries while the role is still being
 * created by the `roles` plugin, which may load after this module. The password is random and
 * discarded; the user is only ever reached through the bearer validator.
 */
export async function provisionSubmitter(deps: ProvisionDeps): Promise<boolean> {
	for (let attempt = 1; ; attempt++) {
		try {
			await deps.operation({
				operation: 'add_user',
				username: SUBMITTER_USERNAME,
				password: randomBytes(32).toString('base64url'),
				role: SUBMITTER_ROLE,
				active: true,
			});
			return true;
		} catch (error) {
			const status = (error as { statusCode?: unknown }).statusCode;
			if (status === 409) {
				return verifySubmitter(deps);
			}
			if (status !== 404 || attempt >= ATTEMPTS) {
				throw error;
			}
			await deps.sleep(1000);
		}
	}
}

async function verifySubmitter(deps: Pick<ProvisionDeps, 'operation' | 'error'>): Promise<boolean> {
	const users = await deps.operation({ operation: 'list_users' });
	const user = Array.isArray(users)
		? (users as ListedUser[]).find((candidate) => candidate.username === SUBMITTER_USERNAME)
		: undefined;
	const role = user?.role?.role;
	const permission = user?.role?.permission;
	if (
		user?.active === true &&
		role === SUBMITTER_ROLE &&
		isDeepStrictEqual(permission, SUBMITTER_PERMISSION)
	) {
		return true;
	}
	deps.error(
		`The existing ${SUBMITTER_USERNAME} user ${user ? `has role ${JSON.stringify(role ?? null)} with permission ${JSON.stringify(permission ?? null)} and active ${JSON.stringify(user.active ?? null)}` : 'could not be read back'}; submit tokens are refused until it has role ${SUBMITTER_ROLE} with exactly the permission roles.yaml declares and is active`
	);
	return false;
}

interface SubmitterCheckDeps extends Pick<ProvisionDeps, 'operation' | 'error'> {
	now: () => number;
}

/**
 * Whether the submitter user still has exactly the permissionless role and is active, read again
 * once the previous answer is `SUBMITTER_RECHECK_MS` old. Concurrent callers share one read. A read
 * that fails counts as a wrong user for `SUBMITTER_FAILED_RECHECK_MS` only.
 */
export function submitterCheck(deps: SubmitterCheckDeps): () => Promise<boolean> {
	let last: { expiresAt: number; ready: Promise<boolean> } | undefined;
	return () => {
		const now = deps.now();
		if (!last || now >= last.expiresAt) {
			const check = {
				expiresAt: now + SUBMITTER_RECHECK_MS,
				ready: verifySubmitter(deps).catch((error: unknown) => {
					check.expiresAt = Math.min(check.expiresAt, now + SUBMITTER_FAILED_RECHECK_MS);
					deps.error(
						`Could not read the ${SUBMITTER_USERNAME} user (${(error as Error)?.message}); submit tokens are refused until it can be read`
					);
					return false;
				}),
			};
			last = check;
		}
		return last.ready;
	};
}

/**
 * Starts provisioning the submitter user and returns whether submit tokens may be used now: false
 * until provisioning settles, then `submitterCheck`'s answer. A provisioning that fails is logged and
 * run again on the first call a minute later; meanwhile the check re-reads the user, so another
 * worker thread's provisioning or an operator's fix enables tokens without a restart.
 */
export function submitterGate(deps: ProvisionDeps & SubmitterCheckDeps): () => Promise<boolean> {
	const check = submitterCheck(deps);
	let settled = false;
	let retryAt: number | undefined;
	const provision = () => {
		retryAt = undefined;
		void provisionSubmitter(deps).then(
			() => {
				settled = true;
			},
			(error: unknown) => {
				deps.error(
					`Could not provision the ${SUBMITTER_USERNAME} user (${(error as Error)?.message}); submit tokens are refused until it exists with role ${SUBMITTER_ROLE}`
				);
				settled = true;
				retryAt = deps.now() + SUBMITTER_RECHECK_MS;
			}
		);
	};
	provision();
	return () => {
		if (retryAt !== undefined && deps.now() >= retryAt) {
			provision();
		}
		return settled ? check() : Promise.resolve(false);
	};
}
