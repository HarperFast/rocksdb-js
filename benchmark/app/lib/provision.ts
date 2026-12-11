import { SUBMITTER_USERNAME } from './tokens.ts';
import { randomBytes } from 'node:crypto';

/** Declared in `roles.yaml`, which Harper reconciles on every deploy. */
export const SUBMITTER_ROLE = 'bench_submitter';
const ATTEMPTS = 60;
/** How long a check of the submitter user stands before the next token re-reads it. */
export const SUBMITTER_RECHECK_MS = 60_000;

export interface ProvisionDeps {
	/** A Harper operation run without authorization (`server.operation(body, {}, false)`). */
	operation: (body: Record<string, unknown>) => Promise<unknown>;
	sleep: (ms: number) => Promise<unknown>;
	error: (message: string) => void;
}

interface ListedUser {
	username?: unknown;
	active?: unknown;
	role?: { role?: unknown } | null;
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
	if (user?.active === true && role === SUBMITTER_ROLE) {
		return true;
	}
	deps.error(
		`The existing ${SUBMITTER_USERNAME} user ${user ? `has role ${JSON.stringify(role ?? null)} and active ${JSON.stringify(user.active ?? null)}` : 'could not be read back'}; submit tokens are refused until it has role ${SUBMITTER_ROLE} and is active`
	);
	return false;
}

export interface SubmitterCheckDeps extends Pick<ProvisionDeps, 'operation' | 'error'> {
	now: () => number;
}

/**
 * Whether the submitter user still has exactly the permissionless role and is active, read again
 * once the previous answer is `SUBMITTER_RECHECK_MS` old. Concurrent callers share one read, and a
 * read that fails counts as a wrong user.
 */
export function submitterCheck(deps: SubmitterCheckDeps): () => Promise<boolean> {
	let last: { at: number; ready: Promise<boolean> } | undefined;
	return () => {
		const now = deps.now();
		if (!last || now - last.at >= SUBMITTER_RECHECK_MS) {
			last = {
				at: now,
				ready: verifySubmitter(deps).catch((error: unknown) => {
					deps.error(
						`Could not read the ${SUBMITTER_USERNAME} user (${(error as Error)?.message}); submit tokens are refused until it can be read`
					);
					return false;
				}),
			};
		}
		return last.ready;
	};
}
