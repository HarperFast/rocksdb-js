import {
	provisionSubmitter,
	SUBMITTER_FAILED_RECHECK_MS,
	SUBMITTER_RECHECK_MS,
	SUBMITTER_ROLE,
	submitterCheck,
	submitterGate,
} from '../../lib/provision.ts';
import { SUBMITTER_USERNAME } from '../../lib/tokens.ts';
import assert from 'node:assert';
import { describe, test } from 'node:test';

function statusError(statusCode: number): Error {
	return Object.assign(new Error(`HTTP ${statusCode}`), { statusCode });
}

function harness(addUser: Array<Error | 'ok'>, listed: unknown) {
	const operations: string[] = [];
	const errors: string[] = [];
	const deps = {
		async operation(body: Record<string, unknown>) {
			operations.push(String(body.operation));
			if (body.operation === 'list_users') {
				return listed;
			}
			const outcome = addUser.shift();
			if (outcome instanceof Error) {
				throw outcome;
			}
			return { message: 'ok' };
		},
		sleep: async () => {},
		error: (message: string) => errors.push(message),
	};
	return { deps, operations, errors };
}

const existing = (overrides: object) => [
	{ username: 'admin', active: true, role: { role: 'super_user' } },
	{
		username: SUBMITTER_USERNAME,
		active: true,
		role: { id: SUBMITTER_ROLE, role: SUBMITTER_ROLE, permission: { super_user: false } },
		...overrides,
	},
];

describe('provisionSubmitter', () => {
	test('creates the user', async () => {
		const { deps, operations } = harness(['ok'], []);
		assert.strictEqual(await provisionSubmitter(deps), true);
		assert.deepStrictEqual(operations, ['add_user']);
	});

	test('retries while the role does not exist yet', async () => {
		const { deps, operations } = harness([statusError(404), statusError(404), 'ok'], []);
		assert.strictEqual(await provisionSubmitter(deps), true);
		assert.deepStrictEqual(operations, ['add_user', 'add_user', 'add_user']);
	});

	test('accepts an existing user only with the permissionless role, active', async () => {
		const { deps, errors } = harness([statusError(409)], existing({}));
		assert.strictEqual(await provisionSubmitter(deps), true);
		assert.deepStrictEqual(errors, []);
	});

	for (const [name, listed] of [
		['another role', existing({ role: { role: 'super_user' } })],
		['no role', existing({ role: null })],
		['an inactive user', existing({ active: false })],
		[
			'a role granted a table',
			existing({
				role: {
					role: SUBMITTER_ROLE,
					permission: {
						super_user: false,
						data: { tables: { Run: { read: true, insert: true, update: true, delete: true } } },
					},
				},
			}),
		],
		[
			'a role granted operations',
			existing({
				role: {
					role: SUBMITTER_ROLE,
					permission: { super_user: false, operations: ['read_log'] },
				},
			}),
		],
		[
			'a role made super user',
			existing({ role: { role: SUBMITTER_ROLE, permission: { super_user: true } } }),
		],
		['a role with no permission', existing({ role: { role: SUBMITTER_ROLE } })],
		['a user it cannot read back', [{ username: 'admin', active: true }]],
	] as const) {
		test(`refuses, logging an error, for ${name}`, async () => {
			const { deps, errors } = harness([statusError(409)], listed);
			assert.strictEqual(await provisionSubmitter(deps), false);
			assert.strictEqual(errors.length, 1);
			assert.match(errors[0], /submit tokens are refused/);
		});
	}

	test('propagates any other failure', async () => {
		const { deps } = harness([statusError(500)], []);
		await assert.rejects(provisionSubmitter(deps), /HTTP 500/);
	});
});

describe('submitterCheck', () => {
	function checked(listed: () => unknown) {
		const clock = { now: 0 };
		let reads = 0;
		const errors: string[] = [];
		const check = submitterCheck({
			async operation() {
				reads++;
				return listed();
			},
			error: (message) => errors.push(message),
			now: () => clock.now,
		});
		return { check, clock, errors, reads: () => reads };
	}

	test('re-reads the user once the last answer is a minute old, sharing each read', async () => {
		let users = existing({});
		const { check, clock, reads } = checked(() => users);
		assert.deepStrictEqual(await Promise.all([check(), check()]), [true, true]);
		users = existing({ role: { role: 'super_user' } });
		clock.now = SUBMITTER_RECHECK_MS - 1;
		assert.strictEqual(await check(), true);
		assert.strictEqual(reads(), 1);
		clock.now = SUBMITTER_RECHECK_MS;
		assert.strictEqual(await check(), false);
		users = existing({ active: false });
		clock.now = 2 * SUBMITTER_RECHECK_MS;
		assert.strictEqual(await check(), false);
		users = existing({});
		clock.now = 3 * SUBMITTER_RECHECK_MS;
		assert.strictEqual(await check(), true);
		assert.strictEqual(reads(), 4);
	});

	test('refuses while the user cannot be read, retrying a failed read sooner', async () => {
		let down = true;
		const { check, clock, errors, reads } = checked(() => {
			if (down) {
				throw new Error('down');
			}
			return existing({});
		});
		assert.strictEqual(await check(), false);
		assert.match(errors[0], /down/);
		down = false;
		clock.now = SUBMITTER_FAILED_RECHECK_MS - 1;
		assert.strictEqual(await check(), false);
		assert.strictEqual(reads(), 1);
		clock.now = SUBMITTER_FAILED_RECHECK_MS;
		assert.strictEqual(await check(), true);
		assert.strictEqual(reads(), 2);
		clock.now = SUBMITTER_FAILED_RECHECK_MS + SUBMITTER_RECHECK_MS - 1;
		assert.strictEqual(await check(), true);
		assert.strictEqual(reads(), 2);
	});
});

describe('submitterGate', () => {
	function gated(addUser: Array<Error | 'ok'>, listed: () => unknown, clock = { now: 0 }) {
		let releaseProvision!: () => void;
		const provisionStarted = new Promise<void>((resolve) => (releaseProvision = resolve));
		const operations: string[] = [];
		const errors: string[] = [];
		const ready = submitterGate({
			async operation(body) {
				operations.push(String(body.operation));
				if (body.operation === 'list_users') {
					return listed();
				}
				await provisionStarted;
				const outcome = addUser.shift();
				if (outcome instanceof Error) {
					throw outcome;
				}
				return { message: 'ok' };
			},
			sleep: async () => {},
			error: (message) => errors.push(message),
			now: () => clock.now,
		});
		const settle = async () => {
			releaseProvision();
			await new Promise((resolve) => setImmediate(resolve));
		};
		return { ready, settle, operations, errors };
	}

	test('refuses without reading the user until provisioning settles', async () => {
		const { ready, settle, operations } = gated(['ok'], () => existing({}));
		assert.strictEqual(await ready(), false);
		assert.deepStrictEqual(operations, ['add_user']);
		await settle();
		assert.strictEqual(await ready(), true);
		assert.deepStrictEqual(operations, ['add_user', 'list_users']);
	});

	test('a failed provisioning logs and leaves the user check in charge', async () => {
		const { ready, settle, errors } = gated([statusError(500)], () => existing({}));
		await settle();
		assert.match(errors[0], /Could not provision the bench_submitter user \(HTTP 500\)/);
		assert.strictEqual(await ready(), true);
	});

	test('a failed provisioning runs again on the first call a minute later', async () => {
		let users: unknown = [];
		const clock = { now: 0 };
		const { ready, settle, operations } = gated([statusError(500), 'ok'], () => users, clock);
		await settle();
		assert.strictEqual(await ready(), false);
		clock.now = SUBMITTER_RECHECK_MS - 1;
		await ready();
		assert.deepStrictEqual(operations, ['add_user', 'list_users']);
		users = existing({});
		clock.now = SUBMITTER_RECHECK_MS;
		assert.strictEqual(await ready(), true);
		assert.deepStrictEqual(operations, ['add_user', 'list_users', 'add_user', 'list_users']);
		clock.now = 3 * SUBMITTER_RECHECK_MS;
		await ready();
		assert.strictEqual(operations.filter((operation) => operation === 'add_user').length, 2);
	});

	test('a user provisioning refused is re-read, not refused until a restart', async () => {
		let users = existing({ role: { role: 'super_user' } });
		const clock = { now: 0 };
		const { ready, settle } = gated([statusError(409)], () => users, clock);
		await settle();
		assert.strictEqual(await ready(), false);
		users = existing({});
		clock.now = SUBMITTER_RECHECK_MS;
		assert.strictEqual(await ready(), true);
	});
});
