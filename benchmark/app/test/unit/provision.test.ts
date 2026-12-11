import { provisionSubmitter, SUBMITTER_ROLE } from '../../lib/provision.ts';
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
	{ username: SUBMITTER_USERNAME, active: true, role: { role: SUBMITTER_ROLE }, ...overrides },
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
		['a user it cannot read back', [{ username: 'admin', active: true }]],
	] as const) {
		test(`refuses, logging an error, for ${name}`, async () => {
			const { deps, errors } = harness([statusError(409)], listed);
			assert.strictEqual(await provisionSubmitter(deps), false);
			assert.strictEqual(errors.length, 1);
			assert.match(errors[0], /submit tokens stay disabled/);
		});
	}

	test('propagates any other failure', async () => {
		const { deps } = harness([statusError(500)], []);
		await assert.rejects(provisionSubmitter(deps), /HTTP 500/);
	});
});
