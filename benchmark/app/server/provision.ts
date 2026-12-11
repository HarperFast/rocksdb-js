import { SUBMITTER_USERNAME } from './auth.ts';
import { logger, server } from 'harper';
import { randomBytes } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';

/** Declared in `roles.yaml`, which Harper reconciles on every deploy. */
const SUBMITTER_ROLE = 'bench_submitter';
const ATTEMPTS = 60;

/**
 * Creates the user every submit token authenticates as, once per cluster. The password is random
 * and discarded: the user is only ever reached through the bearer validator. An existing user is
 * left alone, so every worker thread can run this. It retries while the role is still being
 * created by the `roles` plugin, which may load after this module.
 */
export async function provisionSubmitter(): Promise<void> {
	for (let attempt = 1; ; attempt++) {
		try {
			await server.operation(
				{
					operation: 'add_user',
					username: SUBMITTER_USERNAME,
					password: randomBytes(32).toString('base64url'),
					role: SUBMITTER_ROLE,
					active: true,
				},
				{},
				false
			);
			logger.info?.(`Created the ${SUBMITTER_USERNAME} user`);
			return;
		} catch (error) {
			const status = (error as { statusCode?: unknown }).statusCode;
			if (status === 409) {
				return;
			}
			if (status !== 404 || attempt >= ATTEMPTS) {
				throw error;
			}
			await sleep(1000);
		}
	}
}
