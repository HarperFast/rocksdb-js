/**
 * Runs once per worker thread and exports no resources. The bearer validator is registered only
 * once the user it authenticates as is confirmed to hold the permissionless role, and it re-reads that
 * user at least once a minute, so a submit token stops working within a minute of the user gaining
 * any other role or the role gaining any grant. Not awaited: the role may come from a plugin that loads after this module.
 */
import { provisionSubmitter, submitterCheck } from '../lib/provision.ts';
import { validateBearerToken } from '../server/auth.ts';
import { logger, server } from 'harper';
import { setTimeout as sleep } from 'node:timers/promises';

async function enableSubmitTokens(): Promise<void> {
	try {
		const operation = (body: Record<string, unknown>) => server.operation(body, {}, false);
		const error = (message: string) => logger.error?.(message);
		if (await provisionSubmitter({ operation, sleep, error })) {
			const submitterReady = submitterCheck({ operation, error, now: Date.now });
			// Through the component's scoped server, so unloading the component unregisters it.
			server.registerBearerValidator((token) => validateBearerToken(token, submitterReady));
		}
	} catch (error) {
		logger.error?.('Could not enable submit tokens; they will be refused', error);
	}
}

void enableSubmitTokens();
