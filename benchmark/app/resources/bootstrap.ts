/**
 * Runs once per worker thread and exports no resources. The bearer validator is registered only
 * once the user it authenticates as is confirmed to hold the permissionless role, so a submit token
 * can never act with any other role's permissions. Not awaited: the role may come from a plugin
 * that loads after this module.
 */
import { provisionSubmitter } from '../lib/provision.ts';
import { validateBearerToken } from '../server/auth.ts';
import { logger, server } from 'harper';
import { setTimeout as sleep } from 'node:timers/promises';

async function enableSubmitTokens(): Promise<void> {
	try {
		const ready = await provisionSubmitter({
			operation: (body) => server.operation(body, {}, false),
			sleep,
			error: (message) => logger.error?.(message),
		});
		if (ready) {
			// Through the component's scoped server, so unloading the component unregisters it.
			server.registerBearerValidator((token) => validateBearerToken(token));
		}
	} catch (error) {
		logger.error?.('Could not enable submit tokens; they will be refused', error);
	}
}

void enableSubmitTokens();
