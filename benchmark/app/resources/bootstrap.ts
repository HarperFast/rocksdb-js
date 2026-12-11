/**
 * Runs once per worker thread: claims this site's bearer tokens and makes sure the user they
 * authenticate as exists. Exports no resources.
 */
import { validateBearerToken } from '../server/auth.ts';
import { provisionSubmitter } from '../server/provision.ts';
import { logger, server } from 'harper';

// Registered through the component's scoped server, so a failed load rolls it back.
export const disposeBearerValidator: () => void = server.registerBearerValidator((token) =>
	validateBearerToken(token)
);

provisionSubmitter().catch((error) => {
	logger.error?.('Could not create the bench_submitter user; submit tokens will be refused', error);
});
