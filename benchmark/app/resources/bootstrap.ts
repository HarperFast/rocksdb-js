/**
 * Runs once per worker thread and exports no resources. Every submit token is refused with 503 until
 * this thread has tried to provision the user they authenticate as, and from then on whenever that
 * user, re-read at least once a minute, holds any role but the permissionless one, has a grant, or
 * is inactive. Provisioning is not awaited: the role may come from a plugin that loads after this
 * module.
 */
import { submitterGate } from '../lib/provision.ts';
import { validateBearerToken } from '../server/auth.ts';
import { logger, server } from 'harper';
import { setTimeout as sleep } from 'node:timers/promises';

const submitterReady = submitterGate({
	operation: (body) => server.operation(body, {}, false),
	sleep,
	error: (message) => logger.error?.(message),
	now: Date.now,
});
// Through the component's scoped server, so unloading the component unregisters it.
server.registerBearerValidator((token) => validateBearerToken(token, submitterReady));
