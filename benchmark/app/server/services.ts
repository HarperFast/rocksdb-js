import { ApiError } from '../lib/errors.ts';
import { createGithubClient, type GithubClient } from '../lib/github.ts';
import { createNpmClient, type NpmClient } from '../lib/npm.ts';
import { readSettings, requireGithubApp, type Settings } from '../lib/settings.ts';
import { secrets } from 'harper';

/**
 * Read on every request, so a rotated secret or a changed submissions switch applies without a
 * restart. Undeclared names never reach here: `config.yaml` declares each `SETTING_NAMES` entry,
 * which is what lets the secrets view fall back to the process environment.
 */
export function currentSettings(): Settings {
	return readSettings((name) => secrets[name]);
}

export function githubClient(settings: Settings): GithubClient {
	return createGithubClient({ apiUrl: settings.githubApiUrl, app: requireGithubApp(settings) });
}

export function npmClient(settings: Settings): NpmClient {
	return createNpmClient(settings.npmRegistryUrl);
}

export function githubClientId(settings: Settings): string {
	const clientId = settings.githubApp?.clientId;
	if (!clientId) {
		throw new ApiError(503, 'not-configured', 'The GitHub App is not configured');
	}
	return clientId;
}
