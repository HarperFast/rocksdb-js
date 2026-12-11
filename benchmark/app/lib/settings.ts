import { ApiError } from './errors.ts';

export type SubmissionsMode = 'off' | 'owners' | 'on';

export interface GithubAppCredentials {
	clientId: string;
	clientSecret: string;
	/** PEM-encoded RSA private key of the GitHub App. */
	privateKey: string;
	installationId: string;
}

export interface Settings {
	submissions: SubmissionsMode;
	/** GitHub ids that may submit while `submissions` is `owners`. */
	owners: ReadonlySet<number>;
	githubApiUrl: URL;
	npmRegistryUrl: URL;
	githubApp: GithubAppCredentials | undefined;
}

/** Every setting the app reads, so `config.yaml` can declare each one. */
export const SETTING_NAMES = [
	'BENCH_SUBMISSIONS',
	'BENCH_OWNERS',
	'BENCH_GITHUB_API_URL',
	'BENCH_NPM_REGISTRY_URL',
	'GITHUB_APP_CLIENT_ID',
	'GITHUB_APP_CLIENT_SECRET',
	'GITHUB_APP_PRIVATE_KEY',
	'GITHUB_APP_INSTALLATION_ID',
] as const;

export type SettingName = (typeof SETTING_NAMES)[number];

const DEFAULT_GITHUB_API_URL = 'https://api.github.com/';
const DEFAULT_NPM_REGISTRY_URL = 'https://registry.npmjs.org/';

function misconfigured(message: string): ApiError {
	return new ApiError(503, 'not-configured', message);
}

function baseUrl(name: SettingName, value: string | undefined, fallback: string): URL {
	let url: URL;
	try {
		url = new URL(value || fallback);
	} catch {
		throw misconfigured(`${name} is not a URL`);
	}
	if (url.protocol !== 'https:' && url.protocol !== 'http:') {
		throw misconfigured(`${name} must be an http(s) URL`);
	}
	// A trailing slash makes relative paths resolve beneath the base rather than replace its last segment.
	if (!url.pathname.endsWith('/')) {
		url.pathname += '/';
	}
	return url;
}

function owners(value: string | undefined): Set<number> {
	const ids = new Set<number>();
	for (const part of (value ?? '').split(',')) {
		const trimmed = part.trim();
		if (!trimmed) {
			continue;
		}
		if (!/^\d+$/.test(trimmed) || !Number.isSafeInteger(Number(trimmed))) {
			throw misconfigured('BENCH_OWNERS must be comma-separated GitHub ids');
		}
		ids.add(Number(trimmed));
	}
	return ids;
}

/**
 * Reads the settings from `source` (the component's secrets view). An unset submissions switch is
 * `off`, so a deployment accepts nothing until an owner opens it; a malformed value is refused.
 */
export function readSettings(source: (name: SettingName) => string | undefined): Settings {
	const submissions = source('BENCH_SUBMISSIONS')?.trim() || 'off';
	if (submissions !== 'off' && submissions !== 'owners' && submissions !== 'on') {
		throw misconfigured('BENCH_SUBMISSIONS must be off, owners or on');
	}
	const clientId = source('GITHUB_APP_CLIENT_ID')?.trim();
	const clientSecret = source('GITHUB_APP_CLIENT_SECRET')?.trim();
	const privateKey = source('GITHUB_APP_PRIVATE_KEY')?.trim();
	const installationId = source('GITHUB_APP_INSTALLATION_ID')?.trim();
	if (installationId && !/^\d+$/.test(installationId)) {
		throw misconfigured('GITHUB_APP_INSTALLATION_ID must be numeric');
	}
	return {
		submissions,
		owners: owners(source('BENCH_OWNERS')),
		githubApiUrl: baseUrl(
			'BENCH_GITHUB_API_URL',
			source('BENCH_GITHUB_API_URL'),
			DEFAULT_GITHUB_API_URL
		),
		npmRegistryUrl: baseUrl(
			'BENCH_NPM_REGISTRY_URL',
			source('BENCH_NPM_REGISTRY_URL'),
			DEFAULT_NPM_REGISTRY_URL
		),
		githubApp:
			clientId && clientSecret && privateKey && installationId
				? { clientId, clientSecret, privateKey, installationId }
				: undefined,
	};
}

export function requireGithubApp(settings: Settings): GithubAppCredentials {
	if (!settings.githubApp) {
		throw misconfigured('The GitHub App credentials are not configured');
	}
	return settings.githubApp;
}

/** Refuses a submission the switch does not admit, before any other work. */
export function assertSubmissionsOpen(settings: Settings, githubId: number): void {
	if (settings.submissions === 'on') {
		return;
	}
	if (settings.submissions === 'owners' && settings.owners.has(githubId)) {
		return;
	}
	throw new ApiError(
		403,
		'submissions-closed',
		settings.submissions === 'owners'
			? 'Submissions are open only to the site owners'
			: 'Submissions are closed'
	);
}
