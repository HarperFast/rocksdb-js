import { APP_SLUG, type GithubAuthResponse } from '../shared/contract.ts';
import { ApiError } from './errors.ts';

type SubmissionsMode = 'off' | 'owners' | 'on';

export interface GithubAppCredentials {
	clientId: string;
	clientSecret: string;
	privateKey: string;
	installationId: string;
}

export interface Settings {
	submissions: SubmissionsMode;
	owners: ReadonlySet<number>;
	githubApiUrl: URL;
	npmRegistryUrl: URL;
	githubApp: GithubAppCredentials | undefined;
	/** Public, like the client id; the CLI looks the App up by it. */
	githubAppSlug: string | undefined;
}

export const SETTING_NAMES = [
	'BENCH_SUBMISSIONS',
	'BENCH_OWNERS',
	'BENCH_GITHUB_API_URL',
	'BENCH_NPM_REGISTRY_URL',
	'GITHUB_APP_CLIENT_ID',
	'GITHUB_APP_SLUG',
	'GITHUB_APP_CLIENT_SECRET',
	'GITHUB_APP_PRIVATE_KEY',
	'GITHUB_APP_INSTALLATION_ID',
] as const;

type SettingName = (typeof SETTING_NAMES)[number];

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
 * An unset submissions switch is `off`, so a deployment accepts nothing until an owner opens it; a
 * malformed value is refused.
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
	const appSlug = source('GITHUB_APP_SLUG')?.trim() || undefined;
	if (appSlug && !APP_SLUG.test(appSlug)) {
		throw misconfigured('GITHUB_APP_SLUG must be a GitHub App slug');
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
		githubAppSlug: appSlug,
	};
}

export function requireGithubApp(settings: Settings): GithubAppCredentials {
	if (!settings.githubApp) {
		throw misconfigured('The GitHub App credentials are not configured');
	}
	return settings.githubApp;
}

/** What the CLI needs to start the device flow: both values are public. */
export function githubAuthResponse(settings: Settings): GithubAuthResponse {
	const clientId = settings.githubApp?.clientId;
	const appSlug = settings.githubAppSlug;
	if (!clientId || !appSlug) {
		throw misconfigured('The GitHub App is not configured');
	}
	return { clientId, appSlug };
}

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
