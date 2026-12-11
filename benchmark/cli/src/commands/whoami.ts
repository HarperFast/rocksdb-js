import { whoami } from '../api.ts';
import { type Paths, resolveCredentials } from '../config.ts';

export async function whoamiCommand(paths: Paths): Promise<number> {
	const credentials = resolveCredentials(paths);
	const identity = await whoami(credentials);
	console.log(
		`${identity.login} (GitHub id ${identity.githubId}) at ${credentials.serverUrl.origin}`
	);
	console.log(`HarperFast member: ${identity.member ? 'yes' : 'no'}`);
	console.log(`Token expires: ${identity.tokenExpiresAt ?? 'never'}`);
	if (credentials.tokenFromEnv) {
		console.log('Token source: environment');
	}
	return identity.member ? 0 : 1;
}
