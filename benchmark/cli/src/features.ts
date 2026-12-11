import semver from 'semver';

/**
 * The releases that provide each feature a benchmark can `require`. Built from the published
 * packages rather than git tags: release tags name the commit before the version bump. A benchmark
 * that needs a new feature ships in a CLI release that adds its entry here.
 */
export const FEATURES: Readonly<Record<string, string>> = {
	verificationTable: '>=2.2.0',
	compression: '>=2.6.0',
	getMany: '>=2.15.0',
	logPosition: '>=2.16.0',
};

/** The oldest release the suites' API calls are written against. */
export const MINIMUM_VERSION = '2.0.0';

export function featuresFor(version: string): string[] {
	return Object.entries(FEATURES)
		.filter(([, range]) => semver.satisfies(version, range))
		.map(([feature]) => feature);
}

export function unknownFeatures(names: Iterable<string>): string[] {
	return [...names].filter((name) => !(name in FEATURES));
}
