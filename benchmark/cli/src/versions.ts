import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';

export interface MeasurementVersions {
	vitest: string;
	tinybench: string;
}

/** Finds the version of the package whose root contains `entry`; tinybench exports no package.json. */
function packageVersion(entry: string, name: string): string {
	for (let dir = dirname(entry); dir !== dirname(dir); dir = dirname(dir)) {
		try {
			const candidate = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'));
			if (candidate.name === name) {
				return candidate.version;
			}
		} catch {
			// No readable package.json here; keep walking up.
		}
	}
	throw new Error(`Cannot find the version of ${name}`);
}

/** The Vitest and Tinybench versions that resolve from `from` (a file path or URL). */
export function measurementVersions(from: string | URL): MeasurementVersions {
	const vitestEntry = createRequire(from).resolve('vitest/package.json');
	return {
		vitest: JSON.parse(readFileSync(vitestEntry, 'utf8')).version,
		tinybench: packageVersion(createRequire(vitestEntry).resolve('tinybench'), 'tinybench'),
	};
}
