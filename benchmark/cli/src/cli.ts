#!/usr/bin/env node
import { hideCommand } from './commands/hide.ts';
import { runCommand } from './commands/run.ts';
import { setupCommand } from './commands/setup.ts';
import { statusCommand } from './commands/status.ts';
import { submitCommand } from './commands/submit.ts';
import { whoamiCommand } from './commands/whoami.ts';
import { resolvePaths } from './config.ts';
import { loadManifest } from './manifest.ts';
import { parseArgs } from 'node:util';

const HELP = `Usage: rocksdb-js-bench <command> [options]

Benchmarks published @harperfast/rocksdb-js releases and submits the results.

Commands:
  run       Benchmark releases
              --version <v>       one release
              --versions <range>  every release in a semver range
              --missing           releases missing or stale for this machine (needs a token)
              --mode <mode>       essential (default) or full
              --runtime <name>    node (default) or bun
              --submit            submit each result (HarperFast members only)
              --force             submit even when on battery power
              --out <dir>         where result files go (default: current directory)
              --timeout <min>     per-release deadline in minutes (default: 120)
  submit <file>  Submit a saved result file (--force: even if measured on battery)
  hide <runId>   Hide one of your runs from status (--unhide: show it again)
  status    Submitted, missing and stale releases for this machine
              --user <login>      anyone's runs (needs no token)
              --all-profiles      every machine profile, not just this one
              --mode, --runtime   as for run
  setup     Get a submission token: sign in on GitHub with the code it prints
              (without a terminal, reads a token from stdin instead)
              --revoke-all        revoke every token your account holds, signing out every
                                  machine (recovers an account at its token limit)
  whoami    Show who the saved token belongs to

Environment:
  ROCKSDB_JS_BENCH_URL        results server
  ROCKSDB_JS_BENCH_TOKEN      token, overriding the saved one
  ROCKSDB_JS_BENCH_DATA_DIR   where benchmark databases are created (must be a real disk)
`;

function oneOf<T extends string>(name: string, value: string, allowed: readonly T[]): T {
	if (!allowed.includes(value as T)) {
		throw new Error(`--${name} must be one of: ${allowed.join(', ')}`);
	}
	return value as T;
}

async function main(argv: string[]): Promise<number> {
	const { positionals, values } = parseArgs({
		args: argv,
		allowPositionals: true,
		options: {
			'all-profiles': { type: 'boolean', default: false },
			'revoke-all': { type: 'boolean', default: false },
			force: { type: 'boolean', default: false },
			help: { type: 'boolean', short: 'h', default: false },
			missing: { type: 'boolean', default: false },
			mode: { type: 'string', default: 'essential' },
			out: { type: 'string', default: '.' },
			runtime: { type: 'string', default: 'node' },
			submit: { type: 'boolean', default: false },
			timeout: { type: 'string', default: '120' },
			unhide: { type: 'boolean', default: false },
			user: { type: 'string' },
			version: { type: 'string' },
			versions: { type: 'string' },
		},
	});
	const [command, ...rest] = positionals;
	if (values.help || !command) {
		console.log(HELP);
		return command || values.help ? 0 : 1;
	}
	const paths = resolvePaths();
	const mode = oneOf('mode', values.mode, ['essential', 'full'] as const);
	const runtime = oneOf('runtime', values.runtime, ['node', 'bun'] as const);

	switch (command) {
		case 'run': {
			const timeoutMinutes = Number(values.timeout);
			// setTimeout clamps a delay above 2^31-1 ms (about 24.8 days) to 1 ms.
			if (!Number.isFinite(timeoutMinutes) || timeoutMinutes <= 0 || timeoutMinutes > 35_000) {
				throw new Error('--timeout must be more than 0 and at most 35000 minutes');
			}
			return runCommand(
				{
					version: values.version,
					versions: values.versions,
					missing: values.missing,
					mode,
					runtime,
					submit: values.submit,
					force: values.force,
					outDir: values.out,
					timeoutMinutes,
				},
				loadManifest(),
				paths
			);
		}
		case 'submit':
			if (!rest[0]) {
				throw new Error('submit needs a result file');
			}
			return submitCommand(rest[0], paths, values.force);
		case 'hide':
			if (!rest[0]) {
				throw new Error('hide needs a run id');
			}
			return hideCommand(rest[0], paths, !values.unhide);
		case 'status':
			return statusCommand(
				{ user: values.user, allProfiles: values['all-profiles'], runtime, mode },
				loadManifest(),
				paths
			);
		case 'setup':
			return setupCommand(paths, { revokeAll: values['revoke-all'] });
		case 'whoami':
			return whoamiCommand(paths);
		default:
			console.error(`Unknown command: ${command}\n\n${HELP}`);
			return 1;
	}
}

try {
	process.exitCode = await main(process.argv.slice(2));
} catch (error) {
	console.error(`rocksdb-js-bench: ${(error as Error).message}`);
	process.exitCode = 1;
}
