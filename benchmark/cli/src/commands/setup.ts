import { ApiError, whoami } from '../api.ts';
import {
	type Credentials,
	type Paths,
	resolveCredentials,
	saveCredentials,
	TOKEN_KEY,
} from '../config.ts';
import { constants as osConstants } from 'node:os';
import { createInterface } from 'node:readline/promises';

// A signal's default exit would skip restoring the terminal, leaving it without echo.
const PROMPT_SIGNALS = ['SIGHUP', 'SIGINT', 'SIGTERM'] as const;

function promptHidden(question: string): Promise<string> {
	const { stdin, stdout } = process;
	return new Promise((resolve, reject) => {
		let value = '';
		let settled = false;
		// An error raised while finishing (restoring the terminal) outranks the result being settled.
		let pendingError: Error | undefined;
		const finish = (error?: Error) => {
			if (settled) {
				pendingError ??= error;
				return;
			}
			settled = true;
			pendingError = error;
			// Restored while the error listener is still attached: a hung-up terminal reports a
			// failed mode change as an `error` event, which would otherwise crash the process.
			if (!stdin.destroyed && stdin.isRaw) {
				stdin.setRawMode(false);
			}
			stdin.off('data', onData);
			stdin.off('end', onEnd);
			stdin.off('close', onEnd);
			stdin.off('error', onEnd);
			for (const signal of PROMPT_SIGNALS) {
				process.off(signal, onSignal);
			}
			stdin.pause();
			stdout.write('\n');
			if (pendingError) {
				reject(pendingError);
			} else {
				resolve(value);
			}
		};
		const onEnd = () => finish(new Error('Cancelled'));
		const onSignal = (signal: NodeJS.Signals) => {
			finish(new Error('Cancelled'));
			process.exit(128 + (osConstants.signals[signal] ?? 0));
		};
		const onData = (chunk: string) => {
			for (const char of chunk) {
				if (char === '\r' || char === '\n') {
					finish();
					return;
				}
				// Ctrl-C or Ctrl-D.
				if (char === '\u0003' || char === '\u0004') {
					onEnd();
					return;
				}
				if (char === '\u007f' || char === '\b') {
					value = value.slice(0, -1);
				} else {
					value += char;
				}
			}
		};
		// Listening before the first mode change, which can itself fail on a hung-up terminal.
		stdin.on('end', onEnd);
		stdin.on('close', onEnd);
		stdin.on('error', onEnd);
		for (const signal of PROMPT_SIGNALS) {
			process.on(signal, onSignal);
		}
		stdout.write(question);
		stdin.setRawMode(true);
		if (settled) {
			// Settled by an `error` raised during the mode change, after `finish` had already found the
			// terminal not yet raw: restore it here, still listening for a failure to do so.
			if (!stdin.destroyed && stdin.isRaw) {
				const ignore = () => {};
				stdin.on('error', ignore);
				stdin.setRawMode(false);
				stdin.off('error', ignore);
			}
			return;
		}
		stdin.setEncoding('utf8');
		stdin.on('data', onData);
		stdin.resume();
	});
}

async function readStdin(): Promise<string> {
	let text = '';
	for await (const chunk of process.stdin) {
		text += chunk;
	}
	return text;
}

async function confirm(question: string): Promise<boolean> {
	const rl = createInterface({ input: process.stdin, output: process.stdout });
	// A hung-up terminal reports an `error` (also from the mode change on close) and never answers.
	const hangUp = new AbortController();
	rl.on('error', (error) => hangUp.abort(error));
	// Readline puts a terminal in raw mode; closing it is what restores the terminal.
	const onSignal = (signal: NodeJS.Signals) => {
		rl.close();
		process.exit(128 + (osConstants.signals[signal] ?? 0));
	};
	for (const signal of PROMPT_SIGNALS) {
		process.on(signal, onSignal);
	}
	try {
		const answer = await rl.question(question, { signal: hangUp.signal }).catch((error) => {
			throw new Error('Cancelled', { cause: error });
		});
		return /^y(es)?$/i.test(answer.trim());
	} finally {
		for (const signal of PROMPT_SIGNALS) {
			process.off(signal, onSignal);
		}
		rl.close();
	}
}

export async function setupCommand(paths: Paths): Promise<number> {
	const current = resolveCredentials(paths);
	const { serverUrl } = current;
	const interactive = Boolean(process.stdin.isTTY);

	if (current.token && !current.tokenFromEnv) {
		let owner = 'an unknown or revoked account';
		try {
			owner = (await whoami(current)).login;
		} catch (error) {
			if (!(error instanceof ApiError)) {
				throw error;
			}
		}
		console.log(`A token for ${owner} is already saved for ${serverUrl.origin}.`);
		if (interactive && !(await confirm('Replace it? [y/N] '))) {
			return 0;
		}
	}

	console.log(
		[
			'To submit benchmarks you need a token (HarperFast org members only):',
			`  1. Open ${new URL('/tokens', serverUrl)}`,
			'  2. Sign in with GitHub',
			'  3. Click "Create token" and copy it (it is shown once)',
			'',
		].join('\n')
	);
	const token = (interactive ? await promptHidden('Token: ') : await readStdin()).trim();
	if (!token) {
		console.error('No token entered.');
		return 1;
	}

	const candidate: Credentials = { serverUrl, token, tokenWithheld: false, tokenFromEnv: false };
	let identity;
	try {
		identity = await whoami(candidate);
	} catch (error) {
		console.error(`The server rejected the token: ${(error as Error).message}`);
		return 1;
	}
	if (!identity.member) {
		console.error(`${identity.login} is not a HarperFast member; the token was not saved.`);
		return 1;
	}
	saveCredentials(paths, token, serverUrl.href);
	console.log(`Saved the token for ${identity.login} to ${paths.configFile}`);
	if (process.env[TOKEN_KEY]) {
		console.warn(`Warning: ${TOKEN_KEY} is set in your environment and overrides the saved token.`);
	}
	return 0;
}
