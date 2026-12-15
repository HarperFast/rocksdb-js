import { ApiError } from './errors.ts';

interface Gate {
	run<T>(subject: string | undefined, work: () => Promise<T>): Promise<T>;
}

export interface GateLimits {
	running: number;
	queued: number;
	/** Running plus queued tasks one subject may hold; an undefined subject is not limited. */
	perSubject: number;
	maxWaitMs: number;
}

function busy(): ApiError {
	return new ApiError(503, 'busy', 'The server is busy; try again shortly');
}

/**
 * Runs at most `running` tasks at once and queues up to `queued` more for at most `maxWaitMs`; past
 * either it refuses with 503. Work on one thread gains no throughput from overlapping, only peak
 * memory, so this bounds a burst's memory without slowing a steady stream. The wait bound keeps
 * requests a client has abandoned from holding the queue, and the per-subject bound keeps one client
 * from holding all of it.
 */
export function createGate(limits: GateLimits): Gate {
	let running = 0;
	const waiting: Array<() => void> = [];
	const held = new Map<string, number>();
	return {
		async run(subject, work) {
			if (subject !== undefined && (held.get(subject) ?? 0) >= limits.perSubject) {
				throw busy();
			}
			if (running >= limits.running && waiting.length >= limits.queued) {
				throw busy();
			}
			if (subject !== undefined) {
				held.set(subject, (held.get(subject) ?? 0) + 1);
			}
			try {
				if (running >= limits.running) {
					await new Promise<void>((resolve, reject) => {
						const admit = () => {
							clearTimeout(timer);
							resolve();
						};
						const timer = setTimeout(() => {
							waiting.splice(waiting.indexOf(admit), 1);
							reject(busy());
						}, limits.maxWaitMs);
						waiting.push(admit);
					});
				} else {
					running++;
				}
				try {
					return await work();
				} finally {
					const next = waiting.shift();
					if (next) {
						next();
					} else {
						running--;
					}
				}
			} finally {
				if (subject !== undefined) {
					const count = held.get(subject)! - 1;
					if (count === 0) {
						held.delete(subject);
					} else {
						held.set(subject, count);
					}
				}
			}
		},
	};
}
