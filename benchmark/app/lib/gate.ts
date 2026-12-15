import { ApiError } from './errors.ts';

interface Gate {
	run<T>(work: () => Promise<T>): Promise<T>;
}

function busy(): ApiError {
	return new ApiError(503, 'busy', 'The server is busy; try again shortly');
}

/**
 * Runs at most `limit` tasks at once and queues up to `queueLimit` more for at most `maxWaitMs`;
 * past either it refuses with 503. Work on one thread gains no throughput from overlapping, only
 * peak memory, so this bounds a burst's memory without slowing a steady stream. The wait bound keeps
 * requests a client has abandoned from holding the queue indefinitely.
 */
export function createGate(limit: number, queueLimit: number, maxWaitMs: number): Gate {
	let running = 0;
	const waiting: Array<() => void> = [];
	return {
		async run(work) {
			if (running >= limit) {
				if (waiting.length >= queueLimit) {
					throw busy();
				}
				await new Promise<void>((resolve, reject) => {
					const admit = () => {
						clearTimeout(timer);
						resolve();
					};
					const timer = setTimeout(() => {
						waiting.splice(waiting.indexOf(admit), 1);
						reject(busy());
					}, maxWaitMs);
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
		},
	};
}
