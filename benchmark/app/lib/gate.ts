import { ApiError } from './errors.ts';

export interface Gate {
	run<T>(subject: string, work: () => Promise<T>): Promise<T>;
}

interface GateLimits {
	running: number;
	queued: number;
	/** Running plus queued tasks one subject may hold. */
	perSubject: number;
	maxWaitMs: number;
}

function busy(): ApiError {
	return new ApiError(503, 'busy', 'The server is busy; try again shortly');
}

/**
 * Runs at most `running` tasks at once and queues up to `queued` more for at most `maxWaitMs`; past
 * either it refuses with 503. Work on one thread gains no throughput from overlapping, only peak
 * memory, so this bounds a burst's memory without slowing a steady stream. The wait bound limits how
 * long a request its client abandoned can hold a queue slot, and the per-subject bound keeps one
 * client from holding all of it.
 */
export function createGate(limits: GateLimits): Gate {
	let running = 0;
	const waiting: Array<{ deadline: number; admit: () => void; expire: () => void }> = [];
	const held = new Map<string, number>();
	/** Hands the slot to the next waiter still inside its bound; a timer can fire after its deadline. */
	function release(): void {
		for (let next = waiting.shift(); next; next = waiting.shift()) {
			if (performance.now() < next.deadline) {
				next.admit();
				return;
			}
			next.expire();
		}
		running--;
	}
	return {
		async run(subject, work) {
			if ((held.get(subject) ?? 0) >= limits.perSubject) {
				throw busy();
			}
			if (running >= limits.running && waiting.length >= limits.queued) {
				throw busy();
			}
			held.set(subject, (held.get(subject) ?? 0) + 1);
			try {
				if (running >= limits.running) {
					const deadline = performance.now() + limits.maxWaitMs;
					await new Promise<void>((resolve, reject) => {
						const waiter = {
							deadline,
							admit: () => {
								clearTimeout(timer);
								resolve();
							},
							expire: () => {
								clearTimeout(timer);
								reject(busy());
							},
						};
						const timer = setTimeout(() => {
							waiting.splice(waiting.indexOf(waiter), 1);
							reject(busy());
						}, limits.maxWaitMs);
						waiting.push(waiter);
					});
					// Other continuations can run between the handoff and this one.
					if (performance.now() >= deadline) {
						release();
						throw busy();
					}
				} else {
					running++;
				}
				try {
					return await work();
				} finally {
					release();
				}
			} finally {
				const count = held.get(subject)! - 1;
				if (count === 0) {
					held.delete(subject);
				} else {
					held.set(subject, count);
				}
			}
		},
	};
}
