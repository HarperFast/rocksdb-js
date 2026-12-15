import { ApiError } from './errors.ts';
import { isIPv4, isIPv6 } from 'node:net';

interface RateRule {
	scope: string;
	limit: number;
	windowMs: number;
}

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

/**
 * Fixed windows. The longest must not outlast the `RateLimit` table's expiration, which ages a
 * window's row out after its last write.
 */
export const RATE_RULES = {
	exchange: { scope: 'exchange', limit: 60, windowMs: MINUTE },
	exchangeAddress: { scope: 'exchange-address', limit: 30, windowMs: HOUR },
	exchangeAccount: { scope: 'exchange-account', limit: 20, windowMs: DAY },
	account: { scope: 'account', limit: 600, windowMs: HOUR },
	/** Every submit request, taken before the document is read, so a replayed document is metered. */
	submitRequest: { scope: 'submit-request', limit: 600, windowMs: HOUR },
	submit: { scope: 'submit', limit: 120, windowMs: HOUR },
	statusAddress: { scope: 'status-address', limit: 300, windowMs: HOUR },
	statusUnaddressed: { scope: 'status-unaddressed', limit: 1200, windowMs: HOUR },
	/** The dashboard's profiles and series reads; a view makes one to three. */
	readAddress: { scope: 'read-address', limit: 600, windowMs: HOUR },
	readUnaddressed: { scope: 'read-unaddressed', limit: 2400, windowMs: HOUR },
} as const satisfies Record<string, RateRule>;

export const LONGEST_WINDOW_MS = DAY;

/** `reserve` must be atomic across every worker thread: two callers must never both take the last slot. */
export interface CounterStore {
	reserve(key: string, limit: number): Promise<boolean>;
}

export function rateLimitKey(rule: RateRule, subject: string | number, now: number): string {
	return `${rule.scope}:${subject}:${Math.floor(now / rule.windowMs)}`;
}

/** Takes a slot of `rule` for `subject`, or refuses with 429. A taken slot is never given back. */
export async function reserve(
	store: CounterStore,
	rule: RateRule,
	subject: string | number,
	now: number
): Promise<void> {
	if (!(await store.reserve(rateLimitKey(rule, subject, now), rule.limit))) {
		throw new ApiError(429, 'rate-limited', 'Too many requests; try again later');
	}
}

function ipv6Groups(address: string): number[] {
	let text = address.replace(/%.*$/, '');
	const embedded = /(\d+)\.(\d+)\.(\d+)\.(\d+)$/.exec(text);
	if (embedded) {
		const [a, b, c, d] = embedded.slice(1).map(Number);
		text = `${text.slice(0, embedded.index)}${((a << 8) | b).toString(16)}:${((c << 8) | d).toString(16)}`;
	}
	const parse = (part: string) => (part ? part.split(':').map((group) => parseInt(group, 16)) : []);
	const [head, tail] = text.split('::');
	if (tail === undefined) {
		return parse(head);
	}
	const left = parse(head);
	const right = parse(tail);
	return [...left, ...Array<number>(8 - left.length - right.length).fill(0), ...right];
}

/**
 * One holder of an IPv6 /64 can pick any address in it, so the prefix is the subject; an
 * IPv4-mapped address is its IPv4 form, so a dual-stack listener meters it with the plain one.
 */
export function addressSubject(address: string): string {
	if (isIPv4(address) || !isIPv6(address)) {
		return address;
	}
	const groups = ipv6Groups(address);
	if (groups.slice(0, 5).every((group) => group === 0) && groups[5] === 0xffff) {
		return [groups[6] >> 8, groups[6] & 0xff, groups[7] >> 8, groups[7] & 0xff].join('.');
	}
	return `${groups
		.slice(0, 4)
		.map((group) => group.toString(16))
		.join(':')}::/64`;
}

/**
 * A request with no client address takes a slot of `unaddressed`, shared by every such request, or
 * skips the limit when there is none: a shared key lets a few of those requests lock out all the
 * rest, so it suits only a route that has no other bound.
 */
export async function reserveForAddress(
	store: CounterStore,
	rule: RateRule,
	address: string | undefined,
	now: number,
	unaddressed?: RateRule
): Promise<void> {
	if (address) {
		await reserve(store, rule, addressSubject(address), now);
	} else if (unaddressed) {
		await reserve(store, unaddressed, 'all', now);
	}
}
