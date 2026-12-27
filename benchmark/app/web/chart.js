// Pure numeric helpers for the trend charts: no DOM, so `node --test` covers them.

const MAX_TICKS = 10;

/** Round tick values covering [0, max]: at most `MAX_TICKS`, always finite, always terminating. */
export function niceTicks(max, target = 4) {
	if (!Number.isFinite(max) || max <= 0) {
		return [0, 1];
	}
	const rough = max / target;
	const magnitude = 10 ** Math.floor(Math.log10(rough));
	const step = [1, 2, 2.5, 5, 10].map((factor) => factor * magnitude).find((s) => s >= rough);
	if (step === undefined || !Number.isFinite(step) || step <= 0) {
		return [0, max];
	}
	const ticks = [];
	for (let i = 0; i <= MAX_TICKS; i++) {
		const value = step * i;
		if (!Number.isFinite(value)) {
			break;
		}
		ticks.push(value);
		if (value >= max) {
			break;
		}
	}
	return ticks;
}

/** Maps [d0, d1] onto [r0, r1]; a zero-width or non-finite domain maps everything to the middle. */
export function linearScale([d0, d1], [r0, r1]) {
	const span = d1 - d0;
	if (!Number.isFinite(span) || span === 0) {
		const middle = (r0 + r1) / 2;
		return () => middle;
	}
	return (value) => r0 + ((value - d0) / span) * (r1 - r0);
}

/** Evenly spaced positions for `count` categories across [r0, r1]; one category sits in the middle. */
export function pointPositions(count, [r0, r1]) {
	if (count <= 1) {
		return count === 1 ? [(r0 + r1) / 2] : [];
	}
	const step = (r1 - r0) / (count - 1);
	return Array.from({ length: count }, (_, i) => r0 + step * i);
}

function finitePair([x, y]) {
	return Number.isFinite(x) && Number.isFinite(y);
}

function coordinate(value) {
	return Math.round(value * 100) / 100;
}

/** SVG path data through `points` ([x, y] pairs); a non-finite pair breaks the line. */
export function linePath(points) {
	let path = '';
	let drawing = false;
	for (const point of points) {
		if (!finitePair(point)) {
			drawing = false;
			continue;
		}
		path += `${drawing ? 'L' : 'M'}${coordinate(point[0])} ${coordinate(point[1])}`;
		drawing = true;
	}
	return path;
}

/** A closed area between `upper` and `lower` (same x positions); empty unless every pair is finite. */
export function bandPath(upper, lower) {
	if (upper.length < 2 || upper.length !== lower.length) {
		return '';
	}
	if (![...upper, ...lower].every(finitePair)) {
		return '';
	}
	return `${linePath(upper)}L${linePath([...lower].reverse()).slice(1)}Z`;
}

/** Which of `count` categories get an axis label: the first, the last and evenly spaced ones between. */
export function labelIndexes(count, maxIntervals = 6) {
	const every = Math.max(1, Math.ceil(count / maxIntervals));
	// Rounding the interval count down keeps neighbouring labels at least `every` apart.
	const intervals = Math.floor((count - 1) / every);
	return Array.from({ length: intervals + 1 }, (_, i) =>
		Math.round((i * (count - 1)) / Math.max(1, intervals))
	);
}

/** The index in `positions` closest to `x`. */
export function nearestIndex(positions, x) {
	let best = 0;
	for (let i = 1; i < positions.length; i++) {
		if (Math.abs(positions[i] - x) < Math.abs(positions[best] - x)) {
			best = i;
		}
	}
	return best;
}

const compact = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });
const precise = new Intl.NumberFormat('en', { maximumSignificantDigits: 3 });

/** Three significant digits in full under 10,000, compact from there (12.3K, 1.2M). */
export function formatNumber(value) {
	if (!Number.isFinite(value)) {
		return '—';
	}
	return Math.abs(value) < 10_000 ? precise.format(value) : compact.format(value);
}
