import {
	bandPath,
	formatNumber,
	labelIndexes,
	linearScale,
	linePath,
	nearestIndex,
	niceTicks,
	pointPositions,
} from './chart.js';
import { compareVersions } from './model.js';

const SVG = 'http://www.w3.org/2000/svg';
const WIDTH = 360;
const HEIGHT = 200;
const MARGIN = { top: 12, right: 16, bottom: 28, left: 48 };
/** Categorical slots in fixed order (style.css `--series-N`); a ninth workload folds into the table. */
const SERIES_SLOTS = 8;

function svg(name, attributes = {}) {
	const element = document.createElementNS(SVG, name);
	for (const [key, value] of Object.entries(attributes)) {
		element.setAttribute(key, String(value));
	}
	return element;
}

function html(name, className, text) {
	const element = document.createElement(name);
	if (className) {
		element.className = className;
	}
	if (text !== undefined) {
		element.textContent = text;
	}
	return element;
}

function workloadName(line) {
	return `Workload ${line.workloadHash.slice(0, 8)}`;
}

function tooltipRow(line, index, point) {
	const row = html('div', 'tooltip-row');
	row.append(html('span', `key series-${index + 1}`));
	const value = html('span', 'tooltip-value', `${formatNumber(point.hz.median)} ops/s`);
	const detail = html(
		'span',
		'tooltip-detail',
		`${workloadName(line)} · ${point.runs} run${point.runs === 1 ? '' : 's'} · range ${formatNumber(point.hz.min)}–${formatNumber(point.hz.max)} · rme ±${formatNumber(point.rme)}% · p99 ${formatNumber(point.p99)} ms`
	);
	row.append(value, detail);
	return row;
}

function pointsTable(benchmark) {
	const table = html('table');
	const head = html('tr');
	for (const label of [
		'Release',
		'Workload',
		'Median ops/s',
		'Min',
		'Max',
		'Runs',
		'rme %',
		'p99 ms',
	]) {
		head.append(html('th', undefined, label));
	}
	table.append(head);
	const rows = benchmark.series
		.flatMap((line) => line.points.map((point) => ({ line, point })))
		.sort((a, b) => compareVersions(b.point.version, a.point.version));
	for (const { line, point } of rows) {
		const row = html('tr');
		for (const cell of [
			point.version,
			workloadName(line),
			formatNumber(point.hz.median),
			formatNumber(point.hz.min),
			formatNumber(point.hz.max),
			String(point.runs),
			formatNumber(point.rme),
			formatNumber(point.p99),
		]) {
			row.append(html('td', undefined, cell));
		}
		table.append(row);
	}
	return table;
}

function dataTable(benchmark) {
	const details = html('details', 'chart-table');
	details.append(html('summary', undefined, 'Table'));
	let built = false;
	let failure;
	details.addEventListener('toggle', () => {
		if (details.open && !built) {
			failure?.remove();
			try {
				details.append(pointsTable(benchmark));
				built = true;
			} catch (error) {
				failure = html(
					'p',
					'error',
					`Could not build the table: ${/** @type {Error} */ (error).message}`
				);
				details.append(failure);
			}
		}
	});
	return details;
}

/** One benchmark's chart card: median ops/s per release, a line per workload with its min–max band. */
export function trendChart(benchmark) {
	const lines = benchmark.series.slice(0, SERIES_SLOTS);
	const releases = [
		...new Set(lines.flatMap((line) => line.points.map((point) => point.version))),
	].sort(compareVersions);
	const max = Math.max(...lines.flatMap((line) => line.points.map((point) => point.hz.max)));
	const ticks = niceTicks(max);
	// The last tick can fall short of `max` when the tick count is capped.
	const y = linearScale([0, Math.max(ticks.at(-1), max)], [HEIGHT - MARGIN.bottom, MARGIN.top]);
	const xs = pointPositions(releases.length, [MARGIN.left, WIDTH - MARGIN.right]);
	const xOf = new Map(releases.map((version, index) => [version, xs[index]]));

	const card = html('figure', 'chart-card');
	card.append(html('figcaption', 'chart-title', benchmark.id));
	const chart = svg('svg', {
		viewBox: `0 0 ${WIDTH} ${HEIGHT}`,
		class: 'chart',
		role: 'img',
		tabindex: 0,
	});
	chart.setAttribute('aria-label', `${benchmark.id}: median operations per second by release`);

	for (const tick of ticks) {
		const position = y(tick);
		chart.append(
			svg('line', {
				class: 'grid',
				x1: MARGIN.left,
				x2: WIDTH - MARGIN.right,
				y1: position,
				y2: position,
			})
		);
		const label = svg('text', {
			class: 'tick',
			x: MARGIN.left - 6,
			y: position,
			'text-anchor': 'end',
			'dominant-baseline': 'middle',
		});
		label.textContent = formatNumber(tick);
		chart.append(label);
	}
	chart.append(
		svg('line', {
			class: 'axis',
			x1: MARGIN.left,
			x2: WIDTH - MARGIN.right,
			y1: HEIGHT - MARGIN.bottom,
			y2: HEIGHT - MARGIN.bottom,
		})
	);
	for (const index of labelIndexes(releases.length)) {
		const label = svg('text', {
			class: 'tick',
			x: xs[index],
			y: HEIGHT - MARGIN.bottom + 16,
			'text-anchor': 'middle',
		});
		label.textContent = releases[index];
		chart.append(label);
	}

	lines.forEach((line, index) => {
		const slot = `series-${index + 1}`;
		const upper = line.points.map((point) => [xOf.get(point.version), y(point.hz.max)]);
		const lower = line.points.map((point) => [xOf.get(point.version), y(point.hz.min)]);
		const band = bandPath(upper, lower);
		if (band) {
			chart.append(svg('path', { class: `band ${slot}`, d: band }));
		}
		const medians = line.points.map((point) => [xOf.get(point.version), y(point.hz.median)]);
		chart.append(svg('path', { class: `line ${slot}`, d: linePath(medians) }));
		for (const [cx, cy] of medians) {
			if (Number.isFinite(cx) && Number.isFinite(cy)) {
				chart.append(svg('circle', { class: `marker ${slot}`, cx, cy, r: 4 }));
			}
		}
	});

	const crosshair = svg('line', {
		class: 'crosshair',
		y1: MARGIN.top,
		y2: HEIGHT - MARGIN.bottom,
		visibility: 'hidden',
	});
	chart.append(crosshair);
	const hit = svg('rect', {
		class: 'hit',
		x: MARGIN.left - 12,
		y: 0,
		width: WIDTH - MARGIN.left - MARGIN.right + 24,
		height: HEIGHT,
	});
	chart.append(hit);

	const plot = html('div', 'chart-plot');
	const tooltip = html('div', 'tooltip');
	tooltip.hidden = true;
	plot.append(chart, tooltip);
	card.append(plot);

	if (lines.length > 1) {
		const legend = html('div', 'legend');
		lines.forEach((line, index) => {
			const item = html('span', 'legend-item');
			item.append(
				html('span', `key series-${index + 1}`),
				document.createTextNode(workloadName(line))
			);
			legend.append(item);
		});
		card.append(legend);
	}
	card.append(dataTable(benchmark));

	let active = -1;
	const show = (index) => {
		active = index;
		const version = releases[index];
		const x = xs[index];
		crosshair.setAttribute('x1', String(x));
		crosshair.setAttribute('x2', String(x));
		crosshair.setAttribute('visibility', 'visible');
		tooltip.replaceChildren(html('div', 'tooltip-title', `rocksdb-js ${version}`));
		lines.forEach((line, lineIndex) => {
			const point = line.points.find((candidate) => candidate.version === version);
			if (point) {
				tooltip.append(tooltipRow(line, lineIndex, point));
			}
		});
		tooltip.hidden = false;
		const fraction = x / WIDTH;
		tooltip.classList.toggle('tooltip-left', fraction > 0.5);
		tooltip.style.setProperty('--x', `${(fraction * 100).toFixed(2)}%`);
	};
	const hide = () => {
		active = -1;
		crosshair.setAttribute('visibility', 'hidden');
		tooltip.hidden = true;
	};
	chart.addEventListener('pointermove', (event) => {
		const box = chart.getBoundingClientRect();
		const x = ((event.clientX - box.left) / box.width) * WIDTH;
		show(nearestIndex(xs, x));
	});
	chart.addEventListener('pointerleave', hide);
	chart.addEventListener('focus', () => show(releases.length - 1));
	chart.addEventListener('blur', hide);
	chart.addEventListener('keydown', (event) => {
		if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
			event.preventDefault();
			const step = event.key === 'ArrowLeft' ? -1 : 1;
			show(
				Math.min(
					releases.length - 1,
					Math.max(0, (active < 0 ? releases.length - 1 : active) + step)
				)
			);
		} else if (event.key === 'Escape') {
			hide();
		}
	});
	return card;
}
