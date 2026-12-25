import { formatNumber } from './chart.js';
import {
	commonReleases,
	compareRows,
	coverageNote,
	parseState,
	profileLabel,
	resolveSelection,
	runtimeKey,
	runtimeLabel,
	stateToSearch,
} from './model.js';
import { trendChart } from './trend-chart.js';

function required(id) {
	const found = document.getElementById(id);
	if (!found) {
		throw new Error(`index.html has no #${id}`);
	}
	return found;
}

const elements = {
	tabs: /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('[data-view]')),
	filters: required('filters'),
	status: required('status'),
	content: required('content'),
};

let profiles;
let profilesResponse;
let controller;
let generation = 0;
/** The id of the filter that had focus when `render()` rebuilt the filters, to focus it again. */
let refocusId;

class RequestError extends Error {}

function isAbort(error) {
	return error instanceof Error && error.name === 'AbortError';
}

async function fetchJson(path, signal) {
	const response = await fetch(path, { cache: 'no-store', signal });
	const body = await response.json().catch(() => undefined);
	if (!response.ok) {
		throw new RequestError(body?.error ?? `The server answered ${response.status}`);
	}
	return body;
}

function seriesPath(selection) {
	const query = new URLSearchParams({
		profileHash: selection.profile.profileHash,
		runtime: selection.runtime.name,
		runtimeMajor: String(selection.runtime.major),
	});
	return `/api/v1/series?${query}`;
}

function element(name, className, text) {
	const created = document.createElement(name);
	if (className) {
		created.className = className;
	}
	if (text !== undefined) {
		created.textContent = text;
	}
	return created;
}

function option(value, label, selected) {
	const created = element('option', undefined, label);
	created.value = value;
	created.selected = selected;
	return created;
}

function select(id, label, options, onChange) {
	const wrapper = element('label', 'filter');
	wrapper.append(element('span', 'filter-label', label));
	const control = element('select');
	control.id = id;
	control.append(...options);
	control.addEventListener('change', () => onChange(control.value));
	wrapper.append(control);
	return wrapper;
}

// Rebuilding the filters removes the control a keyboard user just changed.
function refocus() {
	const control = refocusId && document.getElementById(refocusId);
	// Only when focus was lost with the rebuilt control, not moved elsewhere while loading.
	const lost = !document.activeElement || document.activeElement === document.body;
	if (control && lost) {
		control.focus();
		refocusId = undefined;
	}
}

function navigate(state) {
	history.pushState(null, '', `${location.pathname}${stateToSearch(state)}`);
	render();
}

function resolved(state, key) {
	const selection = resolveSelection(
		state[key],
		profiles,
		key === 'b' ? profiles[1]?.profileHash : undefined
	);
	// render() only gets here with at least one profile that has a runtime.
	if (!selection) {
		throw new Error('No machine has results');
	}
	return selection;
}

/** The state with both selections spelled out, so a link keeps showing what it showed when made. */
function pinned(state) {
	const pin = (key) => {
		const { profile, runtime } = resolved(state, key);
		return { profile: profile.profileHash, runtime };
	};
	return { ...state, a: pin('a'), b: pin('b') };
}

/** `edited` is the state a change applies to; Compare passes the link as currently written. */
function selectionFilters(state, key, title, edited = () => state) {
	const selection = resolved(state, key);
	const update = (change) => {
		const base = edited();
		navigate({ ...base, [key]: { ...base[key], ...change } });
	};
	const profile = select(
		`filter-${key}-profile`,
		`${title}machine`,
		profiles.map((candidate) =>
			option(candidate.profileHash, profileLabel(candidate), candidate === selection.profile)
		),
		(profileHash) => {
			const { runtime } = resolved({ [key]: { profile: profileHash } }, key);
			update({ profile: profileHash, runtime });
		}
	);
	const runtime = select(
		`filter-${key}-runtime`,
		`${title}runtime`,
		selection.profile.runtimes.map((candidate) =>
			option(
				runtimeKey(candidate),
				`${runtimeLabel(candidate)} (${candidate.runs} run${candidate.runs === 1 ? '' : 's'})`,
				candidate.name === selection.runtime.name && candidate.major === selection.runtime.major
			)
		),
		(key) => {
			const [name, major] = key.split('-');
			update({ profile: selection.profile.profileHash, runtime: { name, major: Number(major) } });
		}
	);
	return { selection, controls: [profile, runtime] };
}

function setStatus(messages, kind) {
	elements.status.replaceChildren(...messages.map((message) => element('p', kind, message)));
}

function showError(error) {
	elements.content.classList.remove('loading');
	elements.content.replaceChildren();
	setStatus([`Could not load results: ${error.message}`], 'error');
}

function begin() {
	controller?.abort();
	controller = new AbortController();
	const token = ++generation;
	elements.content.classList.add('loading');
	return { signal: controller.signal, current: () => token === generation };
}

async function renderTrends(state) {
	const { selection, controls } = selectionFilters(state, 'a', '');
	elements.filters.replaceChildren(...controls);
	refocus();
	const request = begin();
	let series;
	try {
		series = await fetchJson(seriesPath(selection), request.signal);
	} catch (error) {
		if (request.current() && !isAbort(error)) {
			showError(error);
		}
		return;
	}
	if (!request.current()) {
		return;
	}
	elements.content.classList.remove('loading');
	const notes = [
		coverageNote(series),
		coverageNote(profilesResponse),
		linksUnavailable(state, 'a') && `The ${UNAVAILABLE_LINK}`,
	].filter(Boolean);
	setStatus([...new Set(notes)], 'note');
	if (series.benchmarks.length === 0) {
		elements.content.replaceChildren(
			element('p', 'empty', 'No measured results for this machine and runtime.')
		);
		return;
	}
	const grid = element('div', 'chart-grid');
	grid.append(...series.benchmarks.map((benchmark) => trendChart(benchmark)));
	elements.content.replaceChildren(grid);
}

function compareTable(rows, labelA, labelB) {
	const table = element('table', 'compare-table');
	const head = element('tr');
	head.append(element('th', undefined, 'Benchmark'));
	for (const label of ['A ops/s', 'B ops/s', 'B / A', 'Runs (A / B)']) {
		head.append(element('th', 'number', label));
	}
	table.append(head);
	for (const row of rows) {
		const tr = element('tr');
		tr.append(
			element('td', 'benchmark', row.label),
			element('td', 'number', formatNumber(row.a.hz.median)),
			element('td', 'number', formatNumber(row.b.hz.median)),
			element(
				'td',
				`number ${row.ratio === null ? '' : row.ratio >= 1 ? 'faster' : 'slower'}`,
				row.ratio === null ? '—' : `${row.ratio.toFixed(2)}×`
			),
			element('td', 'number', `${row.a.runs} / ${row.b.runs}`)
		);
		table.append(tr);
	}
	const caption = element('caption', undefined, `A: ${labelA} · B: ${labelB}`);
	table.prepend(caption);
	return table;
}

const UNAVAILABLE_LINK =
	'linked machine or runtime has no results in this window; showing the default one instead.';

/** Whether the link names a machine or runtime the current window has no results for. */
function linksUnavailable(raw, key) {
	const { profile, runtime } = raw[key];
	const shown = resolved(raw, key);
	return (
		(profile !== undefined && shown.profile.profileHash !== profile) ||
		(runtime !== undefined &&
			(shown.runtime.name !== runtime.name || shown.runtime.major !== runtime.major))
	);
}

async function renderCompare(raw) {
	const state = pinned(raw);
	// A side whose link the window cannot show keeps it, to show again once it is back.
	const unavailable = ['a', 'b'].filter((key) => linksUnavailable(raw, key));
	let current = {
		...state,
		...Object.fromEntries(unavailable.map((key) => [key, raw[key]])),
	};
	const link = (next) => {
		const search = stateToSearch(next);
		if (search !== location.search) {
			history.replaceState(null, '', `${location.pathname}${search}`);
		}
		current = next;
	};
	link(current);
	const a = selectionFilters(state, 'a', 'A ', () => current);
	const b = selectionFilters(state, 'b', 'B ', () => current);
	elements.filters.replaceChildren(...a.controls, ...b.controls);
	refocus();
	const request = begin();
	let seriesA;
	let seriesB;
	try {
		[seriesA, seriesB] = await Promise.all([
			fetchJson(seriesPath(a.selection), request.signal),
			fetchJson(seriesPath(b.selection), request.signal),
		]);
	} catch (error) {
		if (request.current() && !isAbort(error)) {
			controller.abort();
			showError(error);
		}
		return;
	}
	if (!request.current()) {
		return;
	}
	elements.content.classList.remove('loading');
	const releases = commonReleases(seriesA, seriesB);
	const release = releases.includes(state.release) ? state.release : releases[0];
	if (release && current.release === undefined) {
		link({ ...current, release });
	}
	if (releases.length > 0) {
		elements.filters.append(
			select(
				'filter-release',
				'Release',
				releases.map((version) => option(version, version, version === release)),
				(version) => navigate({ ...current, release: version })
			)
		);
		refocus();
	}
	const notes = [
		coverageNote(seriesA) && `A: ${coverageNote(seriesA)}`,
		coverageNote(seriesB) && `B: ${coverageNote(seriesB)}`,
		...unavailable.map((key) => `${key.toUpperCase()}: the ${UNAVAILABLE_LINK}`),
		current.release !== undefined &&
			release !== current.release &&
			`Release ${current.release} is not common to both${release ? `; showing ${release}` : ''}.`,
	].filter(Boolean);
	setStatus(notes, 'note');
	if (!release) {
		elements.content.replaceChildren(element('p', 'empty', 'These two have no release in common.'));
		return;
	}
	const rows = compareRows(seriesA, seriesB, release);
	if (rows.length === 0) {
		elements.content.replaceChildren(
			element(
				'p',
				'empty',
				`No benchmark was measured with the same workload by both at ${release}.`
			)
		);
		return;
	}
	const labelA = `${profileLabel(a.selection.profile)}, ${runtimeLabel(a.selection.runtime)}`;
	const labelB = `${profileLabel(b.selection.profile)}, ${runtimeLabel(b.selection.runtime)}`;
	elements.content.replaceChildren(compareTable(rows, labelA, labelB));
}

function render() {
	const focused = document.activeElement;
	refocusId = focused && elements.filters.contains(focused) ? focused.id : undefined;
	const state = parseState(location.search);
	for (const tab of elements.tabs) {
		tab.setAttribute('aria-current', tab.dataset.view === state.view ? 'page' : 'false');
	}
	if (!profiles) {
		return;
	}
	if (profiles.length === 0) {
		elements.filters.replaceChildren();
		setStatus([], 'note');
		elements.content.replaceChildren(element('p', 'empty', 'No results have been submitted yet.'));
		return;
	}
	(state.view === 'compare' ? renderCompare(state) : renderTrends(state)).catch(showError);
}

for (const tab of elements.tabs) {
	tab.addEventListener('click', (event) => {
		event.preventDefault();
		navigate({ ...parseState(location.search), view: tab.dataset.view });
	});
}
window.addEventListener('popstate', render);

try {
	profilesResponse = await fetchJson('/api/v1/profiles');
	profiles = profilesResponse.profiles.filter((profile) => profile.runtimes.length > 0);
	render();
} catch (error) {
	showError(error);
}
