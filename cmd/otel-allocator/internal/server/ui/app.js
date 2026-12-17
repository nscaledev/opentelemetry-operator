'use strict';
// Target allocator debugger UI. Same design as the vmagent-rs debugger; no dependencies; read-only; talks to /api/v1/debug/*.

const API = '../../api/v1/debug';
const $main = document.getElementById('main');
let timer = null;
let renderSeq = 0;
const keep = {};

// ---------- helpers (shared with the vmagent-rs debugger) ----------
function h(tag, attrs, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === 'class') el.className = v;
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v === true ? '' : v);
  }
  for (const kid of kids.flat(Infinity)) {
    if (kid == null || kid === false) continue;
    el.append(kid.nodeType ? kid : document.createTextNode(String(kid)));
  }
  return el;
}
async function api(path) {
  const r = await fetch(`${API}/${path}`, { headers: { accept: 'application/json' } });
  const j = await r.json().catch(() => ({ status: 'error', error: r.statusText }));
  if (!r.ok || j.status === 'error') throw Object.assign(new Error(j.error || r.statusText), { status: r.status });
  return j.data;
}
const nf = new Intl.NumberFormat('en-US');
function num(v) {
  if (v == null || isNaN(v)) return '–';
  const a = Math.abs(v);
  if (a >= 1e9) return (v / 1e9).toFixed(2) + 'G';
  if (a >= 1e6) return (v / 1e6).toFixed(2) + 'M';
  if (a >= 1e4) return (v / 1e3).toFixed(1) + 'k';
  return Number.isInteger(v) ? nf.format(v) : v.toFixed(a < 10 ? 2 : 1);
}
function full(v) { return v == null ? '' : nf.format(Math.round(v)); }
function dur(sec) {
  if (sec == null || isNaN(sec)) return '–';
  if (sec < 1) return (sec * 1e3).toFixed(0) + ' ms';
  if (sec < 120) return sec.toFixed(sec < 10 ? 1 : 0) + ' s';
  if (sec < 7200) return (sec / 60).toFixed(1) + ' min';
  if (sec < 172800) return (sec / 3600).toFixed(1) + ' h';
  return (sec / 86400).toFixed(1) + ' d';
}
function pct(r) { return r == null || isNaN(r) ? '–' : (r * 100).toFixed(r < 0.1 ? 2 : 1) + '%'; }
function ago(ms) { return ms > 0 ? dur(Math.max(0, Date.now() - ms) / 1000) + ' ago' : 'never'; }
function clock(ms) { return new Date(ms).toLocaleTimeString(); }
function stamp(ms) { return ms > 0 ? h('span', { title: new Date(ms).toISOString() }, ago(ms)) : h('span', { class: 'muted' }, 'never'); }
function plural(n, one, many) { return `${full(n)} ${n === 1 ? one : (many || one + 's')}`; }
// Derived values: ≈ plus a dotted underline; the tooltip says how the number was made.
function est(node, on, why) {
  if (!on) return node;
  return h('span', { class: 'est', title: 'estimate: ' + why }, h('i', {}, '≈'), node);
}
const UNIT_CLASS = { samples: 'smp', targets: 'tgt', s: 'dur' };
function val(v, unit) {
  const n = v == null || (typeof v === 'number' && isNaN(v)) ? '–' : num(v);
  return h('span', { class: 'u u-' + (UNIT_CLASS[unit] || 'x') }, n, unit && n !== '–' ? h('small', {}, unit) : null);
}
function tile(k, v, sub, cls) { return h('div', { class: 'tile ' + (cls || '') }, h('div', { class: 'k', title: k }, k), h('div', { class: 'v' }, v), sub ? h('div', { class: 's' }, sub) : null); }
// A bar behind the number; `fair` draws the dashed fair-share mark.
function barCell(text, value, max, alt, fair) {
  const w = max > 0 ? Math.max(0, Math.min(100, value / max * 100)) : 0;
  const f = fair && max > 0 ? Math.min(100, fair / max * 100) : null;
  return h('td', { class: 'num bar' + (alt ? ' alt' : '') }, h('i', { style: `width:${w}%` }), f != null ? h('b', { class: 'fair', style: `left:${f}%`, title: `fair share ${full(fair)}` }) : null, h('span', {}, text));
}
function chip(k, v) { return h('span', { class: 'chip' }, h('b', {}, k), '=', JSON.stringify(v)); }
function errBox(e) { return h('div', { class: 'banner err' }, e.status === 404 ? 'Not found: ' : 'Error: ', e.message || String(e)); }
function table(cols, rows, opts) {
  opts = opts || {};
  cols = cols.filter(Boolean);
  const thead = h('tr', {}, cols.map(c => h('th', {
    class: (c.num ? 'num ' : '') + (c.sort ? 'sortable ' : '') + (opts.sort === c.sort && c.sort ? 'sorted' : ''),
    title: c.title, onclick: c.sort && opts.onsort ? () => opts.onsort(c.sort) : null,
  }, c.name, opts.sort === c.sort && c.sort ? (opts.order === 'asc' ? ' ▲' : ' ▼') : '')));
  const body = rows.length ? rows.map(r => h('tr', { class: opts.rowClass ? opts.rowClass(r) : null }, cols.map(c => {
    const v = c.cell(r);
    return v && v.tagName === 'TD' ? v : h('td', { class: (c.num ? 'num ' : '') + (c.wrap ? 'wrap ' : '') + (c.text ? 'text' : '') }, v);
  }))) : [h('tr', {}, h('td', { colspan: cols.length, class: 'empty' }, opts.empty || 'No data'))];
  return h('table', { id: opts.id, class: opts.cls }, h('thead', {}, thead), h('tbody', {}, body));
}
function parseHash() {
  const raw = location.hash.replace(/^#\/?/, '');
  const [path, qs] = raw.split('?');
  const parts = path.split('/').filter(Boolean).map(x => { try { return decodeURIComponent(x); } catch (_) { return x; } });
  return { tab: parts[0] || 'overview', arg: parts.slice(1).join('/'), q: Object.fromEntries(new URLSearchParams(qs || '')) };
}
function hashFor(tab, q) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(q || {})) if (v !== '' && v != null) p.set(k, v);
  const qs = p.toString();
  return `#/${tab}${qs ? '?' + qs : ''}`;
}
function setQuery(tab, q) { location.hash = hashFor(tab, q); }
function focusState() {
  const a = document.activeElement;
  return a && a.id && $main.contains(a) ? { id: a.id, start: a.selectionStart, end: a.selectionEnd } : null;
}
function restoreFocus(f) {
  if (!f) return;
  const el = document.getElementById(f.id);
  if (!el) return;
  el.focus();
  try { el.setSelectionRange(f.start, f.end); } catch (_) { /* not a text input */ }
}
function searchBox(id, value, placeholder, onset) {
  let deb = null;
  return h('input', { type: 'search', id, value: value || '', placeholder, oninput: e => { clearTimeout(deb); const v = e.target.value; deb = setTimeout(() => onset(v), 350); } });
}
function seg(options, current, onpick) {
  return h('div', { class: 'seg' }, options.map(([v, n, cnt, cls]) => h('button', { class: (v === current ? 'on ' : '') + (cls || ''), onclick: () => onpick(v) }, n, cnt != null ? h('span', { class: 'cnt' }, full(cnt)) : null)));
}
function select(id, options, current, onpick) {
  return h('select', { id, onchange: e => onpick(e.target.value) }, options.map(([v, n]) => h('option', { value: v, selected: v === current }, n)));
}
// Server-side paging: the page only ever holds one page of rows.
function pager(tab, q, p, sizes) {
  const off = p.offset, lim = p.limit;
  return h('div', { class: 'pager' },
    h('button', { disabled: off <= 0, onclick: () => setQuery(tab, Object.assign({}, q, { offset: Math.max(0, off - lim) })) }, '‹ Prev'),
    h('span', {}, p.filtered ? `${full(off + 1)}–${full(Math.min(off + lim, p.filtered))} of ${full(p.filtered)}` : '0', p.filtered !== p.total ? ` (filtered from ${full(p.total)})` : ''),
    h('button', { disabled: off + lim >= p.filtered, onclick: () => setQuery(tab, Object.assign({}, q, { offset: off + lim })) }, 'Next ›'),
    h('select', { onchange: e => setQuery(tab, Object.assign({}, q, { offset: 0, limit: e.target.value })) }, (sizes || [25, 50, 100, 500]).map(n => h('option', { value: n, selected: n === lim }, `${n} / page`))));
}
function sorter(tab, q, d) { return k => setQuery(tab, Object.assign({}, q, { offset: 0, sort: k, order: d.sort === k && d.order === 'desc' ? 'asc' : 'desc' })); }

// ---------- allocator vocabulary ----------
const enc = encodeURIComponent;
function collectorLink(name) { return name ? h('a', { href: `#/collector/${enc(name)}` }, name) : h('span', { class: 'muted' }, 'unassigned'); }
function jobLink(job) { return h('a', { href: `#/job/${enc(job)}` }, job); }
function targetLink(id, url) { return h('a', { href: `#/target/${id}` }, url); }
const SRC = { job_median: 'the median weight of its job', global_median: 'the median weight of all targets', default: 'the default weight 1' };
// Weight: measured, ≈ estimated, or "not measured" for strategies without weights; never a fake zero.
function weightVal(w, state, src) {
  if (w == null || state === 'not_measured') return h('span', { class: 'nm', title: 'this strategy does not measure target weights' }, 'not measured');
  return est(val(w, 'samples'), state === 'estimated', `${SRC[src] || 'no collector reported this target yet'}: no collector reported this target yet`);
}
const REASONS = { adopt: 'adopt', rebalance: 'rebalance', collector_added: 'collector added', collector_removed: 'collector removed' };
function reasonTag(r) { return h('span', { class: 'reason ' + r, title: REASON_HELP[r] }, REASONS[r] || r); }
const REASON_HELP = {
  adopt: 'first successful poll: assigned to the collector that already scrapes it',
  rebalance: 'moved from an overloaded collector to the least loaded one',
  collector_added: 'reassigned when a collector joined',
  collector_removed: 'reassigned because its collector left',
};
// Poll health: blue dot when answering; vermillion diamond plus ✕ only when failing.
function pollBadge(p, strategy) {
  if (strategy !== 'weighted') return h('span', { class: 'muted' }, 'n/a');
  if (!p) return h('span', { class: 'hb unknown', title: 'not polled yet' }, h('span', { class: 'lg' }, '○'), ' not polled');
  if (p.last_error) return h('span', { class: 'hb down', title: p.last_error }, h('span', { class: 'lg' }, '✕'), ` failing ×${p.failures}`);
  return h('span', { class: 'hb up', title: `${full(p.reported)} targets reported` }, h('span', { class: 'lg' }, '●'), ` ok · ${full(p.reported)}`);
}
function balanceBadge(c) {
  if (c.over) return h('span', { class: 'badge warn', title: 'above fair share by more than the rebalance threshold' }, '▲ over threshold');
  if (c.under) return h('span', { class: 'badge', title: 'below fair share by more than the rebalance threshold; later polls fill it' }, '▽ under');
  return h('span', { class: 'badge ok' }, '● within');
}
function keyChips(kl) { return Object.entries(kl || {}).map(([k, v]) => chip(k, v)); }

// Collector load bars: target count and weight side by side, with the fair share dashed.
function loadTable(cols, weighted, opts) {
  opts = opts || {};
  const maxT = Math.max(1, ...cols.map(c => c.targets));
  const fairT = cols.length ? cols.reduce((a, c) => a + c.targets, 0) / cols.length : 0;
  const maxW = Math.max(1, ...cols.map(c => Math.max(c.weight || 0, c.fair || 0)));
  return table([
    { name: 'Collector', sort: opts.sortable && 'name', cell: c => h('span', { title: c.since_ms ? 'member since ' + new Date(c.since_ms).toLocaleString() : null }, pollDot(c, weighted), collectorLink(c.name)) },
    { name: 'Targets', num: true, sort: opts.sortable && 'targets', title: 'dashed: mean targets per collector', cell: c => barCell(val(c.targets, 'targets'), c.targets, maxT, false, fairT) },
    { name: 'Weight', num: true, sort: opts.sortable && 'weight', title: 'sum of samples per scrape; dashed: the fair load the rebalancer aims for', cell: c => weighted ? barCell(val(c.weight, 'samples'), c.weight, maxW, true, c.fair) : h('td', { class: 'num' }, weightVal(null)) },
    { name: 'Share', num: true, sort: opts.sortable && 'share', title: weighted ? 'share of total weight' : 'share of all targets', cell: c => pct(c.share) },
    { name: weighted ? 'vs fair' : 'vs mean', num: true, sort: opts.sortable && 'ratio', title: weighted ? 'load / fair load' : 'targets / mean targets', cell: c => h('span', { class: c.over ? 'hot' : '' }, pct(c.ratio)) },
    weighted ? { name: 'Balance', cell: balanceBadge } : null,
    ...(opts.extra || []),
  ], cols, { cls: 'loadbars', sort: opts.sort, order: opts.order, onsort: opts.onsort, rowClass: opts.rowClass, empty: 'No collectors.' });
}
function pollDot(c, weighted) {
  if (!weighted || !c.poll) return h('span', { class: 'dot up' });
  return c.poll.last_error ? h('span', { class: 'dot down', title: 'weight poll failing' }) : h('span', { class: 'dot up', title: 'weight poll ok' });
}
const TARGET_COLS = opts => [
  { name: 'Target', sort: 'url', wrap: true, cell: r => h('div', {}, targetLink(r.id, r.url), h('div', { class: 'tiny' }, keyChips(r.key_labels))) },
  opts.noJob ? null : { name: 'Job', sort: 'job', cell: r => jobLink(r.job) },
  opts.noCollector ? null : { name: 'Collector', sort: 'collector', cell: r => collectorLink(r.collector) },
  { name: 'Weight', sort: 'weight', num: true, title: '≈ = estimated from a median; no collector reported it yet', cell: r => weightVal(r.weight, r.weight_state, r.estimate_source) },
  { name: 'Last move', sort: 'moved', num: true, cell: r => r.last_move_ms ? h('span', {}, r.last_move_reason ? reasonTag(r.last_move_reason) : null, ' ', stamp(r.last_move_ms)) : h('span', { class: 'muted' }, 'not moved') },
  { name: 'Target id', sort: 'id', num: true, title: '__meta_allocator_target_id', cell: r => h('span', { class: 'mono tiny muted' }, r.id) },
];
function moveCols(o) {
  o = o || {};
  return [
    { name: 'When', cell: m => h('span', { title: new Date(m.time_ms).toISOString() }, clock(m.time_ms), h('div', { class: 'tiny muted' }, ago(m.time_ms))) },
    o.noTarget ? null : { name: 'Target', wrap: true, cell: m => h('div', {}, targetLink(m.id, m.url), h('div', { class: 'tiny muted' }, m.job)) },
    { name: 'From → to', cell: m => h('span', {}, collectorLink(m.from), h('span', { class: 'arrow' }, '→'), collectorLink(m.to)) },
    { name: 'Reason', cell: m => reasonTag(m.reason) },
    { name: 'Weight', num: true, cell: m => weightVal(m.weight, m.weight_state, '') },
    { name: 'Loads at decision', num: true, title: 'total weight of the source and destination just before the move', cell: m => m.from_load != null ? h('span', {}, val(m.from_load, 'samples'), h('span', { class: 'arrow' }, '→'), val(m.to_load, 'samples')) : h('span', { class: 'muted' }, '–') },
  ];
}

// ---------- views ----------
async function viewOverview() {
  const st = await api('status');
  const w = st.weighted, b = st.balance, cnt = st.counts;
  const weighted = !!w;
  const hero = h('div', { class: 'hero ' + st.overall },
    h('div', { class: 'ico' }, st.overall === 'ok' ? '✓' : st.overall === 'warn' ? '▲' : '✖'),
    h('div', { class: 'hmain' }, h('div', { class: 't' }, st.headline),
      h('div', { class: 'd' }, `Strategy ${st.strategy}. `, st.ready.ready ? 'Ready: collectors receive their targets.' : 'Not ready: /readyz, /scrape_configs and /jobs/<job>/targets answer 503 until the first allocation is complete.')),
    h('div', { class: 'stats' },
      h('div', {}, h('b', {}, num(cnt.collectors)), h('span', {}, 'collectors')),
      h('div', {}, h('b', {}, num(cnt.targets)), h('span', {}, 'targets')),
      h('div', { title: weighted ? 'busiest collector weight / mean weight' : 'busiest collector targets / mean targets' }, h('b', {}, (weighted ? b.max_mean_weight : b.max_mean_targets) != null ? (weighted ? b.max_mean_weight : b.max_mean_targets).toFixed(2) : '–'), h('span', {}, 'max / mean'))));
  const tiles = h('div', { class: 'tiles' },
    tile('Strategy', st.strategy || '–', weighted ? `threshold ${pct(w.config.rebalance_threshold)}` : 'weights not measured'),
    tile('Collectors', num(cnt.collectors), st.failing.length ? h('span', { class: 'hl' }, `✕ ${plural(st.failing.length, 'poll')} failing`) : (b.over.length ? h('span', { class: 'hot' }, `▲ ${b.over.length} over threshold`) : 'all within threshold')),
    tile('Jobs', num(cnt.jobs), `${full(cnt.scrape_configs)} scrape configs`),
    tile('Targets', val(cnt.targets, 'targets'), cnt.unassigned ? h('span', { class: 'hot' }, `${full(cnt.unassigned)} unassigned`) : 'all assigned'),
    weighted ? tile('Unknown weight', val(w.unknown, 'targets'), w.unknown ? 'estimated from medians; never rebalanced' : 'every target measured', w.unknown ? 'warn' : '') : tile('Weights', h('span', { class: 'nm' }, 'not measured'), 'only the weighted strategy polls them'),
    tile('Max / mean', h('span', {}, b.max_mean_targets != null ? b.max_mean_targets.toFixed(2) : '–', h('small', { class: 'muted' }, ' targets')), weighted && b.max_mean_weight != null ? `${b.max_mean_weight.toFixed(2)} by weight · ${b.max_weight_collector}` : (b.max_targets_collector || '')),
    weighted ? tile('Fair share', val(w.fair_share, 'samples'), `of ${num(w.total_weight)} total`) : null,
    weighted ? tile('Last weight poll', w.last_poll_ms ? ago(w.last_poll_ms) : 'never', w.polled ? h('span', { class: w.poll_failed ? 'hl' : '' }, `${w.poll_answered} answered · ${w.poll_failed} failed`) : 'waiting for the first poll', w.poll_failed ? 'bad' : '') : null);
  const loads = h('div', { class: 'panel' }, h('h2', {}, 'Collector load',
    h('span', { class: 'right-note' }, weighted ? 'bars: targets and total weight · dashed: fair share · ▲ above threshold' : 'bars: targets · dashed: mean')),
  loadTable(st.collectors, weighted, { extra: weighted ? [{ name: 'Weight poll', cell: c => pollBadge(c.poll, st.strategy) }] : [] }));
  const r = st.ready;
  const step = (ok, text) => h('li', { class: ok ? 'ok' : 'wait' }, h('span', { class: 'lg' }, ok ? '●' : '◆'), text);
  const readiness = h('div', { class: 'panel' }, h('h2', {}, 'Readiness', h('span', { class: 'right-note' }, r.ready ? h('span', { class: 'badge ok' }, '● ready') : h('span', { class: 'badge bad' }, '✕ not ready'))),
    h('ul', { class: 'ready-list' },
      step(r.scrape_configs_loaded, 'scrape configs loaded'),
      r.gated ? step(r.collectors_synced, 'first collector set applied') : null,
      r.gated ? step(r.targets_synced || cnt.scrape_configs === 0, 'first discovered targets allocated') : null,
      r.settled != null ? step(r.settled, 'discovery has the targets collectors already scrape (or two poll intervals passed)') : null,
      r.gated ? null : h('li', { class: 'muted' }, 'startup gate disabled')),
    r.waiting.length ? h('p', { class: 'small muted' }, 'Waiting for: ', r.waiting.join('; ')) : null);
  const settings = h('div', { class: 'panel' }, h('h2', {}, 'Strategy settings'), weighted ? h('div', { class: 'kv' },
    h('div', {}, 'allocation_strategy'), h('div', { class: 'mono' }, st.strategy),
    h('div', {}, 'weights endpoint'), h('div', { class: 'mono' }, `:${w.config.weights_port}${w.config.weights_path}`),
    h('div', {}, 'poll_interval / poll_timeout'), h('div', {}, `${dur(w.config.poll_interval_s)} / ${dur(w.config.poll_timeout_s)}`),
    h('div', {}, 'rebalance_threshold'), h('div', {}, pct(w.config.rebalance_threshold)),
    h('div', {}, 'max_moves_per_interval'), h('div', {}, w.config.max_moves_per_interval),
    h('div', {}, 'min_move_interval'), h('div', {}, dur(w.config.min_move_interval_s)),
    h('div', {}, 'weights seen'), h('div', {}, w.weights_seen ? 'yes' : h('span', { class: 'hot' }, 'not yet: placement is by target count')),
    h('div', {}, 'adopted running assignment'), h('div', {}, w.adopted ? 'yes' : 'not yet'),
    h('div', {}, 'median weight'), h('div', {}, val(w.global_median, 'samples')),
  ) : h('div', { class: 'kv' }, h('div', {}, 'allocation_strategy'), h('div', { class: 'mono' }, st.strategy || '–'), h('div', {}, 'target weights'), h('div', {}, h('span', { class: 'nm' }, 'not measured'), ' (only the weighted strategy polls collectors)')));
  const totals = st.moves.totals || {};
  const moves = h('div', { class: 'panel' }, h('h2', {}, 'Recent moves', h('a', { class: 'right-note', href: '#/moves' }, `${full(st.moves.recorded)} kept of ${full(st.moves.capacity)} · all moves →`)),
    h('div', { class: 'small muted', style: 'margin-bottom:6px' }, Object.keys(REASONS).map(k => h('span', { style: 'margin-right:12px' }, reasonTag(k), ' ', full(totals[k] || 0)))),
    table(moveCols(), st.moves.recent, { empty: 'No target has moved since the allocator started.' }));
  const groups = st.groups.all_on_one || st.groups.skewed ? h('div', { class: 'banner growing' }, '▲ ', plural(st.groups.skewed, 'same-address group'), ' unevenly spread', st.groups.all_on_one ? `, ${full(st.groups.all_on_one)} all on one collector` : '', '. ', h('a', { href: '#/groups?only=skewed' }, 'Show groups →')) : null;
  return [hero, groups, tiles, loads, h('div', { class: 'grid g2' }, readiness, settings), moves];
}

async function viewCollectors(route) {
  const q = Object.assign({ sort: 'name', order: 'asc', search: '' }, route.q);
  const [d, st] = await Promise.all([api('collectors?' + new URLSearchParams(q)), api('status')]);
  const weighted = d.strategy === 'weighted';
  const tbl = loadTable(d.collectors, weighted, {
    sortable: true, sort: d.sort, order: d.order, onsort: sorter('collectors', q, d),
    extra: [
      { name: 'Pod IP', cell: c => h('span', { class: 'mono' }, c.ip || '–') },
      { name: 'Node', sort: 'node', cell: c => c.node ? h('span', { class: 'nowrap' }, c.node) : h('span', { class: 'muted' }, '–') },
      { name: 'Weight poll', cell: c => pollBadge(c.poll, d.strategy) },
      { name: 'Last error', text: true, cell: c => c.poll && c.poll.last_error ? h('span', { class: 'hl mono tiny errcell', title: c.poll.last_error }, c.poll.last_error) : h('span', { class: 'muted' }, '–') },
      { name: 'Last seen', num: true, title: weighted ? 'last successful weight poll' : 'weights are not polled for this strategy', cell: c => c.poll ? stamp(c.poll.last_success_ms) : h('span', { class: 'muted' }, '–') },
    ],
  });
  return [h('div', { class: 'toolbar' }, searchBox('csearch', q.search, 'Search name, pod IP, node…', v => setQuery('collectors', Object.assign({}, q, { search: v }))),
    h('span', { class: 'muted' }, plural(d.total, 'collector'), weighted && d.fair_share ? ` · fair share ${num(d.fair_share)} samples` : '', st.failing.length ? '' : '')),
  h('div', { class: 'panel' }, tbl)];
}

async function viewCollector(route) {
  const name = route.arg;
  const q = Object.assign({ sort: '', order: '', offset: '0', limit: '50', search: '' }, route.q);
  const tq = Object.assign({}, q, { collector: name });
  const [d, t] = await Promise.all([api('collector?name=' + enc(name)), api('targets?' + new URLSearchParams(tq))]);
  const c = d.collector, weighted = !!d.weighted;
  const tiles = h('div', { class: 'tiles' },
    tile('Targets', val(c.targets, 'targets'), `${plural(d.jobs.length, 'job')}`),
    tile('Total weight', weighted ? val(c.weight, 'samples') : h('span', { class: 'nm' }, 'not measured'), weighted ? `fair load ${num(c.fair)}` : d.strategy),
    tile('Share', pct(c.share), weighted ? 'of total weight' : 'of all targets'),
    tile(weighted ? 'vs fair' : 'vs mean', pct(c.ratio), weighted ? balanceBadge(c) : '', c.over ? 'hot' : ''),
    tile('Weight poll', pollBadge(c.poll, d.strategy), c.poll && c.poll.last_error ? h('span', { class: 'hl' }, c.poll.last_error) : (c.poll ? `last seen ${ago(c.poll.last_success_ms)}` : ''), c.poll && c.poll.last_error ? 'bad' : ''),
    tile('Pod', h('span', { class: 'mono', style: 'font-size:14px' }, c.ip || '–'), c.node ? `node ${c.node}` : ''));
  const maxJ = Math.max(1, ...d.jobs.map(j => weighted ? j.weight : j.targets));
  const jobs = h('div', { class: 'panel' }, h('h2', {}, 'Jobs on this collector'), table([
    { name: 'Job', cell: j => jobLink(j.job) },
    { name: 'Targets', num: true, cell: j => val(j.targets, 'targets') },
    { name: 'Weight', num: true, cell: j => weighted ? barCell(val(j.weight, 'samples'), j.weight, maxJ, true) : h('td', { class: 'num' }, weightVal(null)) },
  ], d.jobs, { empty: 'No targets on this collector.' }));
  const tgt = h('div', { class: 'panel' }, h('h2', {}, 'Targets', h('span', { class: 'right-note' }, 'heaviest first')),
    h('div', { class: 'toolbar' }, searchBox('ctsearch', q.search, 'Search url, job, label, id…', v => setQuery(`collector/${enc(name)}`, Object.assign({}, q, { search: v, offset: 0 })))),
    table(TARGET_COLS({ noCollector: true }), t.targets, { sort: t.sort, order: t.order, onsort: sorter(`collector/${enc(name)}`, q, t), empty: 'No targets match.' }),
    pager(`collector/${enc(name)}`, q, t.page));
  return [tiles, jobs, tgt];
}

const MOVED = [['', 'Any time'], ['10m', 'Moved < 10 min'], ['1h', 'Moved < 1 h'], ['24h', 'Moved < 24 h'], ['any', 'Moved (logged)']];
async function viewTargets(route) {
  const q = Object.assign({ sort: '', order: '', offset: '0', limit: '50', search: '', job: '', collector: '', unknown: '', moved: '' }, route.q);
  const [d, cols, jobs] = await Promise.all([api('targets?' + new URLSearchParams(q)), api('collectors'), cachedJobs()]);
  const upd = patch => setQuery('targets', Object.assign({}, q, { offset: 0 }, patch));
  const toolbar = h('div', { class: 'toolbar' },
    searchBox('tsearch', q.search, 'Search url, job, collector, label value, id…', v => upd({ search: v })),
    select('tjob', [['', 'All jobs'], ...jobs.map(j => [j, j])], q.job, v => upd({ job: v })),
    select('tcol', [['', 'All collectors'], ...cols.collectors.map(c => [c.name, c.name])], q.collector, v => upd({ collector: v })),
    d.measured ? seg([['', 'Any weight'], ['1', '≈ Unknown weight']], q.unknown, v => upd({ unknown: v })) : null,
    select('tmoved', MOVED, q.moved, v => upd({ moved: v })),
    d.measured ? null : h('span', { class: 'muted' }, `weights not measured by ${d.strategy}`));
  return [toolbar, h('div', { class: 'panel' },
    table(TARGET_COLS({}), d.targets, { sort: d.sort, order: d.order, onsort: sorter('targets', q, d), empty: 'No targets match.' }),
    pager('targets', q, d.page))];
}
// The job list changes rarely; reuse it for half a minute.
async function cachedJobs() {
  if (keep.jobs && Date.now() - keep.jobs.at < 30000) return keep.jobs.list;
  const d = await api('jobs?sort=job&order=asc&limit=1000');
  keep.jobs = { at: Date.now(), list: d.jobs.map(j => j.job) };
  return keep.jobs.list;
}

async function viewTarget(route) {
  const d = await api('target?id=' + enc(route.arg));
  const t = d.target, weighted = !!d.weighted;
  const why = h('div', { class: 'panel' }, h('h2', {}, 'Why is this target here?'), h('ul', { class: 'why' }, d.why.map(x => h('li', {}, x))));
  const facts = h('div', { class: 'panel' }, h('h2', {}, 'Target'), h('div', { class: 'kv' },
    h('div', {}, 'address'), h('div', { class: 'mono' }, t.url),
    h('div', {}, 'job'), h('div', {}, jobLink(t.job)),
    h('div', {}, 'collector'), h('div', {}, collectorLink(t.collector)),
    weighted ? h('div', {}, 'reported by') : null, weighted ? h('div', {}, t.observed_by ? collectorLink(t.observed_by) : h('span', { class: 'muted' }, 'no collector in the last poll')) : null,
    h('div', {}, 'weight'), h('div', {}, weightVal(t.weight, t.weight_state, t.estimate_source), d.history.length ? h('span', { class: 'muted small' }, `  last polls: ${d.history.map(num).join(', ')} (max is used)`) : null),
    h('div', {}, 'last move'), h('div', {}, t.last_move_ms ? [reasonTag(t.last_move_reason || 'rebalance'), ' ', stamp(t.last_move_ms)] : h('span', { class: 'muted' }, 'not moved')),
    d.locked_until_ms ? h('div', {}, 'pinned until') : null, d.locked_until_ms ? h('div', {}, clock(d.locked_until_ms), h('span', { class: 'muted small' }, ' (min_move_interval)')) : null,
    h('div', {}, '__meta_allocator_target_id'), h('div', { class: 'mono' }, t.id)));
  const labels = h('div', { class: 'panel' }, h('h2', {}, 'Labels', h('span', { class: 'right-note' }, 'as served on /jobs/<job>/targets')), h('div', {}, d.labels.map(([k, v]) => chip(k, v))));
  const moves = h('div', { class: 'panel' }, h('h2', {}, 'Moves of this target', h('span', { class: 'right-note' }, 'from the in-memory move log')), table(moveCols({ noTarget: true }), d.moves, { empty: 'Not in the move log.' }));
  const loads = h('div', { class: 'panel' }, h('h2', {}, 'Collector loads now', h('span', { class: 'right-note' }, 'highlighted: this target’s collector')),
    loadTable(d.collectors, weighted, { rowClass: c => c.name === t.collector ? 'sel' : null }));
  return [why, h('div', { class: 'grid g2' }, facts, labels), moves, loads];
}

async function viewJobs(route) {
  const q = Object.assign({ sort: 'targets', order: 'desc', offset: '0', limit: '50', search: '' }, route.q);
  const d = await api('jobs?' + new URLSearchParams(q));
  const weighted = d.strategy === 'weighted';
  const maxT = Math.max(1, ...d.jobs.map(j => j.targets));
  const maxW = Math.max(1, ...d.jobs.map(j => j.weight || 0));
  const tbl = table([
    { name: 'Job', sort: 'job', cell: j => jobLink(j.job) },
    { name: 'Targets', sort: 'targets', num: true, cell: j => barCell(val(j.targets, 'targets'), j.targets, maxT) },
    { name: 'Weight', sort: 'weight', num: true, cell: j => weighted ? barCell(val(j.weight, 'samples'), j.weight, maxW, true) : h('td', { class: 'num' }, weightVal(null)) },
    weighted ? { name: 'Unknown', sort: 'unknown', num: true, title: 'targets with an estimated weight', cell: j => j.unknown ? est(val(j.unknown, 'targets'), true, 'weights of these targets are medians') : '0' } : null,
    { name: 'Collectors', num: true, cell: j => `${j.collectors_used} / ${d.collectors}` },
    { name: 'Busiest collector', sort: 'spread', title: 'share of the job’s targets on one collector', cell: j => j.targets ? h('span', {}, h('span', { class: j.targets > 1 && j.max_on_one === j.targets && d.collectors > 1 ? 'hot' : '' }, pct(j.max_on_one / j.targets)), ' ', h('span', { class: 'muted small' }, j.max_collector)) : h('span', { class: 'muted' }, 'no targets') },
    { name: 'Config', cell: j => j.has_config ? h('a', { href: hashFor('config', { job: j.job }) }, 'scrape config') : h('span', { class: 'muted' }, '–') },
  ], d.jobs, { sort: d.sort, order: d.order, onsort: sorter('jobs', q, d), empty: 'No jobs match.' });
  return [h('div', { class: 'toolbar' }, searchBox('jsearch', q.search, 'Search job name…', v => setQuery('jobs', Object.assign({}, q, { search: v, offset: 0 })))),
    h('div', { class: 'panel' }, tbl, pager('jobs', q, d.page))];
}

async function viewJob(route) {
  const name = route.arg;
  const q = Object.assign({ sort: '', order: '', offset: '0', limit: '25', search: '' }, route.q);
  const [d, t] = await Promise.all([api('job?name=' + enc(name)), api('targets?' + new URLSearchParams(Object.assign({}, q, { job: name })))]);
  const j = d.job, weighted = d.strategy === 'weighted';
  const tiles = h('div', { class: 'tiles' },
    tile('Targets', val(j.targets, 'targets'), `${j.collectors_used} of ${d.per_collector.length} collectors`),
    tile('Total weight', weighted ? val(j.weight, 'samples') : h('span', { class: 'nm' }, 'not measured')),
    weighted ? tile('Median weight', d.median != null ? val(d.median, 'samples') : h('span', { class: 'muted' }, 'none measured'), 'used for unmeasured targets of this job') : null,
    weighted ? tile('Unknown weight', val(j.unknown, 'targets'), '', j.unknown ? 'warn' : '') : null,
    tile('Busiest collector', j.targets ? pct(j.max_on_one / j.targets) : '–', j.max_collector));
  const maxT = Math.max(1, ...d.per_collector.map(c => c.targets));
  const maxW = Math.max(1, ...d.per_collector.map(c => c.weight || 0));
  const spread = h('div', { class: 'panel' }, h('h2', {}, 'Spread across collectors'), table([
    { name: 'Collector', cell: c => collectorLink(c.collector) },
    { name: 'Targets', num: true, cell: c => barCell(val(c.targets, 'targets'), c.targets, maxT) },
    { name: 'Weight', num: true, cell: c => weighted ? barCell(val(c.weight, 'samples'), c.weight, maxW, true) : h('td', { class: 'num' }, weightVal(null)) },
  ], d.per_collector, { rowClass: c => c.targets ? null : 'muted' }));
  const cfg = h('div', { class: 'panel' }, h('h2', {}, 'Scrape config', h('span', { class: 'right-note' }, 'secrets redacted')),
    d.config_yaml ? h('pre', { class: 'yaml' }, d.config_yaml) : h('div', { class: 'empty' }, 'No scrape config for this job.'));
  const tgt = h('div', { class: 'panel' }, h('h2', {}, 'Targets'),
    h('div', { class: 'toolbar' }, searchBox('jtsearch', q.search, 'Search url, label, id…', v => setQuery(`job/${enc(name)}`, Object.assign({}, q, { search: v, offset: 0 })))),
    table(TARGET_COLS({ noJob: true }), t.targets, { sort: t.sort, order: t.order, onsort: sorter(`job/${enc(name)}`, q, t), empty: 'No targets match.' }),
    pager(`job/${enc(name)}`, q, t.page));
  return [tiles, h('div', { class: 'grid g2' }, spread, cfg), tgt];
}

async function viewGroups(route) {
  const q = Object.assign({ sort: 'skew', order: 'desc', offset: '0', limit: '50', search: '', only: '' }, route.q);
  const d = await api('groups?' + new URLSearchParams(q));
  const upd = patch => setQuery('groups', Object.assign({}, q, { offset: 0 }, patch));
  const tbl = table([
    { name: 'Address', sort: 'address', wrap: true, cell: g => h('div', {}, h('a', { href: hashFor('targets', { search: g.address }) }, g.address), h('div', { class: 'tiny muted' }, g.jobs.join(', '))) },
    { name: 'Targets', sort: 'targets', num: true, cell: g => val(g.targets, 'targets') },
    { name: 'Spread', title: 'targets of this address per collector', cell: g => h('div', { class: 'spreadcell' }, g.collectors.map(c => h('a', { class: 'chip', href: `#/collector/${enc(c.name)}` }, c.n === g.max_on_one && g.skewed ? h('b', {}, `${c.name} × ${c.n}`) : `${c.name} × ${c.n}`))) },
    { name: 'Busiest / ideal', sort: 'skew', num: true, title: 'most targets of this address on one collector, against an even spread', cell: g => h('span', { class: g.skewed ? 'hot' : '' }, `${g.max_on_one} / ${g.ideal_max}`) },
    { name: 'Weight', sort: 'weight', num: true, cell: g => weightVal(g.weight, g.weight == null ? 'not_measured' : 'measured') },
    { name: 'State', cell: g => g.all_on_one ? h('span', { class: 'badge warn' }, '▲ all on one collector') : g.skewed ? h('span', { class: 'badge warn' }, '▲ uneven')
      : g.max_on_one > g.ideal_max ? h('span', { class: 'badge', title: 'groups under 3 targets are not flagged' }, '○ small, together') : h('span', { class: 'badge ok' }, '● spread') },
  ], d.groups, { id: 'groups', sort: d.sort, order: d.order, onsort: sorter('groups', q, d), empty: q.only ? 'No group matches: every same-address group is evenly spread.' : 'No two targets share an address.' });
  return [h('div', { class: 'toolbar' }, searchBox('gsearch', q.search, 'Search host:port or job…', v => upd({ search: v })),
    seg([['', 'All', d.page.total], ['skewed', '▲ Uneven', d.skewed], ['all_on_one', '▲ All on one', d.all_on_one]], q.only, v => upd({ only: v })),
    h('span', { class: 'muted' }, 'targets that share one host:port, e.g. shards of one exporter')),
  h('div', { class: 'panel' }, tbl, pager('groups', q, d.page))];
}

async function viewMoves(route) {
  const q = Object.assign({ offset: '0', limit: '50', search: '', reason: '', collector: '' }, route.q);
  const [d, cols] = await Promise.all([api('moves?' + new URLSearchParams(q)), api('collectors')]);
  const upd = patch => setQuery('moves', Object.assign({}, q, { offset: 0 }, patch));
  const t = d.totals || {};
  const tiles = h('div', { class: 'tiles' }, Object.keys(REASONS).map(k => tile(REASONS[k], num(t[k] || 0), REASON_HELP[k])));
  return [tiles, h('div', { class: 'toolbar' },
    searchBox('msearch', q.search, 'Search url, job, id…', v => upd({ search: v })),
    seg([['', 'All reasons'], ...Object.entries(REASONS)], q.reason, v => upd({ reason: v })),
    select('mcol', [['', 'Any collector'], ...cols.collectors.map(c => [c.name, c.name])], q.collector, v => upd({ collector: v })),
    h('span', { class: 'muted' }, `newest first · the last ${full(d.capacity)} moves are kept in memory; totals count since start`)),
  h('div', { class: 'panel' }, table(moveCols(), d.moves, { empty: 'No moves recorded.' }), pager('moves', q, d.page))];
}

async function viewConfig(route) {
  const job = route.q.job || '';
  const d = await api('scrape_configs' + (job ? '?job=' + enc(job) : ''));
  const picker = select('cfgjob', [['', `All jobs (${d.jobs.length})`], ...d.jobs.map(j => [j, j])], job, v => setQuery('config', { job: v }));
  const cfg = h('div', { class: 'panel' }, h('h2', {}, 'Scrape configs', h('span', { class: 'right-note' }, 'as served on /scrape_configs, with every secret redacted')),
    h('div', { class: 'toolbar' }, picker, job ? h('a', { href: `#/job/${enc(job)}` }, `job ${job} →`) : null),
    h('pre', { class: 'yaml' }, d.yaml || '# no scrape configs loaded yet'));
  const ep = (p, what) => [h('div', { class: 'mono' }, p), h('div', {}, what)];
  const apiPanel = h('div', { class: 'panel' }, h('h2', {}, 'REST API', h('span', { class: 'right-note' }, 'read-only JSON behind this UI')), h('div', { class: 'kv' },
    ep('/api/v1/debug/status', 'strategy, readiness, counts, collector loads, recent moves'),
    ep('/api/v1/debug/collectors', 'collector table; ?sort=&order=&search='),
    ep('/api/v1/debug/collector?name=', 'one collector and its jobs'),
    ep('/api/v1/debug/targets', 'paged targets; ?offset=&limit=&sort=&order=&job=&collector=&search=&unknown=1&moved=1h'),
    ep('/api/v1/debug/target?id=', 'one target, its moves and the decision inputs'),
    ep('/api/v1/debug/jobs', 'paged jobs; /job?name= for one'),
    ep('/api/v1/debug/groups', 'same-address groups; ?only=skewed|all_on_one'),
    ep('/api/v1/debug/moves', 'move log, newest first; ?reason=&collector=&search='),
    ep('/api/v1/debug/scrape_configs', 'redacted scrape configs as YAML; ?job='),
    ep('/scrape_configs, /jobs, /jobs/<job>/targets', 'collector endpoints, unchanged'),
    ep('/readyz, /livez, /metrics', 'probes and metrics, unchanged')));
  return [cfg, apiPanel];
}

async function viewNotFound() { return [h('div', { class: 'empty' }, 'No such page. ', h('a', { href: '#/overview' }, 'Back to the overview'))]; }

const VIEWS = { overview: viewOverview, collectors: viewCollectors, collector: viewCollector, targets: viewTargets, target: viewTarget, jobs: viewJobs, job: viewJob, groups: viewGroups, moves: viewMoves, config: viewConfig };
const TITLES = { overview: 'Overview', collectors: 'Collectors', targets: 'Targets', jobs: 'Jobs', groups: 'Same-address groups', moves: 'Moves', config: 'Scrape configs' };
// Detail pages highlight their parent in the nav.
const NAV_PARENT = { collector: 'collectors', target: 'targets', job: 'jobs' };

async function render() {
  const seq = ++renderSeq;
  const route = parseHash();
  const view = VIEWS[route.tab] || viewNotFound;
  const known = !!VIEWS[route.tab];
  const active = NAV_PARENT[route.tab] || route.tab;
  document.querySelectorAll('#nav a').forEach(a => a.classList.toggle('active', known && a.dataset.tab === active));
  const title = document.getElementById('title');
  if (NAV_PARENT[route.tab]) title.replaceChildren(h('a', { href: '#/' + active }, TITLES[active]), ' / ', route.arg);
  else title.textContent = known ? TITLES[active] : 'Not found';
  document.title = `${title.textContent} · target allocator debugger`;
  refreshPill();
  let nodes;
  try { nodes = await view(route); } catch (e) { nodes = [errBox(e)]; }
  // A newer navigation or refresh won; drop this result.
  if (seq !== renderSeq) return;
  const focus = focusState(), scroll = window.scrollY;
  $main.replaceChildren(...nodes.flat().filter(Boolean));
  restoreFocus(focus);
  window.scrollTo(0, scroll);
  document.getElementById('updated').textContent = 'updated ' + new Date().toLocaleTimeString();
  keep.renderedAt = Date.now();
}

async function refreshPill() {
  try {
    const st = await api('status');
    const pill = document.getElementById('pill');
    pill.className = 'pill ' + st.overall;
    pill.title = st.headline;
    document.getElementById('pill-text').textContent = st.overall === 'ok' ? `Ready · ${plural(st.counts.targets, 'target')}` : st.headline;
    const g = document.getElementById('nav-groups');
    g.textContent = st.groups.all_on_one || '';
    g.title = st.groups.all_on_one ? 'same-address groups all on one collector' : '';
    document.getElementById('ident').replaceChildren(
      h('span', { class: 'idb role', title: 'allocation_strategy' }, st.strategy || 'unknown'),
      h('span', { class: 'idb' }, plural(st.counts.collectors, 'collector')),
      h('span', { class: 'idb', title: 'readiness gate' }, st.ready.ready ? 'ready' : '✕ not ready'));
  } catch (_) {
    document.getElementById('pill').className = 'pill error';
    document.getElementById('pill-text').textContent = 'allocator unreachable';
  }
}

function schedule() {
  clearInterval(timer);
  if (!document.getElementById('auto').checked) return;
  const sec = +document.getElementById('interval').value;
  timer = setInterval(() => {
    // Hidden tabs cost nothing; visibilitychange catches up.
    if (document.hidden) return;
    const a = document.activeElement;
    // Do not yank text out from under someone typing or picking from a list.
    if (a && (a.tagName === 'INPUT' && a.type !== 'checkbox' || a.tagName === 'SELECT')) return;
    render();
  }, sec * 1000);
}
document.addEventListener('visibilitychange', () => { if (!document.hidden && document.getElementById('auto').checked) render(); });
window.addEventListener('hashchange', () => { window.scrollTo(0, 0); render(); });
document.getElementById('auto').addEventListener('change', schedule);
document.getElementById('interval').addEventListener('change', schedule);
document.getElementById('refresh').addEventListener('click', render);
schedule();
render();
