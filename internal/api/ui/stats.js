'use strict';
// Home page statistics: stat tiles and daily column charts, drawn with plain
// page elements. The node counts numbers only (answers, tokens, bytes), never
// content. Days are UTC days, as the node counts them.

const STAT_DAYS = 14;

function compact(n) {
  if (n < 10000) return count(Math.round(n));
  const u = [[1e9, 'B'], [1e6, 'M'], [1e3, 'K']].find(x => n >= x[0]);
  const v = n / u[0];
  return (v >= 100 ? v.toFixed(0) : v.toFixed(1).replace(/\.0$/, '')) + u[1];
}
function bytesOrZero(n) { return n ? bytes(n) : '0 B'; }
function dayLabel(day) {
  return new Date(day + 'T00:00:00Z').toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' });
}

// lastDays returns the last STAT_DAYS UTC days, oldest first, with the node's counters.
function lastDays(s) {
  const daily = s.daily || {}, out = [], now = Date.now();
  for (let i = STAT_DAYS - 1; i >= 0; i--) {
    const day = new Date(now - i * 86400000).toISOString().slice(0, 10);
    out.push({ day, c: daily[day] || {} });
  }
  return out;
}

// niceScale picks a round axis top and four equal steps for values up to max.
function niceScale(max, whole) {
  if (max <= 0) return { top: 4, step: 1 };
  const pow = Math.pow(10, Math.floor(Math.log10(max / 4)));
  let step = [1, 2, 2.5, 5, 10].map(m => m * pow).find(st => st * 4 >= max);
  if (whole && step < 1) step = 1;
  if (whole && step === 2.5) step = 5;
  return { top: step * 4, step };
}

// dayChart draws stacked columns, one per day.
//   series: [{ label, cls, get(counters) }]   unit: 'tokens' or 'bytes'
function dayChart(o) {
  const days = o.days.map(d => ({ day: d.day, vals: o.series.map(sr => sr.get(d.c) || 0) }));
  const sums = days.map(d => d.vals.reduce((a, b) => a + b, 0));
  const max = Math.max(0, ...sums);
  const isBytes = o.unit === 'bytes';
  const full = v => isBytes ? bytesOrZero(v) : count(v);

  const head = h('div', { class: 'chart-head' }, h('h3', {}, o.title), h('p', { class: 'small muted' }, o.sub));
  if (!max) return h('div', { class: 'chart' }, head, h('p', { class: 'chart-empty muted' }, o.empty));

  // Axis: bytes are scaled in the unit that fits the largest day.
  let unit = 1, unitName = '';
  if (isBytes) { const u = ['B', 'KB', 'MB', 'GB', 'TB']; let i = 0; while (max / unit >= 1024 && i < u.length - 1) { unit *= 1024; i++; } unitName = ' ' + u[i]; }
  const sc = niceScale(max / unit, !isBytes || unit === 1);
  const top = sc.top * unit;
  const tick = v => !v ? '0' : isBytes ? String(+(v).toFixed(2)) + unitName : (sc.top >= 10000 ? compact(v) : count(v));

  const yaxis = h('div', { class: 'yaxis', 'aria-hidden': 'true' });
  // The labels are placed by position, so the axis is given the width of the longest one.
  yaxis.style.width = Math.max(...[0, 1, 2, 3, 4].map(i => tick(sc.step * i).length)) * 7.2 + 2 + 'px';
  const plot = h('div', { class: 'plot' });
  for (let i = 0; i <= 4; i++) {
    const pct = (i / 4) * 100;
    const lab = h('span', {}, tick(sc.step * i)); lab.style.bottom = pct + '%'; yaxis.append(lab);
    const line = h('i', { class: 'gridline' + (i === 0 ? ' base' : '') }); line.style.bottom = pct + '%'; plot.append(line);
  }

  const tip = h('div', { class: 'tip', role: 'status' });
  const show = (i, col) => {
    const d = days[i];
    tip.replaceChildren(h('div', { class: 'tip-day' }, dayLabel(d.day)),
      ...o.series.map((sr, n) => h('div', { class: 'tip-row' }, h('i', { class: 'key ' + sr.cls }), h('b', {}, full(d.vals[n])), h('span', {}, sr.label))));
    if (o.series.length > 1) tip.append(h('div', { class: 'tip-row total' }, h('i', { class: 'key' }), h('b', {}, full(sums[i])), h('span', {}, 'in all')));
    const mid = ((i + 0.5) / days.length) * 100;
    tip.style.left = i < days.length / 2 ? 'calc(' + mid + '% + 14px)' : 'auto';
    tip.style.right = i < days.length / 2 ? 'auto' : 'calc(' + (100 - mid) + '% + 14px)';
    tip.classList.add('on');
    for (const c of cols.children) c.classList.toggle('hot', c === col);
  };
  const hide = () => { tip.classList.remove('on'); for (const c of cols.children) c.classList.remove('hot'); };

  const cols = h('div', { class: 'cols' });
  days.forEach((d, i) => {
    const stack = h('div', { class: 'stack' });
    let last = null;
    d.vals.forEach((v, n) => {
      if (!v) return;
      const seg = h('i', { class: 'seg ' + o.series[n].cls });
      seg.style.height = (v / top) * 100 + '%';
      stack.append(seg); last = seg;
    });
    if (last) last.classList.add('cap');
    const said = dayLabel(d.day) + ': ' + (sums[i] ? o.series.map((sr, n) => sr.label + ' ' + full(d.vals[n])).join(', ') : 'nothing');
    const col = h('div', { class: 'col', tabindex: '0', role: 'img', 'aria-label': said }, stack);
    col.addEventListener('pointerenter', () => show(i, col));
    col.addEventListener('focus', () => show(i, col));
    col.addEventListener('blur', hide);
    cols.append(col);
  });
  plot.addEventListener('pointerleave', hide);
  plot.append(cols, tip);

  const xaxis = h('div', { class: 'xaxis', 'aria-hidden': 'true' });
  [0, Math.floor(days.length / 2), days.length - 1].forEach((i, n) => {
    const lab = h('span', { class: n === 0 ? 'first' : n === 2 ? 'last' : '' }, n === 2 ? 'Today' : dayLabel(days[i].day));
    if (n === 1) lab.style.left = ((i + 0.5) / days.length) * 100 + '%';
    xaxis.append(lab);
  });

  const legend = o.series.length > 1 ? h('div', { class: 'chart-legend' }, o.series.map(sr => h('span', {}, h('i', { class: 'sw ' + sr.cls }), sr.label))) : null;
  const rows = days.map((d, i) => ({ d, i })).filter(x => sums[x.i]).reverse();
  const table = h('details', { class: 'nums' }, h('summary', {}, 'Show the numbers'),
    h('div', { class: 'tablewrap' }, h('table', {},
      h('thead', {}, h('tr', {}, h('th', {}, 'Day (UTC)'), o.series.map(sr => h('th', { class: 'num' }, sr.label)))),
      h('tbody', {}, rows.map(x => h('tr', {}, h('td', {}, dayLabel(x.d.day)), x.d.vals.map(v => h('td', { class: 'num' }, full(v)))))))),
    h('p', { class: 'small muted' }, 'Days without activity are left out.'));

  return h('div', { class: 'chart' }, head, legend,
    h('div', { class: 'plotwrap' }, yaxis, plot, h('span', {}), xaxis), table);
}

function statTile(ic, label, value, sub) {
  return h('div', { class: 'tile' },
    h('div', { class: 'tile-label' }, h('span', { class: 'tile-ic' }, icon(ic)), label),
    h('div', { class: 'tile-value' }, value),
    h('div', { class: 'small muted' }, sub));
}

// statScope is the group the Activity panel is limited to, or null for all.
function statScope() { return state.statScope === 'all' ? null : groupById(state.statScope); }

function viewStats(s) {
  const scope = statScope();
  const src = scope || s;
  const t = src.totals || {};
  const g = k => t[k] || 0;
  const pick = h('select', { class: 'scope', 'aria-label': 'Show activity for', onchange: e => { state.statScope = e.target.value; render(true); } },
    h('option', { value: 'all' }, 'All groups and this computer'), groups().map(x => h('option', { value: x.group_id }, groupLabel(x))));
  pick.value = scope ? scope.group_id : 'all';
  const tok = (a, b) => (g(a) || g(b)) ? compact(g(a)) + ' tokens read, ' + compact(g(b)) + ' written' : 'No tokens counted yet';
  const kept = localModels().filter(m => m.seeding);
  const keptSize = kept.reduce((a, m) => a + (m.size_bytes || 0), 0);
  const days = lastDays(src);
  const series = [
    { label: 'For members', cls: 's1', get: c => (c.served_in || 0) + (c.served_out || 0) },
    { label: 'From members', cls: 's2', get: c => (c.used_in || 0) + (c.used_out || 0) },
  ];
  if (!scope) series.push({ label: 'Your own, here', cls: 's3', get: c => (c.local_in || 0) + (c.local_out || 0) });
  return h('section', { class: 'panel stats' },
    h('header', {}, h('h2', {}, 'Activity'), groups().length ? pick : null,
      h('span', { class: 'small muted' }, scope ? 'Totals since you were in this group' : 'Totals since this computer started counting')),
    h('div', { class: 'tiles' },
      statTile('give', 'Answers for members', count(g('served_requests')), tok('served_in', 'served_out')),
      statTile('take', 'Answers from members', count(g('used_requests')), tok('used_in', 'used_out')),
      scope ? statTile('chip', 'Running for this group now', count(scope.active), scope.limits.max_concurrent > 0 ? 'At most ' + scope.limits.max_concurrent + ' at once for the whole group.' : 'No limit of its own for the whole group.')
        : statTile('chip', 'Your own answers here', count(g('local_requests')), tok('local_in', 'local_out')),
      statTile('swap', 'Model data sent', bytesOrZero(g('sent_bytes')),
        'Received ' + bytesOrZero(g('recv_bytes')) + '. ' + (kept.length ? 'Sharing ' + kept.length + (kept.length === 1 ? ' model' : ' models') + ' now, ' + bytesOrZero(keptSize) + '.' : 'No model is shared from this computer now.'))),
    h('div', { class: 'charts' },
      dayChart({
        title: 'Tokens per day', sub: 'Last ' + STAT_DAYS + ' days. Tokens read and written, added together.', unit: 'tokens', days,
        empty: 'No answers in the last ' + STAT_DAYS + ' days. Send a message in Chat to see the first column.',
        series,
      }),
      dayChart({
        title: 'Model data per day', sub: 'Last ' + STAT_DAYS + ' days. Model files moved between this computer and members.', unit: 'bytes', days,
        empty: 'No model data moved in the last ' + STAT_DAYS + ' days.',
        series: [
          { label: 'Sent to members', cls: 's1', get: c => c.sent_bytes || 0 },
          { label: 'Received from members', cls: 's2', get: c => c.recv_bytes || 0 },
        ],
      })),
    h('p', { class: 'small muted stats-foot' }, 'Only numbers are counted, never what was written. Days are UTC days. Token numbers for answers from members are what the answering computer reported.'));
}
