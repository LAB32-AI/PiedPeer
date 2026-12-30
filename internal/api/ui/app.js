'use strict';
// The node's control page. Everything a peer can influence (names, model
// names, model output, error text) is written with textContent, never as HTML.

const SVGNS = 'http://www.w3.org/2000/svg';
// Icons are drawn in icons.js.
// Chat talks to a model. Messages talks to the people in the group.
// The group pages are in groups.js.
const VIEWS = [['home', 'Home'], ['models', 'Models'], ['group', 'Group'], ['chat', 'Chat'], ['messages', 'Messages']];

const state = {
  cfg: { name: 'node', version: '', header_prefix: '' },
  token: '',
  status: null,
  models: [],
  invites: [],
  view: 'home',
  group: '',     // the group the switcher shows (groups.js)
  menu: '',      // which group switcher is open: '', 'rail' or 'top'
  statScope: 'all',
  draft: {},     // form values, kept across redraws
  pulls: {},     // model id -> {done, total, sources, error}
  busy: {},      // action key -> true
  chat: { el: null },   // the chat page keeps its own state in chat.js
  chatAnswered: false,
  timer: null,
};

// ---------- small helpers ----------

function h(tag, props, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) {
    if (v === false || v == null) continue;
    if (k === 'class') el.className = v;
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else if (k === 'value') el.value = v;
    else if (k === 'checked') el.checked = !!v;
    else if (k === 'disabled') el.disabled = !!v;
    else el.setAttribute(k, v === true ? '' : v);
  }
  add(el, kids);
  return el;
}
function add(el, kids) {
  for (const k of kids.flat(Infinity)) {
    if (k === false || k == null || k === '') continue;
    el.append(k instanceof Node ? k : document.createTextNode(String(k)));
  }
}
function svg(tag, attrs, ...kids) {
  const el = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs || {})) if (v != null) el.setAttribute(k, v);
  add(el, kids);
  return el;
}
function icon(name) {
  return svg('svg', { class: 'ic', viewBox: '0 0 24 24', 'aria-hidden': 'true' }, svg('path', { d: ICONS[name] }));
}
function tail(id) { return id && id.length > 10 ? '…' + id.slice(-8) : (id || ''); }
function bytes(n) {
  if (!n) return '';
  const u = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return (n >= 100 || i === 0 ? n.toFixed(0) : n.toFixed(1)) + ' ' + u[i];
}
function count(n) { return (n || 0).toLocaleString('en-US'); }
function when(t) {
  const d = new Date(t);
  if (isNaN(d)) return '';
  return d.toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
}
function pill(text, kind) { return h('span', { class: 'pill ' + (kind || '') }, text); }

function toast(text, bad) {
  let box = document.querySelector('.toasts');
  if (!box) { box = h('div', { class: 'toasts', role: 'status', 'aria-live': 'polite' }); document.body.append(box); }
  const t = h('div', { class: 'toast' + (bad ? ' bad' : '') }, text);
  box.append(t);
  setTimeout(() => t.remove(), bad ? 8000 : 3500);
}
async function copy(text, what) {
  try { await navigator.clipboard.writeText(text); toast(what + ' copied'); }
  catch { toast('Could not copy. Select the text and copy it yourself.', true); }
}

// field binds an input to state.draft so a redraw does not lose typing.
function field(key, tag, props) {
  const el = h(tag, { id: 'f-' + key, ...props });
  if (key in state.draft) {
    if (el.type === 'checkbox') el.checked = state.draft[key]; else el.value = state.draft[key];
  } else {
    state.draft[key] = el.type === 'checkbox' ? el.checked : el.value;
  }
  const save = () => { state.draft[key] = el.type === 'checkbox' ? el.checked : el.value; };
  el.addEventListener('input', save);
  el.addEventListener('change', save);
  return el;
}
function labelled(text, control, hint) {
  return h('label', { class: 'field', for: control.id }, text, control, hint && h('span', { class: 'hint' }, hint));
}

// ---------- talking to the node ----------

function headers(json) {
  const hd = { Authorization: 'Bearer ' + state.token };
  if (json) hd['Content-Type'] = 'application/json';
  return hd;
}
async function api(method, path, body) {
  const post = method === 'POST';
  const r = await fetch(path, { method, headers: headers(post), body: post ? JSON.stringify(body || {}) : undefined });
  const j = await r.json().catch(() => null);
  if (ownRefusal(r, j)) { signedOut(); throw new Error('This page is no longer signed in.'); }
  if (!r.ok) throw new Error((j && j.error && j.error.message) || 'The node refused the request (' + r.status + ').');
  return j;
}
// ownRefusal says whether an answer is the node's own "not signed in": a
// 401 with the node's error code. An engine can answer 401 as well, and
// that must not sign this page out.
function ownRefusal(r, j) {
  return r.status === 401 && !!j && !!j.error && j.error.code === 'unauthorized';
}
// act runs one button's work: marks it busy, shows the error, refreshes.
async function act(key, fn, done) {
  if (state.busy[key]) return;
  state.busy[key] = true; render(true);
  try {
    const out = await fn();
    if (done) toast(typeof done === 'function' ? done(out) : done);
    return out;
  } catch (e) {
    toast(e.message, true);
  } finally {
    delete state.busy[key];
    await refresh(true);
  }
}

async function refresh(force) {
  if (!state.token) return;
  try {
    const [status, models] = await Promise.all([api('GET', '/admin/status'), api('GET', '/admin/models')]);
    state.status = status;
    state.models = models || [];
    const g = cur();
    if (g && g.owned) state.invites = (await api('GET', '/admin/group/invites?group=' + encodeURIComponent(g.group_id))) || [];
    else state.invites = [];
    state.offline = false;
  } catch (e) {
    if (!state.token) return;
    state.offline = true;
  }
  // Redraw only when something changed, so a button keeps its focus and a
  // list keeps its place while the page polls.
  const snap = JSON.stringify([state.status, state.models, state.invites, state.offline]);
  if (!force && snap === state.snap) return;
  state.snap = snap;
  render(force);
}

function inGroup() { return groups().length > 0; }
// memberName is the name a member has in one group. Names are chosen by
// the members themselves, per group, so a name from another group is never
// used: a peer that is not in this group's list is shown by its ID.
function memberName(id, groupId) {
  if (id === 'local') return 'this computer';
  const g = groupById(groupId);
  const mem = (g && g.members) || [];
  const m = mem.find(x => x.peer_id === id);
  if (!m || !m.name) return 'member ' + tail(id);
  return mem.filter(x => x.name === m.name).length > 1 ? m.name + ' ' + tail(id) : m.name;
}
function modelName(m) { return (m.names && m.names[0]) || tail(m.model_id); }
function localModels() { return state.models.filter(m => m.where === 'local'); }
// usable lists the models that can answer now: here, or at a member of a
// group this computer sends its requests to (one group, if given).
function usable(groupId) {
  const seen = new Set(), out = [];
  const off = new Set(groups().filter(g => g.settings.no_requests).map(g => g.group_id));
  for (const m of state.models) {
    if (!m.serving) continue;
    if (m.where !== 'local' && (off.has(m.group_id) || (groupId && m.group_id !== groupId))) continue;
    const name = (m.names && m.names[0]) || m.model_id;
    if (seen.has(name)) continue;
    seen.add(name); out.push({ name, local: m.where === 'local' });
  }
  return out;
}

// ---------- sign-in ----------

function signedOut() {
  state.token = '';
  try { sessionStorage.removeItem('session'); } catch { /* storage may be off */ }
  clearInterval(state.timer);
  renderGate();
}
function renderGate(problem) {
  const name = state.cfg.name;
  document.getElementById('app').replaceChildren(h('div', { class: 'gate' },
    h('section', { class: 'panel' }, h('div', { class: 'body' },
      h('h1', {}, 'Open this page from the program'),
      problem && h('p', { class: 'note' }, problem),
      h('p', {}, 'This page controls the node on this computer, so it only opens with a one-time link. In a terminal, run:'),
      h('div', { class: 'cmd' }, name + ' ui'),
      h('p', { class: 'muted small' }, 'The link works once and for two minutes. Restarting the node signs every page out.')))));
}
async function signIn() {
  const m = /^#c=([0-9a-f]{16,64})(?:&to=([a-z]+))?$/.exec(location.hash);
  if (m) {
    history.replaceState(null, '', location.pathname + '#' + (m[2] || 'home'));
    try {
      const r = await fetch('/ui/login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ code: m[1] }) });
      const j = await r.json();
      if (!r.ok) return renderGate(j.error.message.replace(/^./, c => c.toUpperCase()) + '.');
      state.token = j.token;
      try { sessionStorage.setItem('session', j.token); } catch { /* keep it in memory only */ }
    } catch {
      return renderGate('The node did not answer. Is it still running?');
    }
  } else {
    try { state.token = sessionStorage.getItem('session') || ''; } catch { state.token = ''; }
  }
  if (!state.token) return renderGate();
  route();
  await refresh(true);
  state.timer = setInterval(() => { if (!document.hidden) refresh(false); }, 3000);
}

// ---------- shell ----------

function theme() { return document.documentElement.getAttribute('data-theme'); }
function setTheme(t) {
  document.documentElement.setAttribute('data-theme', t);
  try { localStorage.setItem('theme', t); } catch { /* not remembered */ }
}
function railCollapsed() { return document.documentElement.getAttribute('data-rail') === 'collapsed'; }
function setRail(collapsed) {
  if (collapsed) document.documentElement.setAttribute('data-rail', 'collapsed'); else document.documentElement.removeAttribute('data-rail');
  try { localStorage.setItem('rail', collapsed ? 'collapsed' : 'open'); } catch { /* not remembered */ }
}
function route() {
  const v = location.hash.slice(1);
  state.view = VIEWS.some(x => x[0] === v) ? v : 'home';
}

function typing() {
  if (state.menu || document.querySelector('dialog[open]')) return true;
  const a = document.activeElement;
  return !!(a && /^(INPUT|TEXTAREA|SELECT)$/.test(a.tagName) && a.closest('.page') && !a.closest('.chat') && !a.closest('.msgs'));
}

function render(force) {
  if (!state.token) return;
  if (!force && typing()) return;
  // Moving the chat in the page would drop the cursor from its text box.
  if (!force && state.view === 'chat' && state.chat.el && state.chat.el.isConnected) return state.chat.el.sync();
  if (!force && state.view === 'messages' && Msgs.el && Msgs.el.isConnected && inGroup() && Msgs.group === cur().group_id) { navBadge(); return Msgs.el.sync(); }
  const s = state.status;
  const app = document.getElementById('app');
  const page = { home: viewHome, models: viewModels, group: viewGroup, chat: viewChat, messages: viewMessages }[state.view];
  document.title = VIEWS.find(x => x[0] === state.view)[1] + ' – ' + state.cfg.name;

  const dark = theme() === 'dark';
  const shell = h('div', { class: 'shell' },
    h('aside', { class: 'rail' },
      h('div', { class: 'brand' }, h('img', { src: 'icon.svg', alt: '' }), h('b', {}, state.cfg.name)),
      s && groupSwitch('rail'),
      h('nav', { class: 'nav', 'aria-label': 'Sections' }, VIEWS.map(([id, label]) =>
        h('a', { href: '#' + id, title: label, 'aria-current': state.view === id ? 'page' : null }, icon(id), h('span', {}, label),
          id === 'messages' && h('i', { class: 'nav-badge', hidden: true })))),
      h('div', { class: 'rail-foot' },
        s && h('div', { class: 'who' }, h('div', {}, s.name || 'This node'), h('div', { class: 'mono', title: s.peer_id }, tail(s.peer_id))),
        )),
    h('div', { class: 'main' },
      h('div', { class: 'top' },
        h('button', { class: 'btn quiet icon rail-toggle', title: railCollapsed() ? 'Show menu names' : 'Hide menu names', 'aria-label': railCollapsed() ? 'Show menu names' : 'Hide menu names',
          'aria-expanded': railCollapsed() ? 'false' : 'true', onclick: () => { setRail(!railCollapsed()); render(true); } }, icon(railCollapsed() ? 'expand' : 'collapse')),
        h('h1', {}, VIEWS.find(x => x[0] === state.view)[1]),
        s && (state.view === 'group' || state.view === 'messages') && h('div', { class: 'top-gsw' }, groupSwitch('top')),
        state.offline && pill('Node not answering', 'bad'),
        s && pauseSwitch(s),
        h('button', { class: 'btn quiet icon', title: dark ? 'Switch to light theme' : 'Switch to dark theme', 'aria-label': dark ? 'Switch to light theme' : 'Switch to dark theme', onclick: () => { setTheme(dark ? 'light' : 'dark'); render(true); } }, icon(dark ? 'sun' : 'moon'))),
      s ? h('div', { class: 'page' + (state.view === 'chat' || state.view === 'messages' ? ' wide' : '') }, page(s)) : h('div', { class: 'page' }, h('p', { class: 'muted' }, state.offline ? 'The node is not answering. Start it again, then open this page with “' + state.cfg.name + ' ui”.' : 'Loading…'))));

  const y = window.scrollY;
  app.replaceChildren(shell);
  window.scrollTo(0, y);
  navBadge();
}

// navBadge shows how many messages from members are unread, on the menu.
function navBadge() {
  const b = document.querySelector('.nav-badge');
  if (!b) return;
  const n = (state.status && state.status.unread_notes) || 0;
  b.hidden = !n;
  b.textContent = n > 99 ? '99+' : String(n);
  b.setAttribute('aria-label', n + ' unread');
}

function pauseSwitch(s) {
  const input = h('input', { type: 'checkbox', id: 'sharing', checked: !s.paused, onchange: e => {
    const paused = !e.target.checked;
    act('pause', () => api('POST', '/admin/pause', { paused }), paused ? 'Sharing paused' : 'Sharing on');
  } });
  return h('label', { class: 'switch', title: 'When paused, the members of every group get no new requests and no files from this computer. Your own requests still work. One group can be paused on its Group page.' },
    input, h('span', { class: 'track' }), h('span', { class: 'lbl' }, s.paused ? 'Sharing paused' : 'Sharing on'));
}

// ---------- home ----------

function viewHome(s) {
  const thisComputer = h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'This computer')),
    h('div', { class: 'body' }, h('dl', { class: 'kv' },
      h('dt', {}, 'Name'), h('dd', {}, s.name || '–'),
      h('dt', {}, 'ID'), h('dd', {}, h('span', { class: 'mono' }, s.peer_id), ' ', h('button', { class: 'btn quiet', onclick: () => copy(s.peer_id, 'ID') }, 'Copy')),
      h('dt', {}, 'API for your apps'), h('dd', { class: 'mono' }, 'http://' + s.api + '/v1'),
      h('dt', {}, 'Engine'), h('dd', {}, s.engine_kind),
      h('dt', {}, 'Version'), h('dd', {}, s.version))));
  const limit = h('p', { class: 'note' }, h('b', {}, 'Know the limit. '), 'The computer that runs a model can read the prompt and the answer. Share only with people you trust.');
  // In no group yet: the three ways to begin, not an empty dashboard.
  if (!inGroup()) return [startPanel(), limit, groupNotices(s), groupsTable(s), thisComputer];

  const mem = allOthers(), on = mem.filter(m => m.connected);
  const ready = usable();
  const gs = groups();
  const owned = gs.filter(g => g.owned);
  const here = localModels().filter(m => m.complete).length;
  const steps = [
    { done: true, title: gs.length === 1 ? 'You are in the group “' + groupLabel(gs[0]) + '”' : 'You are in ' + gs.length + ' groups' },
    { done: ready.length > 0, go: 'models', label: 'Open Models',
      title: ready.length ? ready.length + (ready.length === 1 ? ' model is' : ' models are') + ' ready to answer'
        : here ? 'Load a model so that it can answer' : 'Add a model file, or download one from a member',
      hint: ready.length ? '' : 'Without a model here you can still use the models other members have loaded.' },
    owned.length && !mem.length
      ? { done: false, title: 'Invite someone', hint: 'You get a short message to send. It works for one person, for 24 hours.', go: 'group', label: 'Invite a friend', pick: owned[0] }
      : { done: on.length > 0, go: 'group', label: 'Open Group',
          title: on.length ? 'Connected to ' + on.length + ' of ' + mem.length + (mem.length === 1 ? ' other member' : ' other members') : (mem.length ? 'Waiting for another member to come online' : 'Wait for the owner to add others') },
    owned.length ? (owned.some(g => (g.relays || []).length)
      ? { done: true, title: 'Your group has a relay' }
      : { done: false, optional: true, title: 'Add a relay if members are on other networks', go: 'group', label: 'Open Group', pick: owned[0],
          hint: 'Two computers behind different home routers usually cannot reach each other directly. On one network, or when one of them has a public address, no relay is needed.' }) : null,
    { done: state.chatAnswered, title: 'Send a test message', go: 'chat', label: 'Open Chat' },
  ].filter(Boolean);
  const relays = s.relays || [];
  return [
    h('section', { class: 'panel map' },
      h('div', { class: 'draw' }, groupMap(s)),
      h('div', { class: 'facts' },
        h('h2', {}, gs.length === 1 ? groupLabel(gs[0]) : gs.length + ' groups'),
        h('p', { class: 'muted' }, on.length + ' of ' + mem.length + (gs.length > 1 ? ' people in your groups ' : ' other ' + (mem.length === 1 ? 'member ' : 'members ')) + (mem.length === 1 ? 'is' : 'are') + ' connected to this computer right now.'),
        h('div', { class: 'legend' },
          h('span', {}, h('i', {}), 'direct'),
          h('span', {}, h('i', { class: 'relay' }), 'through a relay'),
          h('span', {}, h('i', { class: 'off' }), 'offline')),
        relays.length ? h('p', { class: 'small muted' }, relays.filter(r => r.Connected).length + ' of ' + relays.length + (relays.length === 1 ? ' relay' : ' relays') + ' connected.') : null)),

    h('section', { class: 'panel' },
      h('header', {}, h('h2', {}, 'Steps left to get going')),
      h('ol', { class: 'steps' }, steps.map(st => h('li', { class: st.done ? 'done' : (st.optional ? 'optional' : '') },
        h('div', { class: 'grow' }, h('div', { class: 'title' }, st.title), st.hint && h('div', { class: 'small muted' }, st.hint)),
        !st.done && h('a', { class: 'btn', href: '#' + st.go, onclick: () => { if (st.pick) setGroup(st.pick.group_id); } }, st.label))))),

    limit,

    groupNotices(s),
    groupsTable(s),
    viewStats(s),
    usageTable(s),
    thisComputer,
  ];
}

function groupMap(s) {
  const W = 420, H = 250, cx = W / 2, cy = H / 2;
  const root = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, role: 'img', 'aria-label': 'This computer and the group members it is connected to' });
  const mem = allOthers();
  const shown = mem.slice(0, 10);
  const rx = 150, ry = 78;
  const pts = shown.map((m, i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / Math.max(shown.length, 1) + (shown.length <= 2 ? Math.PI / 2 : 0);
    return { m, x: cx + rx * Math.cos(a), y: cy + ry * Math.sin(a) };
  });
  for (const p of pts) {
    root.append(svg('line', { x1: cx, y1: cy, x2: p.x, y2: p.y, class: !p.m.connected ? 'l-off' : p.m.relayed ? 'l-relay' : 'l-direct' }));
  }
  for (const p of pts) {
    root.append(svg('circle', { cx: p.x, cy: p.y, r: 13, class: p.m.connected ? 'n-on' : 'n-off' }));
    const below = p.y >= cy;
    const name = (p.m.name || tail(p.m.peer_id)).slice(0, 18);
    root.append(svg('text', { x: p.x, y: below ? p.y + 29 : p.y - 21, 'text-anchor': 'middle', class: 't-name' }, name));
    if (p.m.owner) root.append(svg('text', { x: p.x, y: below ? p.y + 43 : p.y - 35, 'text-anchor': 'middle', class: 't-sub' }, 'owner'));
  }
  root.append(svg('circle', { cx, cy, r: 24, class: 'n-self' }));
  root.append(svg('text', { x: cx, y: cy + 4, 'text-anchor': 'middle', class: 't-self' }, 'YOU'));
  if (!mem.length) root.append(svg('text', { x: cx, y: cy + 48, 'text-anchor': 'middle', class: 't-sub' }, inGroup() ? 'No other members yet' : 'On its own'));
  if (mem.length > shown.length) root.append(svg('text', { x: W - 10, y: H - 10, 'text-anchor': 'end', class: 't-sub' }, '+' + (mem.length - shown.length) + ' more'));
  return root;
}

function usageTable(s) {
  const scope = statScope();
  const rows = (s.usage || []).filter(u => (u.served_requests || u.used_requests) && (!scope || u.group === scope.group_id));
  if (!rows.length) return null;
  return h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'Activity by member'), h('span', { class: 'small muted' }, (scope ? groupLabel(scope) + ', all time' : 'All groups, all time'))),
    h('div', { class: 'tablewrap' }, h('table', {},
      h('thead', {}, h('tr', {}, h('th', {}, 'Member'), h('th', {}, 'Group'), h('th', { class: 'num' }, 'Requests you served'), h('th', { class: 'num' }, 'Tokens you served'), h('th', { class: 'num' }, 'Requests you sent'), h('th', { class: 'num' }, 'Tokens you used'))),
      h('tbody', {}, rows.map(u => h('tr', {}, h('td', {}, memberName(u.peer_id, u.group)), h('td', {}, groupNameOf(u.group)),
        h('td', { class: 'num' }, count(u.served_requests)), h('td', { class: 'num' }, count(u.served_tokens)),
        h('td', { class: 'num' }, count(u.used_requests)), h('td', { class: 'num' }, count(u.used_tokens))))))));
}

// ---------- models ----------

function modelFacts(m) {
  return [bytes(m.size_bytes), m.architecture, m.quantization, m.context ? count(m.context) + ' context' : ''].filter(Boolean).join(', ');
}

function viewModels() {
  const local = localModels();
  const localIds = new Set(local.map(m => m.model_id));
  // Group what members offer by model, so one model is one row.
  const remote = new Map();
  for (const m of state.models) {
    if (m.where === 'local') continue;
    const g = remote.get(m.model_id) || { m, holders: [], serving: false, complete: false };
    const who = (m.where_name || 'member ' + tail(m.where)) + (groups().length > 1 ? ' in ' + groupNameOf(m.group_id) : '');
    if (!g.holders.includes(who)) g.holders.push(who);
    // In a large group this computer is connected to a few members; what
    // it knows of the others it has from them, until it asks those members.
    g.heard = (g.heard || 0) + (m.heard ? 1 : 0);
    g.serving = g.serving || m.serving; g.complete = g.complete || m.complete;
    remote.set(m.model_id, g);
  }

  return [
    h('section', { class: 'panel' },
      h('header', {}, h('h2', {}, 'On this computer'), h('button', { class: 'btn primary', onclick: openImport }, 'Add a model file')),
      h('div', { class: 'rows' }, local.length ? local.map(localRow) : h('div', { class: 'empty' },
        'No models here yet. Add a GGUF file from your disk, or download one from a group member below.'))),

    h('section', { class: 'panel' },
      h('header', {}, h('h2', {}, 'From group members')),
      h('div', { class: 'rows' }, remote.size ? [...remote.values()].map(g => remoteRow(g, localIds.has(g.m.model_id))) : h('div', { class: 'empty' },
        inGroup() ? 'No connected member offers a model right now.' : 'Join or create a group to see what its members offer.'))),

    h('p', { class: 'note info' }, h('b', {}, 'Who can use and download. '), 'A group gets only the models you share with it. Choose them on the Group page, for each group. The Sharing switch at the top stops everything at once.'),
  ];
}

// sharedWith says which groups may use a model on this computer.
function sharedWith(m) {
  const names = groups().filter(g => (g.models || []).some(x => x.model_id === m.model_id && (x.use || x.download))).map(groupLabel);
  return names.length ? 'Shared with ' + names.join(', ') : 'Not shared with any group';
}

function localRow(m) {
  const pull = state.pulls[m.model_id];
  let badge;
  if (!m.complete) badge = pill(pull && !pull.error ? 'Downloading' : 'Incomplete', 'warn');
  else if (m.serving) badge = pill('Ready', 'ok');
  else if (m.state && m.state !== 'ready') badge = pill(m.state.replace(/^./, c => c.toUpperCase()), 'warn');
  else if (m.refused) badge = pill('Stopped', 'bad');
  else badge = pill('On disk');
  const key = 'serve:' + m.model_id;
  const loaded = !!m.state;
  return h('div', { class: 'row' },
    h('div', { class: 'grow' },
      h('div', { class: 'title' }, modelName(m)),
      h('div', { class: 'small muted' }, modelFacts(m)),
      m.complete && inGroup() ? h('div', { class: 'small muted' }, sharedWith(m)) : null,
      m.serving && m.tokens_per_second ? h('div', { class: 'small muted' }, m.tokens_per_second.toFixed(0) + ' tokens per second measured') : null,
      m.refused && !m.state ? h('div', { class: 'small', role: 'alert' }, 'Switched off by this node: ' + m.refused) : null,
      pull && progress(pull)),
    badge,
    h('div', { class: 'acts' },
      !m.complete && !(pull && !pull.error && !pull.finished) && h('button', { class: 'btn', onclick: () => startPull(m.model_id) }, 'Continue download'),
      m.complete && (loaded
        ? h('button', { class: 'btn', disabled: state.busy[key], onclick: () => act(key, () => api('POST', '/admin/models/serve', { model: m.model_id, serve: false }), 'Model unloaded') }, 'Unload')
        : h('button', { class: 'btn primary', disabled: state.busy[key], onclick: () => act(key, () => api('POST', '/admin/models/serve', { model: m.model_id, serve: true }), 'Loading the model') }, state.busy[key] ? 'Loading…' : 'Load'))));
}

function remoteRow(g, have) {
  const m = g.m;
  const pull = state.pulls[m.model_id];
  const active = pull && !pull.error && !pull.finished;
  return h('div', { class: 'row' },
    h('div', { class: 'grow' },
      h('div', { class: 'title' }, modelName(m)),
      h('div', { class: 'small muted' }, modelFacts(m)),
      h('div', { class: 'small muted' }, 'From ' + g.holders.slice(0, 5).join(', ') +
        (g.holders.length > 5 ? ' and ' + (g.holders.length - 5) + ' more' : '') +
        (g.heard ? ' (' + (g.heard === g.holders.length ? 'as' : g.heard + ' of them as') + ' other members say; not confirmed yet)' : '')),
      pull && !have && progress(pull)),
    g.serving ? pill('Ready to use', 'ok') : pill('Not loaded'),
    h('div', { class: 'acts' },
      g.serving && h('a', { class: 'btn', href: '#chat', onclick: () => { state.draft.chatModel = (m.names && m.names[0]) || m.model_id; } }, 'Chat with it'),
      have ? pill('Also on this computer', 'plain')
        : g.complete && h('button', { class: 'btn', disabled: active, onclick: () => startPull(m.model_id, m.names && m.names[0]) }, active ? 'Downloading…' : 'Download a copy')));
}

function progress(p) {
  if (p.error) return h('div', { class: 'small', role: 'alert' }, h('span', { class: 'pill bad' }, 'Download stopped'), ' ', p.error);
  const pct = p.total ? Math.min(100, (p.done / p.total) * 100) : 0;
  const fill = h('i', {});
  fill.style.width = pct.toFixed(1) + '%';
  return h('div', { class: 'acts' },
    h('div', { class: 'bar', role: 'progressbar', 'aria-valuemin': '0', 'aria-valuemax': '100', 'aria-valuenow': pct.toFixed(0) }, fill),
    h('span', { class: 'small muted' }, p.finished ? 'Downloaded and checked' : (p.total ? bytes(p.done) + ' of ' + bytes(p.total) + pullFrom(p) : 'Starting…')));
}

// pullFrom says how many members a download is taking pieces from, and
// whether a relay is in the way, because that is slower and uses the
// relay operator's bandwidth.
function pullFrom(p) {
  if (!p.sources) return ', waiting for a member who has it';
  let s = ', from ' + p.sources + (p.sources === 1 ? ' member' : ' members');
  if (p.relayed) s += p.relayed === p.sources ? ', through a relay (slower)' : ', ' + p.relayed + ' of them through a relay';
  return s;
}

async function startPull(id, name) {
  const cur = state.pulls[id];
  if (cur && !cur.error && !cur.finished) return;
  state.pulls[id] = { done: 0, total: 0 };
  render(true);
  try {
    const r = await fetch('/admin/models/pull', { method: 'POST', headers: headers(true), body: JSON.stringify({ model: id }) });
    if (!r.ok) {
      const j = await r.json().catch(() => null);
      if (ownRefusal(r, j)) { signedOut(); return; }
      throw new Error((j && j.error && j.error.message) || 'The download could not start.');
    }
    const rd = r.body.getReader(), dec = new TextDecoder();
    let buf = '';
    for (;;) {
      const { value, done } = await rd.read();
      if (done) break;
      buf += dec.decode(value, { stream: true });
      let i;
      while ((i = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, i).trim(); buf = buf.slice(i + 1);
        if (!line) continue;
        const p = JSON.parse(line);
        state.pulls[id] = { done: p.done_bytes, total: p.total_bytes, sources: p.sources, relayed: p.relayed, error: p.error, finished: p.done };
        render(false);
      }
    }
    const end = state.pulls[id];
    if (!end.error && !end.finished) end.error = 'The connection to the node closed before the download finished.';
    if (end.finished) {
      // Download by ID so the file is exactly the one on this row, then give
      // it the name the row showed. If that name is taken here, it stays unnamed.
      if (name) await api('POST', '/admin/models/alias', { alias: name, model: id }).catch(() => {});
      toast('Model downloaded and checked');
    }
  } catch (e) {
    state.pulls[id] = { error: e.message };
  }
  refresh(true);
}

// The import dialog: pick a .gguf file from this computer's disk.
function openImport() {
  let cur = null, picked = '';
  const list = h('div', { class: 'files' });
  const path = h('div', { class: 'path' });
  const alias = h('input', { type: 'text', id: 'imp-alias', placeholder: 'for example: mymodel', maxlength: '64', autocomplete: 'off' });
  const serve = h('input', { type: 'checkbox', id: 'imp-serve', checked: true });
  const go = h('button', { class: 'btn primary', disabled: true }, 'Add this model');
  const up = h('button', { class: 'btn icon', title: 'Go to the folder above', 'aria-label': 'Go to the folder above' }, icon('up'));
  const dlg = h('dialog', { 'aria-labelledby': 'imp-title' }, h('div', { class: 'dlg' },
    h('h2', { id: 'imp-title' }, 'Add a model file'),
    h('p', { class: 'muted small' }, 'Pick a GGUF file. The node reads it once to fingerprint it, which takes a while for large files. The file stays where it is.'),
    h('div', { class: 'pathrow' }, up, path),
    list,
    labelled('Short name', alias, 'What you and your group will call it.'),
    h('label', { class: 'check' }, serve, 'Load it now so it can answer'),
    h('div', { class: 'dlg-foot' },
      h('button', { class: 'btn', onclick: () => dlg.close() }, 'Cancel'), go)));

  async function open(dir) {
    try {
      cur = await api('GET', '/admin/files' + (dir ? '?dir=' + encodeURIComponent(dir) : ''));
    } catch (e) { toast(e.message, true); return; }
    picked = ''; go.disabled = true;
    path.textContent = cur.dir;
    up.disabled = !cur.parent;
    const join = name => cur.dir.endsWith(cur.sep) ? cur.dir + name : cur.dir + cur.sep + name;
    list.replaceChildren(...(cur.entries.length ? cur.entries.map(e => {
      const b = h('button', { type: 'button' }, icon(e.dir ? 'folder' : 'file'), h('span', { class: 'grow' }, e.name), !e.dir && h('span', { class: 'small muted' }, bytes(e.size)));
      b.addEventListener('click', () => {
        if (e.dir) return open(join(e.name));
        picked = join(e.name); go.disabled = false;
        list.querySelectorAll('.sel').forEach(x => x.classList.remove('sel'));
        b.classList.add('sel');
        if (!alias.value) alias.value = e.name.replace(/\.gguf$/i, '').toLowerCase().replace(/[^a-z0-9._-]+/g, '-').slice(0, 40);
      });
      return b;
    }) : [h('div', { class: 'none' }, 'No folders or GGUF files here.')]));
    if (cur.truncated) list.append(h('div', { class: 'none' }, 'Only the first 1,000 entries are shown.'));
  }
  up.addEventListener('click', () => cur && cur.parent && open(cur.parent));
  go.addEventListener('click', async () => {
    go.disabled = true; go.textContent = 'Reading the file…';
    try {
      await api('POST', '/admin/models/import', { path: picked, alias: alias.value.trim(), serve: serve.checked });
      dlg.close(); toast('Model added');
    } catch (e) {
      toast(e.message, true); go.disabled = false; go.textContent = 'Add this model';
    }
  });
  showDialog(dlg);
  open('');
}

function showDialog(dlg) {
  dlg.addEventListener('close', () => { dlg.remove(); refresh(true); });
  document.body.append(dlg);
  dlg.showModal();
}
function confirmDialog(title, text, label, fn) {
  const dlg = h('dialog', { 'aria-labelledby': 'cf-title' }, h('div', { class: 'dlg' },
    h('h2', { id: 'cf-title' }, title), h('p', {}, text),
    h('div', { class: 'dlg-foot' },
      h('button', { class: 'btn', onclick: () => dlg.close() }, 'Cancel'),
      h('button', { class: 'btn danger', onclick: async () => {
        try { await fn(); dlg.close(); } catch (e) { toast(e.message, true); }
      } }, label))));
  showDialog(dlg);
}

// ---------- start ----------

async function boot() {
  let t = null;
  try { t = localStorage.getItem('theme'); } catch { /* use the system setting */ }
  setThemeQuiet(t === 'dark' || t === 'light' ? t : (matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'));
  try { if (localStorage.getItem('rail') === 'collapsed') document.documentElement.setAttribute('data-rail', 'collapsed'); } catch { /* default */ }
  try {
    const r = await fetch('/ui/config.json');
    if (r.ok) state.cfg = await r.json();
  } catch { /* the gate explains */ }
  try { state.group = sessionStorage.getItem('group') || ''; } catch { /* first group */ }
  // The group menu closes on a click elsewhere and on Escape.
  document.addEventListener('click', e => { if (state.menu && !e.target.closest('.gsw')) { state.menu = ''; render(true); } });
  document.addEventListener('keydown', e => { if (e.key === 'Escape' && state.menu) { state.menu = ''; render(true); } });
  window.addEventListener('hashchange', () => {
    state.menu = '';
    route();
    if (state.view !== 'messages' && Msgs.el) Msgs.el.leave();
    render(true); window.scrollTo(0, 0);
  });
  signIn();
}
function setThemeQuiet(t) { document.documentElement.setAttribute('data-theme', t); }

boot();
