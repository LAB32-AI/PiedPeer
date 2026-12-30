'use strict';
// Groups: this computer can be in several at once. The switcher in the menu
// picks the group that the Group and Messages pages show; Home, Models and
// Chat cover every group. Group and member names come from other people, so
// they are put on the page with textContent only.

function groups() { return (state.status && state.status.groups) || []; }
// cur is the group the switcher shows. The choice is kept per browser tab.
function cur() {
  const gs = groups();
  return gs.find(g => g.group_id === state.group) || gs[0] || null;
}
function groupById(id) { return groups().find(g => g.group_id === id) || null; }
function setGroup(id) {
  state.group = id;
  try { sessionStorage.setItem('group', id); } catch { /* kept for this page only */ }
  state.menu = '';
  state.invites = [];
  refresh(true);
}
// Two groups may have the same name; the end of the ID tells them apart.
function groupLabel(g) {
  if (!g) return '';
  const name = g.name || 'Unnamed group';
  return groups().some(x => x !== g && (x.name || 'Unnamed group') === name) ? name + ' …' + g.short : name;
}
function groupNameOf(id) {
  const g = groupById(id);
  return g ? groupLabel(g) : 'a group you left';
}
function groupAvatar(g, small) {
  if (!g) return h('span', { class: 'avatar small', 'aria-hidden': 'true' }, icon('group'));
  return h('span', { class: 'avatar ' + msgTone(g.group_id) + (small ? ' small' : ''), 'aria-hidden': 'true' }, msgInitial(g.name));
}
function groupOthers(g) { return ((g && g.members) || []).filter(m => !m.self); }
// allOthers lists every person in any of the groups once.
function allOthers() {
  const seen = new Map();
  for (const g of groups()) {
    for (const m of groupOthers(g)) {
      const have = seen.get(m.peer_id);
      if (!have) seen.set(m.peer_id, { ...m, owner: false });
      else { have.connected = have.connected || m.connected; have.relayed = have.relayed && m.relayed; }
    }
  }
  return [...seen.values()];
}
function sharedCount(g) { return (g.models || []).filter(m => m.use || m.download).length; }

// ---------- the switcher ----------

function groupSwitch(where) {
  const gs = groups(), g = cur();
  const open = state.menu === where;
  const sub = !g ? 'Create or join one' : (g.owned ? 'Owner' : 'Member') + (g.settings.paused ? ', paused' : '');
  const elsewhere = gs.filter(x => x !== g).reduce((a, x) => a + (x.unread_notes || 0), 0);
  const btn = h('button', { class: 'gsw-btn', 'aria-haspopup': 'true', 'aria-expanded': open ? 'true' : 'false',
    title: g ? 'Group: ' + groupLabel(g) + '. Choose another group.' : 'Create or join a group',
    onclick: e => { e.stopPropagation(); state.menu = open ? '' : where; render(true); } },
    groupAvatar(g, true),
    h('span', { class: 'grow' }, h('b', {}, g ? groupLabel(g) : 'No group yet'), h('span', { class: 'small muted' }, sub)),
    elsewhere ? h('i', { class: 'badge', 'aria-label': elsewhere + ' unread in other groups' }, elsewhere > 99 ? '99+' : String(elsewhere)) : null,
    icon('updown'));
  const menu = open && h('div', { class: 'gsw-menu', role: 'group', 'aria-label': 'Your groups' },
    gs.map(x => {
      const n = groupOthers(x).length;
      return h('button', { class: 'gsw-item', 'aria-pressed': x === g ? 'true' : 'false', onclick: () => setGroup(x.group_id) },
        groupAvatar(x, true),
        h('span', { class: 'grow' }, h('b', {}, groupLabel(x)),
          h('span', { class: 'small muted' }, (x.owned ? 'Owner' : 'Member') + ', ' + (n ? x.online + ' of ' + n + ' online' : 'nobody else yet') + (x.settings.paused ? ', paused' : ''))),
        x.unread_notes ? h('i', { class: 'badge', 'aria-label': x.unread_notes + ' unread' }, x.unread_notes > 99 ? '99+' : String(x.unread_notes)) : null);
    }),
    gs.length ? h('div', { class: 'gsw-sep' }) : null,
    h('button', { class: 'gsw-item', onclick: () => { state.menu = ''; render(true); openJoinCreate(); } },
      h('span', { class: 'avatar small plus', 'aria-hidden': 'true' }, icon('plus')),
      h('span', { class: 'grow' }, h('b', {}, 'Create or join a group'))));
  return h('div', { class: 'gsw' + (open ? ' open' : '') }, btn, menu);
}

// ---------- create or join ----------

// afterJoinOrCreate shows the new group's page.
function afterJoinOrCreate(out, done) {
  if (out && out.group_id) { state.group = out.group_id; try { sessionStorage.setItem('group', out.group_id); } catch { /* this page only */ } }
  if (done) done();
  location.hash = '#group';
}
function shareBox(box) {
  return h('label', { class: 'check' }, box, h('span', {}, 'Share every model on this computer with this group',
    h('span', { class: 'hint' }, 'Left off, the group gets nothing until you choose models on the Group page.')));
}
function joinForm(done) {
  const token = field('joinToken', 'textarea', { class: 'mono', placeholder: 'inv1.…', spellcheck: 'false', autocomplete: 'off' });
  const shareJoin = field('joinShare', 'input', { type: 'checkbox' });
  return [
    h('p', { class: 'muted' }, 'Paste the invite text the group owner sent you. Their computer must be on.'),
    labelled('Invite', token),
    shareBox(shareJoin),
    h('div', {}, h('button', { class: 'btn primary', disabled: state.busy.join, onclick: async () => {
      // A whole invitation message may be pasted: the token is found in it.
      const m = /inv1\.[A-Za-z0-9_-]+/.exec(token.value);
      if (!m) return toast('Paste the invite first: the text that starts with “inv1.”', true);
      const out = await act('join', async () => {
        const r = await api('POST', '/admin/group/join', { token: m[0], share_all: shareJoin.checked });
        delete state.draft.joinToken; delete state.draft.joinShare;
        return r;
      }, 'You joined the group');
      if (out) afterJoinOrCreate(out, done);
    } }, state.busy.join ? 'Joining…' : 'Join the group')),
  ];
}
// createForm: with thenInvite the new owner is asked at once whether to
// invite someone.
function createForm(done, thenInvite) {
  const name = field('groupName', 'input', { type: 'text', placeholder: 'for example: friends', maxlength: '64', autocomplete: 'off' });
  const shareNew = field('newShare', 'input', { type: 'checkbox' });
  return [
    h('p', { class: 'muted' }, 'This computer becomes the owner: only it can invite and remove people.'),
    labelled('Group name', name),
    shareBox(shareNew),
    h('div', {}, h('button', { class: 'btn' + (thenInvite ? ' primary' : ''), disabled: state.busy.create, onclick: async () => {
      const out = await act('create', async () => {
        const r = await api('POST', '/admin/group/create', { name: name.value.trim(), share_all: shareNew.checked });
        delete state.draft.groupName; delete state.draft.newShare;
        return r;
      }, 'Group created');
      if (!out) return;
      afterJoinOrCreate(out, done);
      const g = groupById(out.group_id);
      if (thenInvite && g) offerInvite(g);
    } }, 'Create the group')),
  ];
}

function joinCreateForms(done) {
  return h('div', { class: 'two' },
    h('section', { class: 'panel' },
      h('header', {}, h('h2', {}, 'Join with an invite')),
      h('div', { class: 'body' }, joinForm(done))),
    h('section', { class: 'panel' },
      h('header', {}, h('h2', {}, 'Start a new group')),
      h('div', { class: 'body' }, createForm(done))));
}

// ---------- first steps (Home, while this computer is in no group) ----------

function startPanel() {
  const pick = state.draft.start || '';
  const choice = (id, ic, title, text) => h('button', { class: 'choice', 'aria-pressed': pick === id ? 'true' : 'false',
    onclick: () => { state.draft.start = pick === id ? '' : id; render(true); } },
    icon(ic), h('b', {}, title), h('span', { class: 'small muted' }, text));
  return h('section', { class: 'panel start' },
    h('header', {}, h('h2', {}, 'Start here')),
    h('div', { class: 'body' },
      h('p', { class: 'muted' }, 'A group is the set of people who can use each other’s models. Only its members can use them: a request from anyone else is refused. How do you want to begin?'),
      h('div', { class: 'choices' },
        choice('join', 'messages', 'I have an invitation', 'Someone sent you a text that starts with “inv1.”'),
        choice('create', 'plus', 'Create a group', 'Start your own, then invite the people you trust.'),
        choice('relay', 'swap', 'Set up a relay for my group', 'For members on different networks. Needs a server.')),
      pick === 'join' && h('div', { class: 'start-form' }, joinForm()),
      pick === 'create' && h('div', { class: 'start-form' }, createForm(null, true)),
      pick === 'relay' && h('div', { class: 'start-form' }, relayHelp(null))));
}

// relayHelp says what a relay is and how one is set up. With an owned
// group it shows the ID the relay needs. Nothing here talks to a server.
function relayHelp(g) {
  return [
    h('p', {}, 'A relay is a small server with a public address. It passes encrypted traffic between members whose computers cannot reach each other directly, for example behind two home routers. '
      + 'Whoever runs it sees which computers connect, their IP addresses, how much data passes and the group’s list of member IDs; it cannot read prompts, answers, messages or files.'),
    g ? h('div', {},
        h('div', { class: 'small muted' }, 'The relay serves only the groups it is told. Give this ID to the person who sets it up:'),
        h('div', { class: 'acts' }, h('span', { class: 'mono idline' }, g.group_id), h('button', { class: 'btn', onclick: () => copy(g.group_id, 'ID') }, 'Copy ID')))
      : h('p', { class: 'muted' }, 'A relay serves only the groups it is told, so create your group first. Its Group page then shows, under Relays, the ID to give to the person who sets up the relay.'),
    h('p', { class: 'muted' }, 'On the server, that person runs the installer and chooses “A relay server for my group”:'),
    h('div', { class: 'cmd' }, 'sh install.sh'),
    h('p', { class: 'muted' }, 'At the end the relay shows its addresses. The group’s owner pastes them on the Group page under Relays.'),
  ];
}

function joinNotes() {
  return [
    h('p', { class: 'note' }, h('b', {}, 'Before you join. '), 'Members of a group can send requests to the models you share with that group and download the model files you share with it. The computer that runs a model can read the prompt and the answer.'),
    groups().length ? h('p', { class: 'note info' }, h('b', {}, 'One computer, one ID. '), 'This computer has the same ID in every group. A person who is in two of your groups can see that it is the same computer, and members of every group can see how busy it is.') : null,
  ];
}

function openJoinCreate() {
  const dlg = h('dialog', { class: 'wide', 'aria-labelledby': 'jc-title' });
  dlg.append(h('div', { class: 'dlg' },
    h('h2', { id: 'jc-title' }, 'Create or join a group'),
    h('p', { class: 'muted small' }, 'This computer can be in up to 16 groups at once. Each group has its own members, shared models, limits and messages.'),
    joinCreateForms(() => dlg.close()),
    joinNotes(),
    h('div', { class: 'dlg-foot' }, h('button', { class: 'btn', onclick: () => dlg.close() }, 'Close'))));
  showDialog(dlg);
}

function viewNoGroup() {
  return [groupNotices(state.status || {}), joinCreateForms(), joinNotes()];
}

// offerInvite asks the owner of a new group whether to invite someone now.
function offerInvite(g) {
  const dlg = h('dialog', { 'aria-labelledby': 'oi-title' }, h('div', { class: 'dlg' },
    h('h2', { id: 'oi-title' }, 'Invite a friend to ' + groupLabel(g) + '?'),
    h('p', {}, 'You get a short message to send. It works for one person, for 24 hours. Your computer must be on when they join.'),
    h('div', { class: 'dlg-foot' },
      h('button', { class: 'btn', onclick: () => dlg.close() }, 'Later'),
      h('button', { class: 'btn primary', onclick: async () => { dlg.close(); inviteFriend(g, 1, 86400); } }, 'Create an invitation'))));
  showDialog(dlg);
}
async function inviteFriend(g, uses, ttl) {
  const out = await act('invite', () => api('POST', '/admin/group/invite', { group: g.group_id, ttl_seconds: ttl, uses }));
  if (out) showInvite(out, g);
}

// ---------- the Group page ----------

function saveSettings(g, patch, done) {
  // Only the changed settings are sent; the node merges them into what it
  // has stored, so an old copy on this page cannot undo a change made elsewhere.
  return act('gs:' + g.group_id, () => api('POST', '/admin/group/settings', { group: g.group_id, patch }), done);
}

function viewGroup(s) {
  const g = cur();
  if (!g) return viewNoGroup();
  const owner = g.owned;
  const mem = g.members || [];
  const gid = g.group_id;
  const pauseBox = h('input', { type: 'checkbox', checked: !g.settings.paused, onchange: e => {
    const paused = !e.target.checked;
    saveSettings(g, { paused }, paused ? 'Sharing with this group paused' : 'Sharing with this group on');
  } });
  return [
    h('section', { class: 'panel' },
      h('header', {}, groupAvatar(g), h('h2', {}, groupLabel(g)),
        owner ? pill('You own this group', 'plain') : pill('You are a member', 'plain')),
      h('div', { class: 'body' },
        h('label', { class: 'switch', title: 'When paused, members of this group get no new requests and no files from this computer. Your other groups are not affected.' },
          pauseBox, h('span', { class: 'track' }), h('span', { class: 'lbl always' }, g.settings.paused ? 'Sharing with this group is paused' : 'Sharing with this group is on')),
        s.paused ? h('p', { class: 'note' }, h('b', {}, 'Everything is paused. '), 'The switch at the top of the page has stopped sharing with every group. This group gets nothing until you turn it on again.') : null,
        h('p', { class: 'small muted' }, 'Group ID ', h('span', { class: 'mono' }, '…' + g.short), g.active ? ', ' + g.active + (g.active === 1 ? ' request' : ' requests') + ' running for this group now' : ''))),

    sharePanel(g),
    limitsPanel(g),

    h('section', { class: 'panel' },
      h('header', {}, h('h2', {}, 'Members')),
      h('div', { class: 'rows' }, mem.map(m => h('div', { class: 'row' },
        h('div', { class: 'grow' },
          h('div', { class: 'title' }, (m.name || 'Unnamed') + (m.self ? ' (this computer)' : '')),
          h('div', { class: 'small muted mono', title: m.peer_id }, tail(m.peer_id) + (m.owner ? '  owner' : ''))),
        m.self ? null : (m.connected ? pill(m.relayed ? 'Connected through a relay' : 'Connected directly', m.relayed ? 'warn' : 'ok') : pill('Offline')),
        h('div', { class: 'acts' }, owner && !m.self && h('button', { class: 'btn danger', onclick: () => confirmDialog(
          'Remove ' + (m.name || 'this member') + ' from ' + groupLabel(g) + '?', 'They lose access to this group at once, and the invite they joined with stops working. They keep any model files they already downloaded, and they stay in your other groups.',
          'Remove from group', async () => { await api('POST', '/admin/group/remove', { group: gid, peer: m.peer_id }); toast('Member removed'); }) }, 'Remove')))))),

    owner ? invitePanel(g) : null,
    relayPanel(s, g),

    h('section', { class: 'panel' },
      h('header', {}, h('h2', {}, owner ? 'Close this group' : 'Leave this group')),
      h('div', { class: 'body' },
        h('p', { class: 'muted' }, owner ? 'Closing the group ends it for everyone: nobody can be invited or removed afterwards. Its messages are deleted from this computer. Your other groups stay as they are. Members are told that you closed it: those who are online at once, the others when their computer next reaches this one, for up to 7 days. Their computers then drop the group.'
          : 'You stop seeing this group’s models, and its members stop seeing yours. Its messages are deleted from this computer. Your other groups stay as they are.'),
        h('div', {}, h('button', { class: 'btn danger', onclick: () => confirmDialog(owner ? 'Close ' + groupLabel(g) + '?' : 'Leave ' + groupLabel(g) + '?',
          owner ? 'This cannot be undone.' : 'You will need a new invite to rejoin.', owner ? 'Close the group' : 'Leave the group',
          async () => { await api('POST', '/admin/group/leave', { group: gid }); state.group = ''; toast(owner ? 'Group closed' : 'You left the group'); }) }, owner ? 'Close the group' : 'Leave the group')))),
  ];
}

function sharePanel(g) {
  const gid = g.group_id, all = g.settings.share_all;
  const models = g.models || [];
  const mode = (value, label, hint) => h('label', { class: 'check' },
    h('input', { type: 'radio', name: 'share-mode', checked: all === value, onchange: () => saveSettings(g, { share_all: value }, value ? 'This group now gets every model' : 'This group now gets only the models you choose') }),
    h('span', {}, label, h('span', { class: 'hint' }, hint)));
  const set = (m, use, download) => act('gm:' + m.model_id, () => api('POST', '/admin/group/model', { group: gid, model: m.model_id, use, download }));
  return h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'What this group gets from this computer')),
    h('div', { class: 'body' },
      mode(false, 'Only the models I choose', 'A model you add later is not shared until you tick it here.'),
      mode(true, 'Every model on this computer', 'Also models you add later.')),
    h('div', { class: 'rows' }, models.length ? models.map(m => h('div', { class: 'row' },
      h('div', { class: 'grow' },
        h('div', { class: 'title' }, (m.names && m.names[0]) || tail(m.model_id)),
        h('div', { class: 'small muted' }, m.serving ? 'Loaded: members can send it requests now.' : 'Not loaded. Members can send it requests only while it is loaded.')),
      h('div', { class: 'acts' },
        h('label', { class: 'check' }, h('input', { type: 'checkbox', checked: m.use, disabled: all || state.busy['gm:' + m.model_id], onchange: e => set(m, e.target.checked, m.download) }), 'Send requests'),
        h('label', { class: 'check' }, h('input', { type: 'checkbox', checked: m.download, disabled: all || state.busy['gm:' + m.model_id], onchange: e => set(m, m.use, e.target.checked) }), 'Download the file'))))
      : h('div', { class: 'empty' }, 'No complete model on this computer yet. Add one on the Models page.')),
    h('div', { class: 'body' },
      h('label', { class: 'switch', title: 'When off, a request you send from Chat or from your apps never goes to a member of this group.' },
        h('input', { type: 'checkbox', checked: !g.settings.no_requests, onchange: e => saveSettings(g, { no_requests: !e.target.checked }, e.target.checked ? 'Your requests may go to this group' : 'Your requests no longer go to this group') }),
        h('span', { class: 'track' }), h('span', { class: 'lbl always' }, 'My own requests may be answered by members of this group')),
      h('p', { class: 'small muted' }, 'The member that answers can read the prompt and the answer.')));
}

function limitsPanel(g) {
  const gid = g.group_id, st = g.settings, lim = g.limits;
  const num = (key, value, min) => field('lim:' + gid + ':' + key, 'input', { type: 'number', min: String(min), value: String(value), inputmode: 'numeric' });
  const slots = num('slots', st.max_concurrent, 0);
  const once = num('once', st.per_peer_concurrent, -1);
  const rpm = num('rpm', st.per_peer_requests_per_minute, -1);
  const day = num('day', st.per_peer_tokens_per_day, -1);
  const none = n => n > 0 ? count(n) : 'no limit';
  const forget = () => { for (const k of ['slots', 'once', 'rpm', 'day']) delete state.draft['lim:' + gid + ':' + k]; };
  return h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'Limits for this group')),
    h('div', { class: 'body' },
      h('p', { class: 'muted' }, 'This computer enforces these for members of this group. A person who is in two of your groups is counted in each one separately.'),
      h('div', { class: 'formrow' },
        labelled('Requests at once, whole group', slots),
        labelled('Requests at once, per member', once),
        labelled('Requests per minute, per member', rpm),
        labelled('Tokens per day, per member', day)),
      h('p', { class: 'small muted' }, 'Whole group: 0 means no limit. Per member: 0 uses this computer’s default, -1 means no limit.'),
      h('p', { class: 'small' }, h('b', {}, 'In force now: '), 'the group ' + none(lim.max_concurrent) + ' at once; each member ' + none(lim.per_peer_concurrent) + ' at once, ' +
        none(lim.per_peer_requests_per_minute) + ' per minute, ' + none(lim.per_peer_tokens_per_day) + ' tokens per day.'),
      h('div', { class: 'acts' },
        h('button', { class: 'btn primary', disabled: state.busy['gs:' + gid], onclick: async () => {
          const v = el => Math.trunc(+el.value || 0);
          await saveSettings(g, { max_concurrent: v(slots), per_peer_concurrent: v(once), per_peer_requests_per_minute: v(rpm), per_peer_tokens_per_day: v(day) }, 'Limits saved');
          forget();
          refresh(true);
        } }, 'Save limits'),
        h('button', { class: 'btn', onclick: () => { forget(); render(true); } }, 'Undo changes'))));
}

function invitePanel(g) {
  const gid = g.group_id;
  const uses = field('invUses', 'input', { type: 'number', min: '1', max: '1000', value: '1', inputmode: 'numeric' });
  const ttl = field('invTTL', 'select', {});
  if (!ttl.options.length) {
    for (const [v, t] of [['3600', '1 hour'], ['86400', '24 hours'], ['604800', '7 days'], ['2592000', '30 days']]) ttl.append(h('option', { value: v }, t));
    ttl.value = state.draft.invTTL || '86400'; state.draft.invTTL = ttl.value;
  }
  const now = Date.now();
  const inv = state.invites;
  // The plain button makes an invitation for one person, for 24 hours.
  const more = h('details', { class: 'more', open: !!state.draft.invMore },
    h('summary', {}, 'More options'),
    h('div', { class: 'formrow' },
      labelled('How many people can use it', uses),
      labelled('Works for', ttl),
      h('button', { class: 'btn', disabled: state.busy.invite,
        onclick: () => inviteFriend(g, Math.max(1, Math.min(1000, +uses.value || 1)), +ttl.value) }, 'Create with these options')));
  more.addEventListener('toggle', () => { state.draft.invMore = more.open; });
  return h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'Invite people to this group')),
    h('div', { class: 'body' },
      h('p', { class: 'muted' }, 'You get a short message to send to one person. It works once, for 24 hours. Your computer must be on when they join.'),
      h('div', {}, h('button', { class: 'btn primary', disabled: state.busy.invite, onclick: () => inviteFriend(g, 1, 86400) }, 'Invite a friend')),
      more),
    h('div', { class: 'rows' }, inv.length ? inv.map(i => {
      const dead = i.Revoked ? 'Cancelled' : i.Uses >= i.MaxUses ? 'Used up' : new Date(i.Expires).getTime() < now ? 'Expired' : '';
      return h('div', { class: 'row' },
        h('div', { class: 'grow' },
          h('div', { class: 'title mono' }, tail(i.ID)),
          h('div', { class: 'small muted' }, 'Used ' + i.Uses + ' of ' + i.MaxUses + ', ' + (dead === 'Expired' ? 'expired ' : 'works until ') + when(i.Expires))),
        dead ? pill(dead) : pill('Open', 'ok'),
        h('div', { class: 'acts' }, !dead && h('button', { class: 'btn', onclick: () => act('rev' + i.ID, () => api('POST', '/admin/group/revoke', { group: gid, invite_id: i.ID }), 'Invite cancelled') }, 'Cancel invite')));
    }) : h('div', { class: 'empty' }, 'No invites yet. Create one and send its text to the person you want to add.')));
}

// showInvite shows a new invitation: the message to send as it is (what
// this is, who can read prompts, how to install, the token), and the
// token alone. Both are copied from here and go nowhere else: not into a
// link, not into the address bar.
function showInvite(out, g) {
  const box = h('textarea', { readonly: true, rows: '11', 'aria-label': 'Invitation message' });
  box.value = out.message || out.token;
  const dlg = h('dialog', { 'aria-labelledby': 'inv-title' }, h('div', { class: 'dlg' },
    h('h2', { id: 'inv-title' }, 'Send this invitation to ' + groupLabel(g)),
    h('p', { class: 'note' }, h('b', {}, 'Keep it private. '), 'Whoever has this text can join this group. It gives no access to your other groups. Send it in a private message. It is shown only now.'),
    box,
    h('div', { class: 'dlg-foot' },
      h('button', { class: 'btn', onclick: () => dlg.close() }, 'Done'),
      h('button', { class: 'btn', onclick: () => copy(out.token, 'Token') }, 'Copy the token only'),
      h('button', { class: 'btn primary', onclick: () => copy(box.value, 'Invitation message') }, 'Copy invitation message'))));
  showDialog(dlg);
  box.select();
}

function relayPanel(s, g) {
  const owner = g.owned, gid = g.group_id;
  // The group's own list is addresses; the node reports the state of each relay it uses.
  const ids = [...new Set((g.relays || []).map(a => a.split('/p2p/').pop()))];
  const known = new Map((s.relays || []).map(r => [r.ID, r]));
  const relays = ids.map(id => known.get(id) || { ID: id, Addrs: (g.relays || []).filter(a => a.endsWith('/p2p/' + id)), Connected: false, Reserved: false });
  const addr = owner ? field('relayAddr', 'textarea', { class: 'mono', spellcheck: 'false', autocomplete: 'off', placeholder: '/ip4/203.0.113.7/tcp/4801/p2p/12D3Koo…' }) : null;
  return h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'Relays of this group')),
    h('div', { class: 'body' },
      h('p', { class: 'muted' }, 'A relay is a server with a public address that passes encrypted traffic between members behind home routers or mobile networks. It sees who talks to whom and how much. It cannot read prompts, answers or files. Each group has its own relays; a relay of this group is not told who is in your other groups.')),
    h('div', { class: 'rows' }, relays.length ? relays.map(r => h('div', { class: 'row' },
      h('div', { class: 'grow' },
        h('div', { class: 'title mono', title: r.ID }, tail(r.ID)),
        (r.Addrs || []).map(a => h('div', { class: 'small muted mono' }, a))),
      r.Reserved ? pill('Others can reach you through it', 'ok') : r.Connected ? pill('Connected', 'ok') : pill('Not connected', 'warn'),
      h('div', { class: 'acts' }, owner && h('button', { class: 'btn danger', onclick: () => act('relay' + r.ID, () => api('POST', '/admin/group/relay', { group: gid, remove: r.ID }), 'Relay removed') }, 'Remove'))))
      : h('div', { class: 'empty' }, owner ? 'No relays. Without one, members connect only on the same network or when one of them has a public address.' : 'The owner has not added a relay.')),
    // A relay serves only the groups its operator listed: the owner's ID is what the operator needs.
    owner && h('div', { class: 'body' },
      h('p', {}, 'To let a relay serve this group, give its operator this ID. A relay serves only the groups its operator listed; this ID stands for every group you own.'),
      h('p', {}, h('span', { class: 'mono' }, s.peer_id), ' ', h('button', { class: 'btn quiet', onclick: () => copy(s.peer_id, 'ID') }, 'Copy')),
      h('p', { class: 'small muted' }, 'The operator runs: ', h('span', { class: 'mono' }, (s.app ? s.app + ' ' : '') + 'relay allow ' + s.peer_id), '. The relay then also sees the list of member IDs of this group (no names).')),
    owner && h('div', { class: 'body' },
      h('details', { class: 'more' }, h('summary', {}, 'How to set up a relay'), h('div', { class: 'start-form' }, relayHelp(g))),
      labelled('Relay addresses', addr, 'The relay prints these when it starts. One per line.'),
      h('div', {}, h('button', { class: 'btn', disabled: state.busy.relayAdd, onclick: () => {
        const list = addr.value.split(/\s+/).filter(Boolean);
        if (!list.length) return toast('Paste at least one relay address.', true);
        act('relayAdd', async () => { await api('POST', '/admin/group/relay', { group: gid, add: list }); delete state.draft.relayAddr; }, 'Relay added');
      } }, 'Add relay'))));
}

// ---------- groups on Home ----------

// groupNotices shows what the user should know about groups that are gone:
// groups that ended for this computer (closed by their owner, or this
// computer was removed), and groups this computer closed whose members or
// relays are still being told.
function groupNotices(s) {
  const ended = s.ended || [], closing = s.closing || [];
  if (!ended.length && !closing.length) return null;
  const day = t => new Date(t * 1000).toLocaleDateString(undefined, { month: 'long', day: 'numeric' });
  return h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'Groups that ended')),
    h('div', { class: 'body notice-list' },
      ...ended.map(e => h('div', { class: 'notice-row' },
        h('div', { class: 'grow' },
          h('b', {}, e.name || 'A group'), ' ', h('span', { class: 'small muted' }, tail(e.group_id)),
          h('div', { class: 'small muted' }, (e.closed ? 'Its owner closed this group on ' : 'The owner removed this computer from the group on ') + day(e.at)
            + '. It is no longer in your groups, and its messages are deleted from this computer.')),
        h('button', { class: 'btn', disabled: state.busy['end:' + e.group_id] || null,
          onclick: () => act('end:' + e.group_id, () => api('POST', '/admin/group/ended/dismiss', { group: e.group_id })) }, 'Dismiss'))),
      ...closing.map(c => h('div', { class: 'notice-row' },
        h('div', { class: 'grow' },
          h('b', {}, c.name || 'A group'), ' ', h('span', { class: 'small muted' }, tail(c.group_id)),
          h('div', { class: 'small muted' }, 'You closed this group on ' + day(c.since) + '. '
            + (!c.relays_waiting && !c.members_waiting ? 'Every member was told. This entry goes away within a minute.'
              : c.relays_waiting ? 'A relay of the group could not be reached yet; this computer keeps trying until ' + day(c.until) + '.'
              : c.members_waiting + (c.members_waiting === 1 ? ' member has' : ' members have') + ' not been told yet. This computer tells them when theirs is reachable, until ' + day(c.until) + '.'))),
        h('button', { class: 'btn', disabled: state.busy['cl:' + c.group_id] || null,
          onclick: () => confirmDialog('Stop telling?', 'Members who were not reached will not learn from this computer that the group is closed. They will only see you offline. A relay that was not reached keeps the old member list until it expires (30 days at most).',
            'Stop telling', () => act('cl:' + c.group_id, () => api('POST', '/admin/group/leave', { group: c.group_id, now: true }))) }, 'Stop telling')))));
}

function groupsTable(s) {
  const gs = groups();
  const left = s.left_totals || {};
  const hasLeft = Object.values(left).some(v => v > 0);
  if (!gs.length && !hasLeft) return null;
  const t = (g, k) => (g.totals && g.totals[k]) || 0;
  return h('section', { class: 'panel' },
    h('header', {}, h('h2', {}, 'Your groups'), h('button', { class: 'btn', onclick: openJoinCreate }, 'Create or join a group')),
    h('div', { class: 'tablewrap' }, h('table', {},
      h('thead', {}, h('tr', {}, h('th', {}, 'Group'), h('th', {}, 'You'), h('th', { class: 'num' }, 'Online'), h('th', { class: 'num' }, 'Models shared'),
        h('th', { class: 'num' }, 'Answers for members'), h('th', { class: 'num' }, 'Answers from members'), h('th', {}, 'Sharing'))),
      h('tbody', {},
        gs.map(g => {
          const n = groupOthers(g).length;
          return h('tr', {},
            h('td', {}, h('a', { href: '#group', onclick: () => setGroup(g.group_id) }, groupLabel(g))),
            h('td', {}, g.owned ? 'Owner' : 'Member'),
            h('td', { class: 'num' }, g.online + ' of ' + n),
            h('td', { class: 'num' }, g.settings.share_all ? 'All' : sharedCount(g) + ' of ' + (g.models || []).length),
            h('td', { class: 'num' }, count(t(g, 'served_requests'))),
            h('td', { class: 'num' }, count(t(g, 'used_requests'))),
            h('td', {}, s.paused || g.settings.paused ? pill('Paused', 'warn') : pill('On', 'ok')));
        }),
        hasLeft ? h('tr', {},
          h('td', { class: 'muted' }, 'Groups you left'), h('td', {}, ''), h('td', {}, ''), h('td', {}, ''),
          h('td', { class: 'num' }, count(left.served_requests || 0)),
          h('td', { class: 'num' }, count(left.used_requests || 0)), h('td', {}, '')) : null))));
}
