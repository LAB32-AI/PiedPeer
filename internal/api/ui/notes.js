'use strict';
// Messages between the people in one group: one room for everyone and one
// conversation with each member. The page shows the group chosen in the
// group switcher; every group has its own room and its own conversations. (The Chat page talks to a model; this page
// talks to people.) Everything shown here was written by a member, so it is
// put on the page with textContent only.

const Msgs = {
  el: null,
  group: '',         // the group on screen
  ov: null,          // the list of conversations, from the node
  active: 'room',
  notes: [],         // the open conversation
  loaded: '',        // which conversation `notes` belongs to
  more: false,       // older messages may exist
  drafts: {},        // conversation -> text being written
  run: 0,            // the waiting loop that is allowed to continue
  sending: false,
  ask: false,        // the box asks a model instead of writing to people
  asking: null,      // { group, model } while a model's answer is awaited
  rendered: new Map(), // message ID -> its formatted text, built once
};
// A member decides what a message says, also one that passes on a model's
// answer. So formatting is bounded for the whole conversation on screen,
// not only per message: the newest MSG_FORMATTED of them are formatted,
// each with a small table budget, and each is built once and kept.
const MSG_FORMATTED = 40;
const MSG_CELLS = 400;

// Kinds of messages that are lines about the group, not something a
// person wrote.
const MSG_LINES = new Set(['member_added', 'member_removed', 'model_shared', 'model_unshared', 'sharing_paused', 'sharing_resumed']);

// msgLine is the sentence for a line about the group. Names are what the
// members chose; they are put on the page as text.
function msgLine(n, groupId) {
  const who = n.mine ? 'You' : memberName(n.from, groupId);
  const me = state.status && n.about_id === state.status.peer_id;
  const about = me ? 'you' : (n.about || 'member ' + tail(n.about_id || ''));
  const model = n.about === '*' ? 'every model on ' + (n.mine ? 'this computer' : 'their computer') : 'the model ' + n.about;
  switch (n.kind) {
    case 'member_added': return who + ' added ' + about + ' to the group';
    case 'member_removed': return who + ' removed ' + about + ' from the group';
    case 'model_shared': return who + (n.mine ? ' share ' : ' shares ') + model + ' with the group';
    case 'model_unshared': return who + ' no longer ' + (n.mine ? 'share ' : 'shares ') + model + ' with the group';
    case 'sharing_paused': return who + ' paused sharing with the group';
    case 'sharing_resumed': return who + (n.mine ? ' share' : ' shares') + ' with the group again';
  }
  return '';
}
// msgTag says what a message of a special kind is, above its text.
function msgTag(n) {
  switch (n.kind) {
    case 'question': return 'Asked the model ' + n.about;
    case 'answer': return 'Answer of the model ' + n.about + (n.mine ? ', passed on by you' : ', passed on by the sender');
    case 'chat_user': return 'From the chat “' + n.about + '”: written by ' + (n.mine ? 'you' : 'the sender');
    case 'chat_model': return 'From the chat “' + n.about + '”: answer of a model';
  }
  return '';
}
const MSG_PAGE = 200;

function viewMessages() {
  if (!inGroup()) {
    Msgs.run++;
    return h('section', { class: 'panel' }, h('div', { class: 'body' },
      h('h2', {}, 'Messages are for a group'),
      h('p', { class: 'muted' }, 'Create a group or join one first. Then you can write to everyone in it, or to one member.'),
      h('div', {}, h('a', { class: 'btn primary', href: '#group' }, 'Open Group'))));
  }
  if (!Msgs.el) Msgs.el = buildMessages();
  if (Msgs.group !== cur().group_id) Msgs.el.show(cur().group_id);
  Msgs.el.sync();
  return Msgs.el;
}

function msgInitial(name) {
  const m = /[\p{L}\p{N}]/u.exec(name || '');
  return m ? m[0].toUpperCase() : '?';
}
function msgTone(id) {
  let x = 0;
  for (let i = 0; i < id.length; i++) x = (x * 31 + id.charCodeAt(i)) >>> 0;
  return 'tone' + (x % 6);
}
function msgAvatar(conv, small) {
  const room = conv.with === 'room';
  const a = h('span', { class: 'avatar ' + (room ? 'room' : msgTone(conv.with)) + (small ? ' small' : ''), 'aria-hidden': 'true' },
    room ? icon('group') : msgInitial(conv.name));
  return a;
}
function msgName(conv) {
  if (conv.with === 'room') return conv.name ? conv.name : 'Everyone';
  if (!conv.name) return 'member ' + tail(conv.with);
  // Two members may use the same name; the end of the ID tells them apart.
  const twins = ((cur() && cur().members) || []).filter(m => m.name === conv.name).length > 1;
  return twins ? conv.name + ' ' + tail(conv.with) : conv.name;
}
function msgClock(ms) {
  return new Date(ms).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
}
function msgDay(ms) {
  const d = new Date(ms), now = new Date();
  const day = x => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
  const diff = Math.round((day(now) - day(d)) / 86400000);
  if (diff === 0) return 'Today';
  if (diff === 1) return 'Yesterday';
  return d.toLocaleDateString(undefined, { weekday: 'long', month: 'long', day: 'numeric', year: d.getFullYear() === now.getFullYear() ? undefined : 'numeric' });
}
function msgShort(ms) {
  const d = new Date(ms), now = new Date();
  if (d.toDateString() === now.toDateString()) return msgClock(ms);
  if (now - d < 6 * 86400000) return d.toLocaleDateString(undefined, { weekday: 'short' });
  return d.toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
}
function msgBytes(text) { return new TextEncoder().encode(text).length; }

function buildMessages() {
  const list = h('div', { class: 'msg-convs', role: 'list' });
  const head = h('div', { class: 'msg-head' });
  const limit = h('p', { class: 'msg-limit small' });
  const scroll = h('div', { class: 'msg-scroll', tabindex: '0', role: 'log', 'aria-label': 'Messages', 'aria-live': 'polite' });
  const input = h('textarea', { id: 'msg-input', rows: '1', placeholder: 'Write a message', 'aria-label': 'Message', autocomplete: 'off' });
  const send = h('button', { class: 'btn primary icon', title: 'Send', 'aria-label': 'Send' }, icon('send'));
  const left = h('span', { class: 'msg-left small muted', 'aria-live': 'polite' });
  const closed = h('p', { class: 'msg-closed small muted' });
  // Asking a model from the room: the question and the answer become
  // room messages, so everyone sees both.
  const askSel = h('select', { id: 'msg-ask-model', 'aria-label': 'Model to ask' });
  const askBtn = h('button', { class: 'btn quiet icon', title: 'Ask a model in the room', 'aria-label': 'Ask a model in the room', 'aria-pressed': 'false', onclick: () => setAsk(!Msgs.ask) }, icon('chip'));
  const askBar = h('div', { class: 'msg-ask', hidden: true },
    h('label', { for: 'msg-ask-model' }, 'Ask'), askSel,
    h('span', { class: 'small muted grow' }, 'The question and the answer go into the room. The computer that runs the model can read both.'),
    h('button', { class: 'btn quiet icon small', title: 'Write to people again', 'aria-label': 'Write to people again', onclick: () => setAsk(false) }, icon('close')));
  const composer = h('div', { class: 'msg-compose' }, askBtn, input, left, send);
  const keep = h('p', { class: 'small muted' });
  const keepBtn = h('button', { class: 'btn small quiet', onclick: openKeep }, 'Change how long');
  const sideHead = h('div', { class: 'msg-side-head' });
  const gq = () => 'group=' + encodeURIComponent(Msgs.group);
  const draftKey = conv => Msgs.group + '/' + conv;

  const root = h('div', { class: 'msgs', 'data-pane': 'list' },
    h('aside', { class: 'msg-side', 'aria-label': 'Conversations' },
      sideHead, list,
      h('div', { class: 'msg-side-foot' }, keep, keepBtn,
        h('button', { class: 'btn small quiet danger', onclick: () => confirmDialog('Delete all messages of this group from this computer?',
          'Every conversation of ' + groupNameOf(Msgs.group) + ' is removed from this computer. Other members keep their copies. Your other groups are not touched. This cannot be undone.', 'Delete all',
          async () => { await api('POST', '/admin/notes/delete', { group: Msgs.group, with: 'all' }); Msgs.notes = []; Msgs.loaded = ''; toast('Messages deleted from this computer'); }) }, icon('trash'), 'Delete all'))),
    h('section', { class: 'msg-main', 'aria-label': 'Conversation' }, head, limit, scroll, closed, askBar, composer));

  const conv = () => (Msgs.ov && Msgs.ov.convs || []).find(c => c.with === Msgs.active);
  const atEnd = () => scroll.scrollHeight - scroll.scrollTop - scroll.clientHeight < 60;

  function grow() {
    input.style.height = 'auto';
    input.style.height = Math.min(input.scrollHeight, 160) + 'px';
    const max = (Msgs.ov && Msgs.ov.max_text) || 3000;
    const used = msgBytes(input.value);
    left.textContent = used > max ? 'Too long by ' + (used - max) : used > max * 0.8 ? (max - used) + ' left' : '';
    left.classList.toggle('over', used > max);
    send.disabled = Msgs.sending || !input.value.trim() || used > max || (Msgs.ask && (!askSel.value || !!Msgs.asking));
  }

  // setAsk switches the box between writing to people and asking a model.
  // Only the room has it: a model's answer is for everyone to see.
  function setAsk(on) {
    const models = usable(Msgs.group);
    if (on && !models.length) { toast('No model is ready for this group. Load one here, or wait for a member to load one.', true); on = false; }
    Msgs.ask = on && Msgs.active === 'room';
    const was = askSel.value;
    askSel.replaceChildren(...models.map(m => h('option', { value: m.name }, m.name + (m.local ? ' (this computer)' : ' (a member of this group)'))));
    if (models.some(m => m.name === was)) askSel.value = was;
    askBar.hidden = !Msgs.ask;
    askBtn.hidden = Msgs.active !== 'room';
    askBtn.setAttribute('aria-pressed', Msgs.ask ? 'true' : 'false');
    askBtn.classList.toggle('on', Msgs.ask);
    const c = conv();
    input.placeholder = Msgs.ask ? 'Ask ' + (askSel.value || 'a model') + ' in front of everyone' : !c || c.with === 'room' ? 'Write to everyone' : 'Write to ' + msgName(c);
    grow();
  }
  askSel.addEventListener('change', () => setAsk(true));

  // openKeep lets the user choose how long this computer keeps messages.
  function openKeep() {
    const days = h('input', { id: 'keep-days', type: 'number', min: '1', max: '365', step: '1', value: String((Msgs.ov && Msgs.ov.keep_days) || 30) });
    const dlg = h('dialog', { 'aria-labelledby': 'keep-title' }, h('form', { class: 'dlg', onsubmit: async e => {
      e.preventDefault();
      try {
        await api('POST', '/admin/notes/settings', { keep_days: Number(days.value) });
        dlg.close(); toast('Messages are now kept for ' + Number(days.value) + (Number(days.value) === 1 ? ' day' : ' days') + ' on this computer');
        await reload(false);
      } catch (err) { toast(err.message, true); }
    } },
      h('h2', { id: 'keep-title' }, 'How long this computer keeps messages'),
      labelled('Days (1 to 365)', days, 'This is for every group, on this computer only. Older messages are deleted here at once and are not taken from other members again. Other members keep their copies for as long as their own setting says.'),
      h('div', { class: 'dlg-foot' },
        h('button', { class: 'btn', type: 'button', onclick: () => dlg.close() }, 'Cancel'),
        h('button', { class: 'btn primary', type: 'submit' }, 'Save'))));
    showDialog(dlg);
  }

  function drawList() {
    const convs = (Msgs.ov && Msgs.ov.convs) || [];
    const row = c => {
      const last = c.last;
      let preview = c.with === 'room' ? 'Everyone in the group' : (c.member ? 'No messages yet' : 'No longer in the group');
      if (last && MSG_LINES.has(last.kind)) preview = msgLine(last, Msgs.group);
      else if (last) preview = (last.mine ? 'You: ' : (c.with === 'room' ? memberName(last.from, Msgs.group) + ': ' : ''))
        + (last.kind === 'answer' ? last.about + ' answered: ' : last.kind === 'question' ? 'asked ' + last.about + ': ' : last.kind ? 'shared chat: ' : '') + last.text.replace(/\s+/g, ' ').slice(0, 90);
      return h('button', { class: 'msg-conv' + (c.with === Msgs.active ? ' on' : ''), role: 'listitem', 'aria-current': c.with === Msgs.active ? 'true' : null, onclick: () => open(c.with, true) },
        h('span', { class: 'av-wrap' }, msgAvatar(c), c.with !== 'room' && c.online && h('i', { class: 'dot', title: 'Online' })),
        h('span', { class: 'grow' },
          h('span', { class: 'line' }, h('b', {}, msgName(c)), last && h('time', { class: 'small muted' }, msgShort(last.sent_ms))),
          h('span', { class: 'line' }, h('span', { class: 'preview small muted' }, preview),
            c.unread ? h('span', { class: 'badge', 'aria-label': c.unread + ' unread' }, c.unread > 99 ? '99+' : String(c.unread))
              : c.waiting ? h('span', { class: 'pill warn plain', title: 'Not delivered yet' }, 'waiting') : null)));
    };
    const room = convs.filter(c => c.with === 'room'), people = convs.filter(c => c.with !== 'room');
    const g = groupById(Msgs.group);
    sideHead.replaceChildren(groupAvatar(g, true), h('div', { class: 'grow' }, h('b', {}, g ? groupLabel(g) : ''),
      h('div', { class: 'small muted' }, groups().length > 1 ? 'Switch group in the menu to see another group’s messages' : 'Messages of this group')));
    list.replaceChildren(
      ...room.map(row),
      h('div', { class: 'msg-sep small muted' }, people.length ? 'Members' : 'No other members yet'),
      ...people.map(row));
    const kd = (Msgs.ov && Msgs.ov.keep_days) || 30;
    keep.textContent = 'This computer keeps messages for ' + kd + (kd === 1 ? ' day' : ' days') + '. Each member chooses that for their own computer. No server or relay stores messages.';
  }

  function drawHead() {
    const c = conv();
    if (!c) { head.replaceChildren(); limit.textContent = ''; return; }
    const room = c.with === 'room';
    const others = (Msgs.ov && Msgs.ov.others) || 0;
    const sub = room ? (others === 0 ? 'Only you so far' : (others + 1) + ' members')
      : !c.member ? 'No longer in the group' : c.online ? 'Online' : 'Offline. Messages wait on this computer until you are both online.';
    head.replaceChildren(
      h('button', { class: 'btn quiet icon msg-back', title: 'All conversations', 'aria-label': 'All conversations', onclick: () => { root.setAttribute('data-pane', 'list'); } }, icon('back')),
      msgAvatar(c),
      h('div', { class: 'grow' }, h('h2', {}, msgName(c)), h('div', { class: 'small muted' }, sub)),
      c.count ? h('button', { class: 'btn quiet icon', title: 'Delete this conversation from this computer', 'aria-label': 'Delete this conversation from this computer',
        onclick: () => confirmDialog('Delete this conversation from this computer?',
          room ? 'The room is cleared on this computer only. Other members keep their copies.' : 'It is removed from this computer only. ' + msgName(c) + ' keeps their copy.',
          'Delete', async () => { await api('POST', '/admin/notes/delete', { group: Msgs.group, with: c.with }); Msgs.notes = []; Msgs.loaded = ''; toast('Conversation deleted from this computer'); }) }, icon('trash')) : null);
    limit.textContent = room
      ? 'Every member of the group can read the room, including members who join later.'
      : 'Only your computer and ' + msgName(c) + '’s computer hold this conversation. They keep their copy even if you delete yours.';
    const can = c.member;
    composer.hidden = !can;
    closed.hidden = can;
    closed.textContent = can ? '' : 'This person is no longer in the group, so you cannot write to them.';
    setAsk(Msgs.ask && room && can);
  }

  function status(n, c) {
    if (c.with === 'room') {
      const others = (Msgs.ov && Msgs.ov.others) || 0;
      if (!others) return 'Kept for members who join';
      const got = Math.min(n.delivered, others);
      return got >= others ? 'Received by everyone' : 'Received by ' + got + ' of ' + others;
    }
    if (n.delivered > 0) return 'Delivered';
    return c.online ? 'Sending…' : 'Waiting for ' + msgName(c) + ' to come online';
  }

  function drawThread(stick) {
    const c = conv();
    const keepEnd = stick || atEnd();
    const before = scroll.scrollHeight - scroll.scrollTop;
    const kids = [];
    if (!c) { scroll.replaceChildren(); return; }
    if (Msgs.more) kids.push(h('button', { class: 'btn small msg-earlier', onclick: earlier }, 'Show earlier messages'));
    if (!Msgs.notes.length) {
      kids.push(h('div', { class: 'msg-empty' }, msgAvatar(c),
        h('h3', {}, c.with === 'room' ? 'The room is quiet' : 'No messages with ' + msgName(c) + ' yet'),
        h('p', { class: 'muted' }, c.with === 'room' ? 'Say hello, or tell the group which model you have loaded.' : (c.member ? 'Write the first one below.' : ''))));
    }
    let day = '', prev = null;
    const room = c.with === 'room';
    const fmt = new Set(Msgs.notes.filter(n => n.kind === 'answer' || n.kind === 'chat_model').slice(-MSG_FORMATTED).map(n => n.id));
    for (const id of Msgs.rendered.keys()) if (!fmt.has(id)) Msgs.rendered.delete(id);
    for (const n of Msgs.notes) {
      const d = msgDay(n.sent_ms);
      if (d !== day) { kids.push(h('div', { class: 'msg-day small muted' }, h('span', {}, d))); day = d; prev = null; }
      // A line about the group: who joined, what is shared, a pause.
      if (MSG_LINES.has(n.kind)) {
        kids.push(h('div', { class: 'msg-line small muted' }, h('span', {}, msgLine(n, Msgs.group)), h('time', { datetime: new Date(n.sent_ms).toISOString() }, msgClock(n.sent_ms))));
        prev = null;
        continue;
      }
      const joined = prev && prev.from === n.from && n.sent_ms - prev.sent_ms < 5 * 60000 && !n.kind && !prev.kind;
      const who = !n.mine && room && !joined;
      const fromModel = n.kind === 'answer' || n.kind === 'chat_model';
      const bubble = h('div', { class: 'bubble' + (n.kind ? ' tagged' : '') + (fromModel ? ' model' : '') });
      if (n.kind) bubble.append(h('div', { class: 'msg-tag small' }, msgTag(n)));
      // What a model wrote is shown formatted, as on the Chat page; the
      // renderer puts every piece into a text node. What a person wrote
      // is shown exactly as written.
      if (fromModel && fmt.has(n.id)) {
        let md = Msgs.rendered.get(n.id);
        if (!md) { md = h('div', { class: 'md' }); md.append(MD.render(n.text, { maxCells: MSG_CELLS })); Msgs.rendered.set(n.id, md); }
        bubble.append(md);
      } else bubble.append(n.text);
      kids.push(h('div', { class: 'msg-row' + (n.mine ? ' mine' : '') + (joined ? ' joined' : '') },
        !n.mine && room ? (joined ? h('span', { class: 'avatar small gap' }) : msgAvatar({ with: n.from, name: memberName(n.from, Msgs.group) }, true)) : null,
        h('div', { class: 'msg-col' },
          who && h('div', { class: 'msg-who small' }, memberName(n.from, Msgs.group)),
          bubble,
          h('div', { class: 'msg-meta small muted' }, h('time', { datetime: new Date(n.sent_ms).toISOString() }, msgClock(n.sent_ms)),
            n.mine ? h('span', { class: n.delivered > 0 || room ? '' : 'wait' }, status(n, c)) : null))));
      prev = n;
    }
    if (Msgs.asking && Msgs.asking.group === Msgs.group && room) {
      kids.push(h('div', { class: 'msg-line small muted', role: 'status' }, h('span', {}, Msgs.asking.model + ' is answering…')));
    }
    scroll.replaceChildren(...kids);
    if (keepEnd) scroll.scrollTop = scroll.scrollHeight;
    else scroll.scrollTop = scroll.scrollHeight - before;
  }

  async function loadThread(stick) {
    const want = Msgs.active;
    let notes;
    const grp = Msgs.group;
    try { notes = await api('GET', '/admin/notes/thread?' + gq() + '&with=' + encodeURIComponent(want) + '&limit=' + MSG_PAGE); }
    catch { return; }
    if (want !== Msgs.active || grp !== Msgs.group) return;
    // The node sends the newest page. Older messages the user already asked
    // for stay; everything from the page's first message on is replaced.
    const fresh = Msgs.loaded !== want;
    if (fresh || !notes.length) {
      Msgs.notes = notes;
      if (fresh) Msgs.more = notes.length >= MSG_PAGE;
    } else {
      const first = notes[0].sent_ms, ids = new Set(notes.map(n => n.id));
      Msgs.notes = Msgs.notes.filter(n => n.sent_ms <= first && !ids.has(n.id)).concat(notes);
    }
    Msgs.loaded = want;
    drawThread(stick || fresh);
    seen();
  }

  async function earlier() {
    if (!Msgs.notes.length) return;
    const want = Msgs.active;
    let older;
    const grp = Msgs.group;
    try { older = await api('GET', '/admin/notes/thread?' + gq() + '&with=' + encodeURIComponent(want) + '&limit=' + MSG_PAGE + '&before=' + Msgs.notes[0].sent_ms); }
    catch (e) { toast(e.message, true); return; }
    if (want !== Msgs.active || grp !== Msgs.group) return;
    const have = new Set(Msgs.notes.map(n => n.id));
    Msgs.notes = older.filter(n => !have.has(n.id)).concat(Msgs.notes);
    Msgs.more = older.length >= MSG_PAGE;
    drawThread(false);
  }

  // seen tells the node the open conversation was read, once it is on screen.
  function seen() {
    const c = conv();
    if (!c || !c.unread || document.hidden || !root.isConnected) return;
    if (root.getAttribute('data-pane') === 'list' && matchMedia('(max-width: 760px)').matches) return;
    c.unread = 0;
    api('POST', '/admin/notes/read', { group: Msgs.group, with: c.with }).then(() => refresh(false)).catch(() => {});
  }

  function open(withId, fromClick) {
    Msgs.drafts[draftKey(Msgs.active)] = input.value;
    Msgs.active = withId;
    input.value = Msgs.drafts[draftKey(withId)] || '';
    if (fromClick) root.setAttribute('data-pane', 'thread');
    Msgs.notes = []; Msgs.loaded = ''; Msgs.more = false;
    drawList(); drawHead(); drawThread(true); grow();
    loadThread(true);
    if (fromClick && !matchMedia('(max-width: 760px)').matches) input.focus();
  }

  async function reload(stick) {
    let ov;
    const grp = Msgs.group;
    try { ov = await api('GET', '/admin/notes?' + gq()); } catch { return; }
    if (grp !== Msgs.group) return;
    Msgs.ov = ov;
    if (!ov.convs.some(c => c.with === Msgs.active)) Msgs.active = 'room';
    drawList(); drawHead(); grow();
    await loadThread(stick);
  }

  // wait asks the node to answer as soon as anything changes, so a new
  // message shows at once without asking every second.
  async function wait(run) {
    while (run === Msgs.run && state.token && root.isConnected) {
      const rev = Msgs.ov ? Msgs.ov.rev : 0;
      try {
        const r = await api('GET', '/admin/notes/wait?rev=' + rev);
        if (run !== Msgs.run) return;
        if (r.rev !== rev) await reload(false);
      } catch {
        await new Promise(res => setTimeout(res, 2000));
      }
    }
  }

  // ask puts a question to a model in front of the group: the question
  // goes into the room, then the answer the node received. The request
  // names this group, so it is answered here or by a member of this group.
  async function ask() {
    const text = input.value.trim(), model = askSel.value, grp = Msgs.group;
    if (Msgs.sending || Msgs.asking || !text || !model) return;
    Msgs.sending = true; grow();
    try {
      await api('POST', '/admin/notes/send', { group: grp, to: 'room', text, kind: 'question', about: model });
      input.value = ''; Msgs.drafts[draftKey('room')] = '';
    } catch (e) {
      toast(e.message, true);
      Msgs.sending = false; grow();
      return;
    }
    Msgs.sending = false;
    Msgs.asking = { group: grp, model };
    await reload(true); grow();
    try {
      const hd = headers(true);
      hd[state.cfg.header_prefix + 'Group'] = grp;
      const r = await fetch('/v1/chat/completions', { method: 'POST', headers: hd,
        body: JSON.stringify({ model, stream: false, max_tokens: 700, messages: [{ role: 'user', content: text }] }) });
      const j = await r.json().catch(() => null);
      if (ownRefusal(r, j)) { signedOut(); throw new Error('This page is no longer signed in.'); }
      if (!r.ok) throw new Error((j && j.error && j.error.message) || 'The request failed (' + r.status + ').');
      const out = j && j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content;
      if (typeof out !== 'string' || !out.trim()) throw new Error('The model gave no text.');
      await api('POST', '/admin/notes/send', { group: grp, to: 'room', text: out, kind: 'answer', about: model });
    } catch (e) {
      toast('No answer from ' + model + ': ' + e.message, true);
    } finally {
      Msgs.asking = null;
      if (Msgs.group === grp) await reload(true);
      grow();
    }
  }

  async function submit() {
    if (Msgs.ask && Msgs.active === 'room') return ask();
    const text = input.value;
    if (Msgs.sending || !text.trim()) return;
    Msgs.sending = true; grow();
    try {
      await api('POST', '/admin/notes/send', { group: Msgs.group, to: Msgs.active, text });
      input.value = ''; Msgs.drafts[draftKey(Msgs.active)] = '';
      await reload(true);
    } catch (e) {
      toast(e.message, true);
    } finally {
      Msgs.sending = false; grow(); input.focus();
    }
  }

  input.addEventListener('input', grow);
  input.addEventListener('keydown', e => {
    if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) { e.preventDefault(); submit(); }
  });
  send.addEventListener('click', submit);
  document.addEventListener('visibilitychange', () => { if (!document.hidden && root.isConnected) seen(); });

  // sync runs each time the page is drawn: it starts the waiting loop again
  // if the view was away, and brings names and online marks up to date.
  root.sync = () => {
    if (root.waitingRun !== Msgs.run || !root.started) {
      root.started = true;
      const run = ++Msgs.run;
      root.waitingRun = run;
      // Wait until the element is on the page, then load and listen.
      setTimeout(() => { grow(); reload(true).then(() => wait(run)); }, 0);
    } else if (Msgs.ov) {
      // Online marks come with the node's status; take them without a redraw of the thread.
      const on = new Map(((cur() && cur().members) || []).map(m => [m.peer_id, m.connected]));
      let changed = false;
      for (const c of Msgs.ov.convs) {
        if (c.with !== 'room' && on.has(c.with) && c.online !== on.get(c.with)) { c.online = on.get(c.with); changed = true; }
      }
      if (changed) { drawList(); drawHead(); drawThread(false); }
    }
  };
  // show turns the page to another group: its room, its conversations and
  // its drafts. Nothing of the group shown before stays on screen.
  root.show = id => {
    if (Msgs.group) Msgs.drafts[draftKey(Msgs.active)] = input.value;
    Msgs.group = id;
    Msgs.ov = null; Msgs.notes = []; Msgs.loaded = ''; Msgs.more = false; Msgs.active = 'room';
    Msgs.ask = false;
    Msgs.run++;
    input.value = Msgs.drafts[draftKey('room')] || '';
    root.setAttribute('data-pane', 'list');
    drawList(); drawHead(); drawThread(true);
  };
  // Leaving the view stops the loop; coming back starts a new one.
  root.leave = () => { Msgs.run++; };
  return root;
}
