'use strict';
// The chat page: conversations kept in this browser, a private mode that
// keeps nothing, formatted answers, pictures, and per-conversation settings.
//
// History lives in the browser's IndexedDB for this page's address, on this
// computer only. The node never stores a prompt or an answer.

const MAX_IMAGES = 4;
const MAX_IMAGE_SIDE = 1568;
const MAX_SEND_BYTES = 3.5 * 1024 * 1024; // the node refuses bodies over 4 MiB

const chat = {
  convs: [],        // newest first; private ones exist only in this array
  cur: null,
  private: false,   // mode for new conversations
  sending: false,
  abort: null,
  pending: [],      // pictures attached to the message being written
  dbOK: true,
  ready: null,
};

// ---------- storage ----------

const ChatDB = {
  db: null,
  open() {
    return new Promise(resolve => {
      let rq;
      try { rq = indexedDB.open('chat', 1); } catch { return resolve(false); }
      rq.onupgradeneeded = () => rq.result.createObjectStore('conv', { keyPath: 'id' });
      rq.onsuccess = () => { this.db = rq.result; resolve(true); };
      rq.onerror = () => resolve(false);
      rq.onblocked = () => resolve(false);
    });
  },
  run(mode, fn) {
    return new Promise((resolve, reject) => {
      if (!this.db) return resolve(undefined);
      const tx = this.db.transaction('conv', mode);
      const rq = fn(tx.objectStore('conv'));
      tx.oncomplete = () => resolve(rq && rq.result);
      tx.onerror = tx.onabort = () => reject(tx.error || new Error('The browser could not save the conversation.'));
    });
  },
  all() { return this.run('readonly', s => s.getAll()).then(r => r || []); },
  put(c) { return this.run('readwrite', s => s.put(c)); },
  del(id) { return this.run('readwrite', s => s.delete(id)); },
  clear() { return this.run('readwrite', s => s.clear()); },
};

function chatDefaults() {
  try { return JSON.parse(localStorage.getItem('chatDefaults')) || {}; } catch { return {}; }
}
function newConv() {
  const d = chatDefaults();
  const c = {
    id: Date.now().toString(36) + Math.random().toString(36).slice(2, 8),
    title: '', created: Date.now(), updated: Date.now(), private: chat.private,
    model: state.draft.chatModel || '', system: d.system || '', temperature: d.temperature ?? null, maxTokens: d.maxTokens ?? null,
    messages: [],
  };
  chat.cur = c;
  return c;
}
// save writes the current conversation, unless it is private or empty.
async function saveConv(c) {
  // A deleted chat must never be written back, for example by an answer
  // that was still arriving when the chat was deleted.
  if (c.deleted) return;
  c.updated = Date.now();
  if (!chat.convs.includes(c) && c.messages.length) chat.convs.unshift(c);
  chat.convs.sort((a, b) => b.updated - a.updated);
  if (c.private || !chat.dbOK) return;
  // An emptied chat (after Edit removed its messages) leaves no stored copy.
  if (!c.messages.length) { try { await ChatDB.del(c.id); } catch { /* nothing stored */ } return; }
  // Only finished text is stored; "pending" marks an answer still arriving.
  const copy = { ...c, messages: c.messages.map(({ pending, ...m }) => m) };
  try { await ChatDB.put(copy); } catch (e) { chat.dbOK = false; toast(e.message + ' New messages stay only until you reload.', true); }
}
function loadChat() {
  if (chat.ready) return chat.ready;
  try { chat.private = localStorage.getItem('chatPrivate') === '1'; } catch { /* default */ }
  chat.ready = ChatDB.open().then(async ok => {
    chat.dbOK = ok;
    if (ok) {
      try { chat.convs = (await ChatDB.all()).sort((a, b) => b.updated - a.updated); } catch { chat.dbOK = false; }
    }
    newConv();
  });
  return chat.ready;
}

// ---------- pictures ----------

function readImage(file) {
  return new Promise((resolve, reject) => {
    if (!/^image\/(png|jpeg|webp|gif)$/.test(file.type)) return reject(new Error('Only PNG, JPEG, WebP and GIF pictures can be attached.'));
    const fr = new FileReader();
    fr.onerror = () => reject(new Error('The picture could not be read.'));
    fr.onload = () => {
      const img = new Image();
      img.onerror = () => reject(new Error('The picture could not be opened.'));
      img.onload = () => {
        const scale = Math.min(1, MAX_IMAGE_SIDE / Math.max(img.width, img.height));
        if (scale === 1 && file.size < 400 * 1024 && file.type !== 'image/gif') return resolve(fr.result);
        // Shrink large pictures so a message stays within the node's size limit.
        const cv = document.createElement('canvas');
        cv.width = Math.round(img.width * scale); cv.height = Math.round(img.height * scale);
        const cx = cv.getContext('2d');
        cx.fillStyle = '#fff'; cx.fillRect(0, 0, cv.width, cv.height);
        cx.drawImage(img, 0, 0, cv.width, cv.height);
        resolve(cv.toDataURL('image/jpeg', 0.85));
      };
      img.src = fr.result;
    };
    fr.readAsDataURL(file);
  });
}
function showPicture(src) {
  const img = h('img', { class: 'viewer', alt: 'Attached picture' });
  img.src = src;
  const dlg = h('dialog', { class: 'wide', 'aria-label': 'Picture' }, h('div', { class: 'dlg' }, img,
    h('div', { class: 'dlg-foot' }, h('button', { class: 'btn', onclick: () => dlg.close() }, 'Close'))));
  dlg.addEventListener('close', () => dlg.remove());
  document.body.append(dlg);
  dlg.showModal();
}

// ---------- the page ----------

function viewChat() {
  if (!state.chat.el) state.chat.el = buildChat();
  state.chat.el.sync();
  return state.chat.el;
}

function buildChat() {
  const select = h('select', { id: 'chat-model' });
  // Which group may answer this chat: any of them, or one.
  const gsel = h('select', { id: 'chat-group' });
  const gfield = labelled('Answered by', gsel);
  const list = h('div', { class: 'conv-list', role: 'list' });
  const thread = h('div', { class: 'thread' });
  const note = h('p', { class: 'note' });
  const input = h('textarea', { id: 'chat-input', rows: '1', placeholder: 'Write a message', 'aria-label': 'Message' });
  const send = h('button', { class: 'btn primary icon', title: 'Send', 'aria-label': 'Send' }, icon('send'));
  const attach = h('button', { class: 'btn quiet icon', title: 'Attach a picture', 'aria-label': 'Attach a picture' }, icon('image'));
  const file = h('input', { type: 'file', id: 'chat-file', accept: 'image/png,image/jpeg,image/webp,image/gif', multiple: true, hidden: true });
  const tray = h('div', { class: 'tray' });
  const priv = h('input', { type: 'checkbox', id: 'chat-private' });
  const title = h('h2', { class: 'conv-title' });
  const drawerBtn = h('button', { class: 'btn icon only-narrow', title: 'Conversations', 'aria-label': 'Conversations' }, icon('history'));
  const side = h('aside', { class: 'convs', 'aria-label': 'Conversations' },
    h('div', { class: 'convs-head' },
      h('button', { class: 'btn primary grow', onclick: () => { startNew(); closeDrawer(); } }, icon('plus'), 'New chat'),
      h('button', { class: 'btn quiet icon only-narrow', title: 'Close', 'aria-label': 'Close', onclick: () => closeDrawer() }, icon('close'))),
    list,
    h('div', { class: 'convs-foot' },
      h('p', { class: 'small muted', id: 'chat-where' }),
      h('button', { class: 'btn quiet danger', id: 'chat-wipe', onclick: wipe }, 'Delete all saved chats')));
  const backdrop = h('div', { class: 'convs-backdrop', onclick: () => closeDrawer() });

  const el = h('div', { class: 'chat' }, backdrop, side,
    h('section', { class: 'conv' },
      h('div', { class: 'conv-head' },
        drawerBtn, title,
        h('label', { class: 'switch private', title: 'A private chat is not saved on this computer. It is gone when you close or reload this page.' },
          priv, h('span', { class: 'track' }), h('span', { class: 'lbl' }, 'Private chat')),
        h('button', { class: 'btn quiet icon', title: 'Settings for this chat', 'aria-label': 'Settings for this chat', onclick: openSettings }, icon('sliders')),
        h('button', { class: 'btn quiet icon', title: 'Share this chat with a group or a member', 'aria-label': 'Share this chat with a group or a member', onclick: shareConv }, icon('give')),
        h('button', { class: 'btn quiet icon', title: 'Save this chat as a file', 'aria-label': 'Save this chat as a file', onclick: exportConv }, icon('download'))),
      h('div', { class: 'conv-model' }, labelled('Model', select), gfield),
      note, thread,
      h('div', { class: 'composer' }, tray, h('div', { class: 'composer-row' }, attach, file, input, send))));

  const closeDrawer = () => el.classList.remove('drawer');
  drawerBtn.addEventListener('click', () => el.classList.add('drawer'));

  // ----- model choice and the reader note -----
  el.sync = () => {
    // Groups this computer sends its own requests to.
    const open = groups().filter(g => !g.settings.no_requests);
    // A chat kept inside one group stays there. If that group is gone or
    // no longer gets this computer's requests, the choice is shown as it
    // is and nothing is sent until the user picks another one: the chat is
    // never widened to other groups on its own.
    const grp = (chat.cur && chat.cur.group) || '';
    const lost = !!grp && !open.some(g => g.group_id === grp);
    gsel.replaceChildren(h('option', { value: '' }, 'This computer or any of my groups'), ...open.map(g => h('option', { value: g.group_id }, 'This computer or ' + groupLabel(g) + ' only')),
      lost ? h('option', { value: grp }, 'A group that is no longer available') : null);
    gsel.value = grp;
    gsel.disabled = chat.sending;
    gfield.hidden = open.length < 2 && !grp;
    const models = lost ? [] : usable(grp);
    const want = state.draft.chatModel || (chat.cur && chat.cur.model) || select.value;
    select.replaceChildren(...models.map(m => h('option', { value: m.name }, m.name + (m.local ? ' (this computer)' : ' (group member)'))));
    if (models.some(m => m.name === want)) select.value = want;
    state.draft.chatModel = select.value;
    select.disabled = !models.length || chat.sending;
    send.disabled = !models.length && !chat.sending;
    const chosen = models.find(m => m.name === select.value);
    const isPrivate = chat.cur && chat.cur.private;
    note.replaceChildren(
      h('b', {}, 'Who can read this. '),
      lost ? 'This chat was kept inside a group that is no longer available. Choose under “Answered by” where it may go now. '
        : '',
      !chosen ? 'The computer that runs the model can read everything you write here and every answer.'
        : chosen.local ? 'This model is loaded on this computer and answers here. Under each answer you see which computer ran it.'
        : 'This model runs on another member’s computer. That computer can read everything you write here and every answer.',
      ' ',
      isPrivate ? 'This chat is private: it is not saved on this computer and is gone when you close or reload this page.'
        : chat.dbOK ? 'This chat is saved in this browser, on this computer only.'
        : 'This browser cannot save chats, so this one is gone when you reload.');
    note.className = 'note' + (chosen && chosen.local ? ' info' : '');
    attach.disabled = !chosen || !chosen.local;
    attach.title = chosen && !chosen.local ? 'Pictures can be sent only to a model on this computer' : 'Attach a picture';
    priv.checked = chat.private;
    title.textContent = chat.cur ? (chat.cur.title || (isPrivate ? 'New private chat' : 'New chat')) : '';
    el.classList.toggle('is-private', !!isPrivate);
    document.getElementById('chat-where')?.replaceChildren(chat.dbOK ? 'Saved chats stay in this browser on this computer. The node keeps no copy.' : 'This browser does not allow saving chats.');
    const wipeBtn = document.getElementById('chat-wipe');
    if (wipeBtn) wipeBtn.hidden = !chat.convs.some(c => !c.private);
  };
  select.addEventListener('change', () => { state.draft.chatModel = select.value; if (chat.cur) chat.cur.model = select.value; el.sync(); });
  gsel.addEventListener('change', () => { if (chat.cur) { chat.cur.group = gsel.value; saveConv(chat.cur); } el.sync(); });

  // ----- conversation list -----
  function drawList() {
    const day = t => new Date(t).toDateString();
    const today = day(Date.now());
    let group = '';
    const kids = [];
    for (const c of chat.convs) {
      const g = c.private ? 'Private, not saved' : day(c.updated) === today ? 'Today' : 'Earlier';
      if (g !== group) { group = g; kids.push(h('div', { class: 'conv-group' }, g)); }
      kids.push(h('div', { class: 'conv-item' + (c === chat.cur ? ' on' : ''), role: 'listitem' },
        h('button', { class: 'conv-open', 'aria-current': c === chat.cur ? 'true' : null, onclick: () => { openConv(c); closeDrawer(); } },
          c.private && icon('lock'), h('span', { class: 'grow' }, c.title || 'New chat')),
        h('button', { class: 'btn quiet icon small', title: 'Delete this chat', 'aria-label': 'Delete the chat “' + (c.title || 'New chat') + '”', onclick: () => removeConv(c) }, icon('trash'))));
    }
    if (!kids.length) kids.push(h('p', { class: 'small muted conv-none' }, 'No chats yet.'));
    list.replaceChildren(...kids);
  }
  function openConv(c) {
    if (chat.sending) return toast('Wait for the answer or stop it first.', true);
    chat.cur = c;
    if (c.model) state.draft.chatModel = c.model;
    chat.pending = []; drawTray();
    drawThread(); drawList(); el.sync();
    window.scrollTo(0, document.documentElement.scrollHeight);
  }
  function startNew() {
    if (chat.sending) return toast('Wait for the answer or stop it first.', true);
    newConv();
    chat.pending = []; drawTray();
    drawThread(); drawList(); el.sync();
    input.focus();
  }
  function removeConv(c) {
    confirmDialog('Delete this chat?', '“' + (c.title || 'New chat') + '” is removed from this browser. This cannot be undone.', 'Delete chat', async () => {
      c.deleted = true; // before stopping the answer, so its last save is skipped
      if (c === chat.cur && chat.sending) chat.abort && chat.abort.abort();
      chat.convs = chat.convs.filter(x => x !== c);
      await ChatDB.del(c.id); // also for a private chat, in case a copy exists
      if (c === chat.cur) newConv();
      drawThread(); drawList(); el.sync();
      toast('Chat deleted');
    });
  }
  function wipe() {
    confirmDialog('Delete all saved chats?', 'Every saved chat is removed from this browser. This cannot be undone.', 'Delete all', async () => {
      for (const c of chat.convs) if (!c.private) c.deleted = true;
      const curGone = chat.cur && !chat.cur.private;
      if (curGone) chat.cur.deleted = true;
      if (curGone && chat.sending) chat.abort && chat.abort.abort();
      await ChatDB.clear();
      chat.convs = chat.convs.filter(c => c.private);
      if (curGone) newConv();
      drawThread(); drawList(); el.sync();
      toast('All saved chats deleted');
    });
  }
  priv.addEventListener('change', () => {
    chat.private = priv.checked;
    try { localStorage.setItem('chatPrivate', chat.private ? '1' : '0'); } catch { /* not remembered */ }
    // The switch decides how new chats are kept. A chat that already has
    // messages keeps the way it was started, so nothing is saved or dropped by surprise.
    if (chat.cur && chat.cur.messages.length) {
      if (chat.sending) { priv.checked = chat.private = !chat.private; return toast('Wait for the answer or stop it first.', true); }
      newConv(); drawThread(); drawList();
      toast(chat.private ? 'New private chat started. The earlier chat stays saved.' : 'New saved chat started.');
    } else if (chat.cur) {
      // An empty chat that was used before (emptied by Edit) may have had a
      // stored copy, so it is replaced by a fresh one, not relabelled.
      if (chat.convs.includes(chat.cur)) { chat.convs = chat.convs.filter(x => x !== chat.cur); ChatDB.del(chat.cur.id).catch(() => {}); newConv(); drawThread(); drawList(); }
      else chat.cur.private = chat.private;
    }
    el.sync();
  });

  // ----- messages -----
  const onCopy = async (code, btn) => {
    try { await navigator.clipboard.writeText(code); btn.textContent = 'Copied'; }
    catch { btn.textContent = 'Could not copy'; }
    setTimeout(() => { btn.textContent = 'Copy code'; }, 1600);
  };
  function fillAnswer(body, m) {
    const kids = [];
    if (m.reasoning) {
      const d = h('details', { class: 'think' }, h('summary', {}, m.pending && !m.content ? 'Thinking…' : 'Thinking'), h('div', { class: 'think-body' }, m.reasoning));
      if (m.pending && !m.content) d.open = true;
      kids.push(d);
    }
    if (m.content) { const md = h('div', { class: 'md' }); md.append(MD.render(m.content, { onCopy })); kids.push(md); }
    else if (m.pending && !m.reasoning) kids.push(h('div', { class: 'typing', 'aria-label': 'Waiting for the answer' }, h('i'), h('i'), h('i')));
    else if (!m.pending && !m.error && !m.reasoning) kids.push(h('div', { class: 'muted' }, m.stopped ? '(stopped before any text)' : '(empty answer)'));
    if (m.error) kids.push(h('div', { class: 'msg-error', role: 'alert' }, m.error));
    body.replaceChildren(...kids);
  }
  function metaText(m) {
    const parts = [];
    if (m.by) parts.push('Answered by ' + memberName(m.by, m.group) + (m.group && m.by !== 'local' ? ' in ' + groupNameOf(m.group) : ''));
    if (m.secs != null) parts.push(m.secs < 0.1 ? 'under 0.1 s' : m.secs.toFixed(1) + ' s');
    if (m.tokens) parts.push(count(m.tokens) + ' tokens');
    if (m.tps) parts.push(m.tps.toFixed(0) + ' tokens per second');
    if (m.stopped) parts.push('stopped');
    return parts.join(', ');
  }
  function messageEl(m, i) {
    const msgs = chat.cur.messages;
    if (m.role === 'user') {
      return h('div', { class: 'turn user' },
        h('div', { class: 'msg user' },
          m.images && m.images.length ? h('div', { class: 'pics' }, m.images.map(src => { const b = h('button', { class: 'pic', 'aria-label': 'Open picture', onclick: () => showPicture(src) }); const im = h('img', { alt: '' }); im.src = src; b.append(im); return b; })) : null,
          m.content),
        h('div', { class: 'msg-acts' },
          h('button', { class: 'btn quiet small', onclick: () => copy(m.content, 'Message') }, 'Copy'),
          h('button', { class: 'btn quiet small', title: 'Put this message back in the box and remove what came after it', onclick: () => edit(i) }, 'Edit')));
    }
    const body = h('div', { class: 'msg-body' });
    fillAnswer(body, m);
    const meta = h('span', { class: 'msg-meta' }, metaText(m));
    const turn = h('div', { class: 'turn assistant' },
      h('div', { class: 'msg assistant' }, body),
      h('div', { class: 'msg-acts' }, meta,
        !m.pending && m.content && h('button', { class: 'btn quiet small', onclick: () => copy(m.content, 'Answer') }, 'Copy'),
        !m.pending && i === msgs.length - 1 && h('button', { class: 'btn quiet small', title: 'Ask the model again for this answer', onclick: regenerate }, 'Try again')));
    turn.body = body; turn.meta = meta;
    return turn;
  }
  function drawThread() {
    const c = chat.cur;
    if (!c.messages.length) {
      const any = usable().length;
      thread.replaceChildren(h('div', { class: 'hello' },
        h('h3', {}, any ? 'Ask something' : 'No model is ready'),
        h('p', { class: 'muted' }, any ? 'Answers can include formatted text, tables and code you can copy.' : 'Load a model on the Models page, or wait for a group member to load one.')));
      return;
    }
    thread.replaceChildren(...c.messages.map(messageEl));
  }

  // ----- composer -----
  function drawTray() {
    tray.replaceChildren(...chat.pending.map((src, i) => {
      const im = h('img', { alt: 'Picture ' + (i + 1) }); im.src = src;
      return h('div', { class: 'tray-pic' }, im, h('button', { class: 'tray-x', title: 'Remove this picture', 'aria-label': 'Remove picture ' + (i + 1), onclick: () => { chat.pending.splice(i, 1); drawTray(); } }, icon('close')));
    }));
    tray.hidden = !chat.pending.length;
  }
  async function addFiles(files) {
    for (const f of files) {
      if (chat.pending.length >= MAX_IMAGES) { toast('A message can carry at most ' + MAX_IMAGES + ' pictures.', true); break; }
      try { chat.pending.push(await readImage(f)); } catch (e) { toast(e.message, true); }
    }
    drawTray();
  }
  attach.addEventListener('click', () => file.click());
  file.addEventListener('change', () => { addFiles([...file.files]); file.value = ''; });
  input.addEventListener('paste', e => {
    const pics = [...(e.clipboardData ? e.clipboardData.files : [])].filter(f => f.type.startsWith('image/'));
    if (!pics.length) return;
    e.preventDefault();
    if (attach.disabled) return toast('Pictures can be sent only to a model on this computer.', true);
    addFiles(pics);
  });
  const grow = () => { input.style.height = 'auto'; input.style.height = Math.min(input.scrollHeight, 220) + 'px'; };
  input.addEventListener('input', grow);
  input.addEventListener('keydown', e => {
    if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) { e.preventDefault(); submit(); }
    if (e.key === 'Escape' && chat.sending) chat.abort && chat.abort.abort();
  });
  send.addEventListener('click', () => { if (chat.sending) chat.abort && chat.abort.abort(); else submit(); });

  const setSending = on => {
    chat.sending = on;
    send.replaceChildren(icon(on ? 'stop' : 'send'));
    send.title = on ? 'Stop' : 'Send'; send.setAttribute('aria-label', send.title);
    send.classList.toggle('primary', !on);
    el.sync();
  };

  function submit() {
    const text = input.value.trim();
    if (!chat.cur || (!text && !chat.pending.length) || chat.sending || !select.value) return;
    const c = chat.cur;
    const m = { role: 'user', content: text };
    if (chat.pending.length) m.images = chat.pending.slice();
    c.messages.push(m);
    if (!c.title) c.title = (text || 'Picture').replace(/\s+/g, ' ').slice(0, 60);
    c.model = select.value;
    input.value = ''; grow();
    chat.pending = []; drawTray();
    answer();
  }
  function regenerate() {
    const msgs = chat.cur.messages;
    if (chat.sending || !msgs.length || msgs[msgs.length - 1].role !== 'assistant') return;
    msgs.pop();
    answer();
  }
  function edit(i) {
    if (chat.sending) return toast('Wait for the answer or stop it first.', true);
    const c = chat.cur, m = c.messages[i];
    input.value = m.content; grow();
    chat.pending = (m.images || []).slice(); drawTray();
    c.messages.length = i;
    saveConv(c).then(drawList);
    drawThread();
    input.focus();
  }

  function payload(c, model) {
    const out = [];
    if (c.system && c.system.trim()) out.push({ role: 'system', content: c.system.trim() });
    for (const m of c.messages) {
      if (m.role === 'assistant') { if (m.content) out.push({ role: 'assistant', content: m.content }); continue; }
      if (m.images && m.images.length) {
        out.push({ role: 'user', content: [...(m.content ? [{ type: 'text', text: m.content }] : []), ...m.images.map(url => ({ type: 'image_url', image_url: { url } }))] });
      } else out.push({ role: 'user', content: m.content });
    }
    const body = { model, stream: true, stream_options: { include_usage: true }, messages: out };
    if (c.temperature != null) body.temperature = c.temperature;
    if (c.maxTokens != null) body.max_tokens = c.maxTokens;
    return JSON.stringify(body);
  }

  async function answer() {
    const c = chat.cur;
    const reply = { role: 'assistant', content: '', pending: true };
    // Read the model once: the same value is checked and sent.
    const model = select.value;
    const hasPics = c.messages.some(m => m.images && m.images.length);
    const body = payload(c, model);
    c.messages.push(reply);
    drawThread(); drawList();
    await saveConv(c); drawList();
    const turn = thread.lastElementChild;
    turn.scrollIntoView({ block: 'end' });

    // The group comes from the chat itself, not from what the page shows.
    const grp = c.group || '';
    const picsToPeer = hasPics && !(usable(grp).find(m => m.name === model) || {}).local;
    // The node enforces it too: a chat with pictures is sent with the
    // local-only routing rule, so the node itself refuses to pass it to a member.
    const hd = headers(true);
    if (hasPics) hd[state.cfg.header_prefix + 'Route'] = 'local-only';
    // The node enforces the group too: a request that names a group is
    // answered here or by a member of that group, never by another group.
    if (grp) hd[state.cfg.header_prefix + 'Group'] = grp;
    chat.abort = new AbortController();
    setSending(true);
    const started = performance.now();
    let firstToken = 0, queued = false;
    let cost = 0; // how long the last redraw took
    const paint = () => {
      if (queued) return;
      queued = true;
      const draw = () => requestAnimationFrame(() => {
        queued = false;
        if (chat.cur !== c || !turn.isConnected) return;
        // Follow the answer down only while the reader is at the bottom.
        const atEnd = window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 90;
        const t = performance.now();
        fillAnswer(turn.body, reply);
        cost = performance.now() - t;
        if (atEnd) window.scrollTo(0, document.documentElement.scrollHeight);
      });
      // A long or awkward answer is redrawn less often, so the page stays usable.
      if (cost > 25) setTimeout(draw, cost * 8); else draw();
    };
    try {
      if (picsToPeer) throw new Error('This chat contains pictures, and pictures can be sent only to a model on this computer. Choose a model marked “this computer”.');
      if (body.length > MAX_SEND_BYTES) throw new Error('This chat is too large to send (pictures count the most). Start a new chat or attach smaller pictures.');
      const r = await fetch('/v1/chat/completions', { method: 'POST', headers: hd, signal: chat.abort.signal, body });
      if (!r.ok) {
        const j = await r.json().catch(() => null);
        if (ownRefusal(r, j)) { signedOut(); throw new Error('This page is no longer signed in.'); }
        throw new Error((j && j.error && j.error.message) || 'The request failed (' + r.status + ').');
      }
      reply.by = r.headers.get(state.cfg.header_prefix + 'Served-By') || '';
      reply.group = r.headers.get(state.cfg.header_prefix + 'Served-Group') || '';
      turn.meta.textContent = metaText(reply);
      const rd = r.body.getReader(), dec = new TextDecoder();
      let buf = '';
      for (;;) {
        const { value, done } = await rd.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        let i;
        while ((i = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, i).trim(); buf = buf.slice(i + 1);
          if (!line.startsWith('data:')) continue;
          const data = line.slice(5).trim();
          if (data === '[DONE]') continue;
          let j; try { j = JSON.parse(data); } catch { continue; }
          if (j.error) throw new Error(j.error.message || 'The answer was interrupted.');
          if (j.usage && j.usage.completion_tokens) reply.tokens = j.usage.completion_tokens;
          if (j.timings && j.timings.predicted_per_second) reply.tps = j.timings.predicted_per_second;
          const d = j.choices && j.choices[0] && j.choices[0].delta;
          if (!d) continue;
          if (typeof d.reasoning_content === 'string' && d.reasoning_content) { reply.reasoning = (reply.reasoning || '') + d.reasoning_content; paint(); }
          if (typeof d.content === 'string' && d.content) {
            if (!firstToken) firstToken = performance.now();
            reply.content += d.content; paint();
          }
        }
      }
    } catch (e) {
      if (e.name === 'AbortError') reply.stopped = true;
      else reply.error = e.message + (hasPics && !picsToPeer ? ' This chat contains pictures; a model that only reads text refuses them.' : '');
    }
    const now = performance.now();
    reply.secs = (now - started) / 1000;
    if (!reply.tps && reply.tokens > 1 && firstToken && now - firstToken > 200) reply.tps = reply.tokens / ((now - firstToken) / 1000);
    delete reply.pending;
    if (reply.content) state.chatAnswered = true;
    chat.abort = null;
    await saveConv(c);
    setSending(false);
    if (chat.cur === c) { const y = window.scrollY; drawThread(); window.scrollTo(0, y); }
    drawList();
  }

  // ----- settings and export -----
  function openSettings() {
    const c = chat.cur;
    const sys = h('textarea', { id: 'set-system', rows: '5', placeholder: 'for example: Answer briefly. Use British spelling.' });
    sys.value = c.system || '';
    const temp = h('input', { type: 'number', id: 'set-temp', min: '0', max: '2', step: '0.1', placeholder: 'model default', inputmode: 'decimal' });
    temp.value = c.temperature ?? '';
    const max = h('input', { type: 'number', id: 'set-max', min: '1', max: '100000', step: '1', placeholder: 'no limit of your own', inputmode: 'numeric' });
    max.value = c.maxTokens ?? '';
    const keep = h('input', { type: 'checkbox', id: 'set-keep', checked: true });
    const dlg = h('dialog', { 'aria-labelledby': 'set-title' }, h('div', { class: 'dlg' },
      h('h2', { id: 'set-title' }, 'Settings for this chat'),
      labelled('Instructions for the model', sys, 'Sent before your messages in this chat. The computer that runs the model can read them.'),
      h('div', { class: 'formrow' },
        labelled('Creativity (temperature)', temp, '0 is most predictable, 2 is most varied.'),
        labelled('Longest answer, in tokens', max, 'The owner of the model may set a lower limit.')),
      h('label', { class: 'check' }, keep, 'Use these for new chats too'),
      h('div', { class: 'dlg-foot' },
        h('button', { class: 'btn', onclick: () => dlg.close() }, 'Cancel'),
        h('button', { class: 'btn primary', onclick: async () => {
          const t = temp.value === '' ? null : Math.max(0, Math.min(2, +temp.value));
          const mx = max.value === '' ? null : Math.max(1, Math.min(100000, Math.round(+max.value)));
          if (Number.isNaN(t) || Number.isNaN(mx)) return toast('Use numbers for creativity and answer length.', true);
          c.system = sys.value; c.temperature = t; c.maxTokens = mx;
          if (keep.checked) { try { localStorage.setItem('chatDefaults', JSON.stringify({ system: c.system, temperature: t, maxTokens: mx })); } catch { /* not remembered */ } }
          if (c.messages.length) await saveConv(c);
          dlg.close(); toast('Settings saved');
        } }, 'Save settings'))));
    dlg.addEventListener('close', () => dlg.remove());
    document.body.append(dlg);
    dlg.showModal();
  }
  function exportConv() {
    const c = chat.cur;
    if (!c.messages.length) return toast('There is nothing to save yet.', true);
    const lines = ['# ' + (c.title || 'Chat'), ''];
    if (c.system && c.system.trim()) lines.push('**Instructions:** ' + c.system.trim(), '');
    for (const m of c.messages) {
      lines.push(m.role === 'user' ? '## You' : '## ' + (c.model || 'Model'), '');
      if (m.images && m.images.length) lines.push('_(' + m.images.length + (m.images.length === 1 ? ' picture' : ' pictures') + ' attached, not included in this file)_', '');
      lines.push(m.content || (m.error ? '_Error: ' + m.error + '_' : ''), '');
    }
    const url = URL.createObjectURL(new Blob([lines.join('\n')], { type: 'text/markdown' }));
    const a = h('a', { href: url, download: 'chat-' + new Date(c.created).toISOString().slice(0, 10) + '.md' });
    document.body.append(a); a.click(); a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 5000);
    toast('Chat saved as a file in your downloads');
  }

  // shareConv sends this chat to a group's room or to one member, as
  // messages on the Messages page. Only the text goes: no pictures, no
  // instructions, no settings.
  function shareConv() {
    const c = chat.cur;
    if (chat.sending) return toast('Wait for the answer or stop it first.', true);
    let pics = 0;
    const parts = c.messages.filter(m => !m.pending).map(m => {
      const n = (m.images && m.images.length) || 0;
      pics += n;
      return { role: m.role === 'user' ? 'user' : 'model', text: [m.content || '', n ? '[' + n + (n === 1 ? ' picture' : ' pictures') + ' not shared]' : ''].filter(Boolean).join('\n') };
    }).filter(p => p.text.trim());
    if (!parts.length) return toast('There is nothing to share yet.', true);
    if (!inGroup()) return toast('Create a group or join one first: a chat is shared with group members.', true);
    const gs = groups();
    const gsel2 = h('select', { id: 'share-group' }, ...gs.map(g => h('option', { value: g.group_id }, groupLabel(g))));
    gsel2.value = (cur() || gs[0]).group_id;
    const to = h('select', { id: 'share-to' });
    const fill = () => {
      const g = groupById(gsel2.value);
      to.replaceChildren(h('option', { value: 'room' }, 'Everyone in ' + groupLabel(g)),
        ...(g.members || []).filter(m => !m.self).map(m => h('option', { value: m.peer_id }, memberName(m.peer_id, g.group_id) + ' only')));
    };
    gsel2.addEventListener('change', fill);
    fill();
    const dlg = h('dialog', { 'aria-labelledby': 'share-title' }, h('form', { class: 'dlg', onsubmit: async e => {
      e.preventDefault();
      try {
        const r = await api('POST', '/admin/notes/share', { group: gsel2.value, to: to.value, title: c.title || 'Chat', parts });
        dlg.close();
        toast('Chat shared as ' + r.messages + (r.messages === 1 ? ' message' : ' messages') + '. See Messages.');
      } catch (err) { toast(err.message, true); }
    } },
      h('h2', { id: 'share-title' }, 'Share this chat'),
      gs.length > 1 ? labelled('Group', gsel2) : null,
      labelled('Send to', to),
      h('p', { class: 'muted' }, 'The text of “' + (c.title || 'Chat') + '” is sent as messages: what you wrote and what the model answered. '
        + (pics ? 'Pictures are not sent. ' : '') + 'Everyone who receives it keeps a copy, so it cannot be taken back.'
        + (c.private ? ' This is a private chat: it is not saved here, but the copies you send are kept by those who receive them.' : '')),
      h('div', { class: 'dlg-foot' },
        h('button', { class: 'btn', type: 'button', onclick: () => dlg.close() }, 'Cancel'),
        h('button', { class: 'btn primary', type: 'submit' }, 'Share'))));
    showDialog(dlg);
  }

  loadChat().then(() => { drawThread(); drawList(); drawTray(); el.sync(); });
  drawTray();
  return el;
}
