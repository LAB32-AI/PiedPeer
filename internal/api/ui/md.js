'use strict';
// Markdown for chat answers, written straight to DOM nodes.
//
// A model's answer is untrusted text. This renderer never builds an HTML
// string: every piece of the answer ends up in a text node, so markup in the
// answer is shown, not run. Links open only http, https and mailto addresses.
// Pictures are shown only when the answer carries the picture itself (a data
// address); a picture address on another server is never loaded, because
// loading it would tell that server who is reading.

const MD = (() => {
  const el = (tag, cls, ...kids) => {
    const e = document.createElement(tag);
    if (cls) e.className = cls;
    for (const k of kids) if (k != null) e.append(k);
    return e;
  };

  // ---------- inline ----------

  // Limits that keep a hostile or broken answer from freezing the page.
  const MAX_INLINE = 4000;   // longest line that gets inline formatting
  const MAX_SPAN = 600;      // longest link text or address
  const MAX_TEXT = 400000;   // longest answer that gets any formatting
  const MAX_SEP = 400;       // longest line tested as a table separator
  const MAX_LINES = 20000;   // most lines that get any formatting
  const MAX_COLS = 64;       // most columns in a table
  const MAX_CELLS = 20000;   // most table cells in one answer (a caller may set less: maxCells)

  const SAFE_LINK = /^(https?:\/\/|mailto:)[^\s]+$/i;
  const DATA_IMAGE = /^data:image\/(png|jpeg|gif|webp);base64,[A-Za-z0-9+/=]+$/;
  const PUNCT = /[!-/:-@[-`{-~]/;

  function link(href, parent) {
    const a = document.createElement('a');
    a.href = href;
    a.target = '_blank';
    a.rel = 'noopener noreferrer nofollow';
    a.title = href;
    parent.append(a);
    return a;
  }

  // closing finds the end of a delimiter run that can close emphasis.
  function closing(s, from, mark) {
    let i = from;
    for (;;) {
      i = s.indexOf(mark, i);
      if (i < 0) return -1;
      if (s[i - 1] === '\\') { i += 1; continue; }
      const before = s[i - 1], after = s[i + mark.length];
      if (before && !/\s/.test(before) && !(mark.length === 1 && (after === mark || before === mark))) {
        if (mark[0] !== '_' || !after || !/\w/.test(after)) return i;
      }
      i += mark.length;
    }
  }

  // bracket finds the matching close bracket, allowing nested pairs.
  function bracket(s, open, a, b) {
    let depth = 0;
    const stop = Math.min(s.length, open + MAX_SPAN);
    for (let i = open; i < stop; i++) {
      if (s[i] === '\\') { i++; continue; }
      if (s[i] === a) depth++;
      else if (s[i] === b && --depth === 0) return i;
    }
    return -1;
  }

  function inline(s, parent, depth = 0) {
    // Formatting marks are matched by scanning ahead, which is slow on very
    // long lines. An answer is untrusted, so such a line is shown as it is.
    if (s.length > MAX_INLINE) { parent.append(s); return; }
    let text = '';
    // Once a mark has no closer in the rest of this text, later ones have
    // none either; remembering that keeps the scan linear.
    const noCloser = {};
    const flush = () => { if (text) { parent.append(text); text = ''; } };
    for (let i = 0; i < s.length;) {
      const c = s[i];
      if (c === '\\' && i + 1 < s.length && PUNCT.test(s[i + 1])) { text += s[i + 1]; i += 2; continue; }
      if (c === '`') {
        let n = 1;
        while (s[i + n] === '`') n++;
        const fence = '`'.repeat(n);
        let j = s.indexOf(fence, i + n);
        while (j >= 0 && s[j + n] === '`') { // a longer run is not our closer
          let k = j; while (s[k] === '`') k++;
          j = s.indexOf(fence, k);
        }
        if (j >= 0) {
          flush();
          parent.append(el('code', null, s.slice(i + n, j).replace(/^ (.*) $/, '$1')));
          i = j + n; continue;
        }
        text += fence; i += n; continue;
      }
      if (depth < 6 && !noCloser[']'] && (c === '[' || (c === '!' && s[i + 1] === '['))) {
        if (s.indexOf('](', i) < 0) noCloser[']'] = true;
        const open = c === '!' ? i + 1 : i;
        const close = bracket(s, open, '[', ']');
        if (close > 0 && s[close + 1] === '(') {
          const end = bracket(s, close + 1, '(', ')');
          if (end > 0) {
            const label = s.slice(open + 1, close);
            const target = s.slice(close + 2, end).trim().replace(/\s+["'(].*$/, '').replace(/^<(.*)>$/, '$1');
            flush();
            if (c === '!') {
              if (DATA_IMAGE.test(target) && target.length < 8e6) {
                const img = el('img', 'md-img');
                img.src = target; img.alt = label;
                parent.append(img);
              } else {
                parent.append(el('span', 'md-noimg', '[picture not loaded: ' + (label || 'no description') + ']'));
              }
            } else if (SAFE_LINK.test(target)) {
              inline(label, link(target, parent), depth + 1);
            } else {
              parent.append(s.slice(i, end + 1));
            }
            i = end + 1; continue;
          }
        }
      }
      if (depth < 6 && (c === '*' || c === '_' || c === '~')) {
        const two = s[i + 1] === c;
        const mark = c === '~' ? (two ? '~~' : '') : (two ? c + c : c);
        const prev = s[i - 1], next = s[i + mark.length];
        const canOpen = mark && next && !/\s/.test(next) && !(c === '_' && prev && /\w/.test(prev));
        if (canOpen && !noCloser[mark]) {
          const j = closing(s, i + mark.length + 1, mark);
          if (j < 0) noCloser[mark] = true;
          if (j > 0) {
            flush();
            const node = el(mark === '~~' ? 'del' : mark.length === 2 ? 'strong' : 'em');
            inline(s.slice(i + mark.length, j), node, depth + 1);
            parent.append(node);
            i = j + mark.length; continue;
          }
        }
        text += mark || c; i += (mark || c).length; continue;
      }
      if (c === 'h' || c === 'H') {
        const m = /^https?:\/\/[^\s<>"'`]+/i.exec(s.slice(i, i + 2048));
        if (m && !(s[i - 1] && /\w/.test(s[i - 1]))) {
          let url = m[0].replace(/[.,;:!?*_~]+$/, '');
          while (url.endsWith(')') && url.split('(').length <= url.split(')').length - 1) url = url.slice(0, -1);
          flush();
          link(url, parent).append(url);
          i += url.length; continue;
        }
      }
      text += c; i++;
    }
    flush();
  }

  // ---------- code highlighting ----------
  // A light, generic colouring: comments, strings, numbers and common
  // keywords. It is a reading aid, not a parser.

  const KEYWORDS = new Set(('abstract and as assert async await break case catch class const continue def default defer del do elif else end enum except export ' +
    'extends extern final finally fn for from func function go goto if impl implements import in interface is lambda let loop match mod module mut namespace new ' +
    'not or package pass private protected pub public raise return select self static struct super switch then this throw trait try type typeof union unless ' +
    'until use using var void when where while with yield true false null nil none None True False undefined int string bool float double char long short byte ' +
    'echo fi done esac local elseif begin create table insert into values update set delete drop alter index primary key join left right inner outer on group by order having limit').split(' '));
  const STYLE = {};
  for (const l of 'js javascript jsx mjs ts typescript tsx go golang rust rs c h cpp c++ cc hpp java kotlin kt swift php cs csharp scala dart zig json jsonc json5 css scss less proto protobuf groovy objc'.split(' ')) STYLE[l] = 'slash';
  for (const l of 'python py bash sh shell zsh fish console yaml yml toml ruby rb r perl pl dockerfile docker makefile make ini conf cfg powershell ps1 elixir ex nim julia jl tcl nix gitignore env'.split(' ')) STYLE[l] = 'hash';
  for (const l of 'sql psql mysql sqlite lua haskell hs ada elm'.split(' ')) STYLE[l] = 'dash';
  for (const l of 'html xml svg vue htm xhtml'.split(' ')) STYLE[l] = 'tags';
  const COMMENT = {
    slash: '\\/\\/[^\\n]*|\\/\\*[\\s\\S]*?(?:\\*\\/|$)',
    hash: '#[^\\n]*',
    dash: '--[^\\n]*|\\/\\*[\\s\\S]*?(?:\\*\\/|$)',
  };
  const REST = '("""[\\s\\S]*?(?:"""|$)|\'\'\'[\\s\\S]*?(?:\'\'\'|$)|"(?:\\\\.|[^"\\\\\\n])*"?|\'(?:\\\\.|[^\'\\\\\\n])*\'?|`(?:\\\\.|[^`\\\\])*`?)|(\\b\\d[\\d_]*(?:\\.\\d+)?(?:[eE][+-]?\\d+)?\\b|\\b0[xX][0-9a-fA-F_]+\\b)|([A-Za-z_$][\\w$]*)';
  const RX = {};
  for (const k of Object.keys(COMMENT)) RX[k] = new RegExp('(' + COMMENT[k] + ')|' + REST, 'g');
  RX.tags = /(<!--[\s\S]*?(?:-->|$))|("[^"\n]*"?|'[^'\n]*'?)|()(<\/?[A-Za-z][\w:-]*|\/?>)/g;

  function highlight(code, lang, parent) {
    const style = STYLE[(lang || '').toLowerCase()];
    if (!style || code.length > 60000) { parent.append(code); return; }
    const rx = RX[style];
    rx.lastIndex = 0;
    let last = 0, m;
    const span = (cls, t) => parent.append(el('span', cls, t));
    while ((m = rx.exec(code))) {
      if (m[0] === '') { rx.lastIndex++; continue; }
      let cls = null;
      if (m[1] != null) cls = 'tk-c';
      else if (m[2] != null) cls = 'tk-s';
      else if (style === 'tags') cls = 'tk-k';
      else if (m[3] != null) cls = 'tk-n';
      else if (KEYWORDS.has(m[4])) cls = 'tk-k';
      if (!cls) continue;
      if (m.index > last) parent.append(code.slice(last, m.index));
      span(cls, m[0]);
      last = m.index + m[0].length;
    }
    if (last < code.length) parent.append(code.slice(last));
  }

  function codeBlock(code, lang, onCopy) {
    const name = (lang || '').replace(/[^\w+#.-]/g, '').slice(0, 24);
    const copy = el('button', 'md-copy', 'Copy code');
    copy.type = 'button';
    copy.addEventListener('click', () => onCopy && onCopy(code, copy));
    const body = el('code');
    highlight(code, name, body);
    const pre = el('pre', null, body);
    pre.tabIndex = 0; // lets the keyboard scroll a wide block
    return el('div', 'md-code', el('div', 'md-code-head', el('span', null, name || 'code'), copy), pre);
  }

  // ---------- blocks ----------

  const FENCE = /^ {0,3}(`{3,}|~{3,})\s*([^\s`]*)/;
  const HEADING = /^ {0,3}(#{1,6})[ \t]([\s\S]*)$/;
  const RULE = /^ {0,3}([-*_])( *\1){2,} *$/;
  const QUOTE = /^ {0,3}> ?/;
  const ITEM = /^([ \t]*)([-*+]|\d{1,9}[.)])(?:[ \t]|$)([\s\S]*)$/;
  const TABLE_SEP_RX = /^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$/;
  const TABLE_SEP = { test: l => l.length <= MAX_SEP && TABLE_SEP_RX.test(l) };

  function cells(line) {
    const out = [];
    let cur = '', tick = false;
    const s = line.trim().replace(/^\|/, '').replace(/\|$/, '');
    for (let i = 0; i < s.length; i++) {
      if (s[i] === '\\' && s[i + 1] === '|') { cur += '|'; i++; continue; }
      if (s[i] === '`') tick = !tick;
      if (s[i] === '|' && !tick) { out.push(cur.trim()); cur = ''; continue; }
      cur += s[i];
    }
    out.push(cur.trim());
    return out;
  }
  const indentOf = l => /^\s*/.exec(l)[0].replace(/\t/g, '    ').length;
  const startsBlock = (l, next) => FENCE.test(l) || HEADING.test(l) || RULE.test(l) || QUOTE.test(l) || ITEM.test(l) ||
    (l.includes('|') && next != null && TABLE_SEP.test(next) && next.includes('-'));

  function blocks(lines, parent, opt, depth = 0) {
    for (let i = 0; i < lines.length;) {
      const line = lines[i];
      if (!line.trim()) { i++; continue; }
      let m;
      if ((m = FENCE.exec(line))) {
        const mark = m[1], pad = indentOf(line);
        const end = new RegExp('^ {0,3}' + mark[0] + '{' + mark.length + ',}\\s*$');
        const body = [];
        i++;
        while (i < lines.length && !end.test(lines[i])) { body.push(lines[i].slice(Math.min(pad, indentOf(lines[i])))); i++; }
        i++; // the closing fence; missing while the answer is still arriving
        parent.append(codeBlock(body.join('\n'), m[2], opt.onCopy));
        continue;
      }
      if ((m = HEADING.exec(line))) {
        const hd = el('h' + Math.min(6, m[1].length + 2), 'md-h');
        // Drop closing hashes ("## Title ##") without a backtracking pattern.
        let t = m[2].trim(), e = t.length;
        while (e > 0 && t[e - 1] === '#') e--;
        if (e < t.length && (e === 0 || t[e - 1] === ' ')) t = t.slice(0, e).trimEnd();
        inline(t, hd);
        parent.append(hd); i++; continue;
      }
      if (RULE.test(line)) { parent.append(el('hr')); i++; continue; }
      if (QUOTE.test(line) && depth < 8) {
        const inner = [];
        while (i < lines.length && lines[i].trim() && (QUOTE.test(lines[i]) || !startsBlock(lines[i], lines[i + 1]))) { inner.push(lines[i].replace(QUOTE, '')); i++; }
        const q = el('blockquote');
        blocks(inner, q, opt, depth + 1);
        parent.append(q); continue;
      }
      if ((m = ITEM.exec(line)) && depth < 8) {
        const base = indentOf(line), ordered = /\d/.test(m[2]);
        const list = el(ordered ? 'ol' : 'ul');
        if (ordered && parseInt(m[2], 10) !== 1) list.start = parseInt(m[2], 10);
        while (i < lines.length) {
          const im = ITEM.exec(lines[i]);
          if (!im || indentOf(lines[i]) !== base || /\d/.test(im[2]) !== ordered) break;
          const width = base + im[2].length + 1;
          const inner = [im[3].replace(/^[ \t]+/, '')];
          i++;
          while (i < lines.length) {
            const l = lines[i];
            if (!l.trim()) {
              // A blank line stays in the item only if indented text follows.
              // Look at each run of blank lines once, however long it is.
              let j = i; while (j < lines.length && !lines[j].trim()) j++;
              if (j < lines.length && indentOf(lines[j]) > base) { inner.push(''); i = j; continue; }
              break;
            }
            const ind = indentOf(l);
            if (ind <= base && (ITEM.test(l) || startsBlock(l, lines[i + 1]))) break;
            if (ind <= base && !inner[inner.length - 1].trim()) break;
            inner.push(ind >= width ? l.replace(/\t/g, '    ').slice(width) : l.trimStart());
            i++;
          }
          const li = el('li');
          const task = /^\[([ xX])\]\s+/.exec(inner[0]);
          if (task) {
            const box = el('input');
            box.type = 'checkbox'; box.disabled = true; box.checked = task[1] !== ' ';
            li.className = 'md-task';
            li.append(box);
            inner[0] = inner[0].slice(task[0].length);
          }
          const tmp = document.createDocumentFragment();
          blocks(inner, tmp, opt, depth + 1);
          // One plain paragraph is written without the wrapper, as a tight item.
          if (tmp.childNodes.length && tmp.firstChild.nodeName === 'P') {
            const p = tmp.firstChild;
            while (p.firstChild) li.append(p.firstChild);
            p.remove();
          }
          li.append(tmp);
          list.append(li);
          while (i < lines.length && !lines[i].trim()) i++;
        }
        parent.append(list); continue;
      }
      if (line.includes('|') && i + 1 < lines.length && TABLE_SEP.test(lines[i + 1]) && lines[i + 1].includes('-')) {
        const head = cells(line).slice(0, MAX_COLS);
        const align = cells(lines[i + 1]).map(c => (c.startsWith(':') && c.endsWith(':')) ? 'center' : c.endsWith(':') ? 'right' : '');
        const cell = (tag, text, n) => { const c = el(tag); if (align[n]) c.className = 'al-' + align[n]; inline(text, c); return c; };
        const tr = el('tr');
        head.forEach((t, n) => tr.append(cell('th', t, n)));
        const body = el('tbody');
        i += 2;
        opt.cells = (opt.cells || 0) + head.length;
        while (i < lines.length && lines[i].trim() && lines[i].includes('|')) {
          // Past the cell budget the rest of the table stays as plain lines.
          if ((opt.cells += head.length) > (opt.maxCells || MAX_CELLS)) break;
          const row = el('tr');
          const cs = cells(lines[i]);
          for (let n = 0; n < head.length; n++) row.append(cell('td', cs[n] || '', n));
          body.append(row); i++;
        }
        parent.append(el('div', 'md-table', el('table', null, el('thead', null, tr), body)));
        continue;
      }
      const para = el('p');
      let first = true;
      while (i < lines.length && lines[i].trim() && (first || !startsBlock(lines[i], lines[i + 1]))) {
        if (!first) para.append(el('br'));
        inline(lines[i].trim(), para);
        first = false; i++;
      }
      parent.append(para);
    }
  }

  // render returns the answer as DOM nodes. opt.onCopy(code, button) is
  // called when the reader copies a code block.
  function render(text, opt) {
    const root = document.createDocumentFragment();
    if (String(text).length > MAX_TEXT) { root.append(el('p', 'md-plain', String(text))); return root; }
    // U+2028 and U+2029 end a line for patterns, so treat them as line ends.
    const lines = String(text).replace(/\r\n?|[\u2028\u2029]/g, '\n').split('\n');
    if (lines.length > MAX_LINES) { root.append(el('p', 'md-plain', String(text))); return root; }
    blocks(lines, root, { ...(opt || {}), cells: 0 });
    return root;
  }

  return { render, isDataImage: s => DATA_IMAGE.test(s) };
})();
