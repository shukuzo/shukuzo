// The documentation's Markdown, shaped for reading. A hast plugin for Astro's
// Markdown processor:
//   - a fenced block becomes a box with its language, its lines marked and a
//     copy control (none for `text`, which is output): `sh` marks command
//     lines, continuations and comments; `sql` sets keywords heavier. Every
//     line wraps between its words, each wrapped line hanging under its
//     line's first character, or two further in;
//   - a `drawing NAME LABEL` block is a slot for the SVG drawings/NAME.svg,
//     served at /d/NAME.svg, with LABEL as its accessible name;
//   - `##` and `###` take GitHub-style ids and a link to themselves;
//   - a quote that opens with a bold Note or Warning becomes a callout;
//   - a table's cells carry their column's name, so a table of three or
//     more columns can set each row as a block where the column is narrow;
//   - inline code breaks only between its words, and a long path after a "/".
import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { bareSvg } from './drawing-svg.mjs';

// GitHub's heading slug: lower case, without punctuation or symbols, spaces
// as hyphens; a repeated slug takes -1, -2 and so on.
const slugOf = (text) =>
  text
    .toLowerCase()
    .replace(/[^\p{L}\p{M}\p{N}\p{Pc} -]/gu, '')
    .replace(/ /g, '-');

const el = (tagName, properties, children = []) => ({ type: 'element', tagName, properties, children });
const text = (value) => ({ type: 'text', value });
const span = (className, children) => el('span', { className: [className] }, children);

// ---- Code blocks -------------------------------------------------------------

// A shell line as [command, comment]: the comment starts at a "#" outside
// quotes, at the start of the line or after a space.
function shellComment(line) {
  let quote = '';
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (quote) {
      if (c === quote) quote = '';
      else if (c === '\\' && quote === '"') i++;
    } else if (c === "'" || c === '"') quote = c;
    else if (c === '\\') i++;
    else if (c === '#' && (i === 0 || /\s/.test(line[i - 1]))) return [line.slice(0, i), line.slice(i)];
  }
  return [line, ''];
}

function shellLines(lines) {
  let continued = false;
  return lines.map((line) => {
    const [command, comment] = shellComment(line);
    const kind = continued ? 'more' : command.trim() ? 'cmd' : 'note';
    continued = /\\\s*$/.test(command);
    const children = [];
    if (command) children.push(text(command));
    if (comment) children.push(span('comment', [text(comment)]));
    return span(`line ${kind}`, children);
  });
}

const sqlKeywords = new Set(
  (
    'SELECT FROM JOIN LEFT RIGHT INNER OUTER FULL CROSS ON USING AND OR NOT WHERE BETWEEN GROUP BY ORDER ' +
    'HAVING LIMIT OFFSET AS IS NULL IN LIKE ILIKE EXISTS DESC ASC DISTINCT ALL UNION EXCEPT INTERSECT WITH ' +
    'CASE WHEN THEN ELSE END OVER PARTITION TRUE FALSE CAST INTERVAL'
  ).split(' '),
);

// SQL as the home page's desk sets it: keywords heavier, byte literals and
// comments soft.
function sqlLine(line) {
  const children = [];
  const token = /(--.*$)|(X'[0-9a-fA-F…]*')|('(?:[^']|'')*'|"[^"]*")|([A-Za-z_][A-Za-z0-9_]*)|([^A-Za-z_'"X-]+|.)/g;
  let plain = '';
  const flush = () => {
    if (plain) children.push(text(plain));
    plain = '';
  };
  for (const [, comment, bytes, quoted, word, rest] of line.matchAll(token)) {
    if (comment) {
      flush();
      children.push(span('comment', [text(comment)]));
    } else if (bytes) {
      flush();
      children.push(span('bytes', [text(bytes)]));
    } else if (word && sqlKeywords.has(word)) {
      flush();
      children.push(el('b', {}, [text(word)]));
    } else plain += quoted ?? word ?? rest;
  }
  flush();
  return span('line', children);
}

const copied = new Set(['sh', 'sql', 'ini', 'json']);

// A line of code as words that wrap whole. A line breaks at its spaces. A run
// of non-space characters the browser might also break inside, after a hyphen,
// a slash or an ellipsis, or one long enough to need breaking, is one `w` that
// holds together, holding the pieces of any styled run it crosses.
const breaksInside = /[-–—/?!%|…}\])>+]./u;
const longWord = 20;
function words(children) {
  const out = [];
  let word = null;
  for (const child of children) {
    const styled = child.type === 'element' ? child : null;
    const value = styled ? styled.children.map((t) => t.value).join('') : child.value;
    for (const part of value.split(/(\s+)/)) {
      if (!part) continue;
      if (/^\s/.test(part)) {
        word = null;
        out.push(text(part));
        continue;
      }
      if (!word) out.push((word = span('w', [])));
      word.children.push(styled ? el(styled.tagName, styled.properties, [text(part)]) : text(part));
    }
  }
  return out.flatMap((node) => {
    if (node.type !== 'element') return [node];
    const whole = node.children.map((child) => (child.type === 'text' ? child.value : child.children[0].value)).join('');
    if (whole.length < longWord && !breaksInside.test(whole)) return node.children;
    node.children = keepEnd(node.children);
    return [node];
  });
}

// A word long enough to break, such as a hex literal, keeps its last eight
// characters and its closing punctuation together, so a quote or bracket is
// never left alone on a line.
const endLength = 8;
const closing = /[')\]}",;]*$/;
function keepEnd(children) {
  const value = (child) => (child.type === 'text' ? child.value : child.children.map((t) => t.value).join(''));
  const whole = children.map(value).join('');
  const keep = endLength + closing.exec(whole)[0].length;
  if (whole.length < keep + 12) return children;
  let at = whole.length - keep;
  const head = [];
  const tail = [];
  for (const child of children) {
    const own = value(child);
    const piece = (from, to) =>
      child.type === 'text' ? text(own.slice(from, to)) : el(child.tagName, child.properties, [text(own.slice(from, to))]);
    if (at >= own.length) head.push(child);
    else if (at <= 0) tail.push(child);
    else {
      head.push(piece(0, at));
      tail.push(piece(at));
    }
    at -= own.length;
  }
  return [...head, span('nb', tail)];
}

// A wrapped line hangs under its first character: past a command's drawn
// "$ ", or past its own indent; a line that is not a command or its
// continuation hangs two further in, so its wrap reads as one.
function hung(line, lang) {
  const indent = line.children[0]?.type === 'text' ? /^ */.exec(line.children[0].value)[0].length : 0;
  const kind = line.properties.className[0].split(' ')[1];
  const hang = indent + (lang === 'sh' && kind === 'more' ? 0 : 2);
  const style = hang === 2 ? {} : { style: `--hang:${hang}` };
  return el('span', { className: line.properties.className, ...style }, words(line.children));
}

function codeBlock(node, ctx) {
  const code = node.children.find((child) => child.type === 'element' && child.tagName === 'code');
  if (!code) return;
  const classes = [code.properties?.className ?? []].flat();
  const lang = (code.data?.lang ?? classes.find((c) => String(c).startsWith('language-'))?.slice(9) ?? 'text').toLowerCase();
  const lines = ctx.textContent(code).replace(/\n$/, '').split('\n');
  if (lang === 'drawing') return drawing(code.data?.meta ?? '');
  const marked = lang === 'sh' ? shellLines(lines) : lang === 'sql' ? lines.map(sqlLine) : lines.map((line) => span('line', [text(line)]));
  // Each line is a block of its own, so a long one wraps under itself.
  const body = marked.map((line) => hung(line, lang));
  const copy = copied.has(lang) ? [el('button', { type: 'button', className: ['copy'] }, [text('Copy')])] : [];
  return el('div', { className: ['code'], dataLang: lang }, [el('pre', {}, [...copy, el('code', {}, body)])]);
}

// ---- Drawings ------------------------------------------------------------------

// A ```drawing NAME LABEL block with an empty body is the drawing in
// src/content/docs/drawings/NAME.svg, set in the page as a slot of its
// proportions that the drawing fills once fetched (src/pages/d/[name].svg.ts),
// a labelled image.
const drawings = new URL('../content/docs/drawings/', import.meta.url);


function drawing(meta) {
  const [, name = '', label = ''] = /^(\S*)\s*(.*)$/.exec(meta.trim());
  if (!name || !label.trim())
    throw new Error(`A drawing block reads \`\`\`drawing NAME LABEL, with a file name and a label: got "${meta}".`);
  const file = new URL(`${name}.svg`, drawings);
  if (!existsSync(file)) throw new Error(`The drawing "${name}" has no file at src/content/docs/drawings/${name}.svg.`);
  const root = /^<svg\b[^>]*>/.exec(bareSvg(readFileSync(file, 'utf8')));
  if (!root) throw new Error(`src/content/docs/drawings/${name}.svg does not start with an <svg> element.`);
  const box = /\sviewBox="([^"]+)"/.exec(root[0]);
  if (!box) throw new Error(`src/content/docs/drawings/${name}.svg has no viewBox, which sets its proportions.`);
  const [, , w, h] = box[1].trim().split(/[\s,]+/);
  const slot = el('div', {
    className: ['drawing-slot'],
    dataDrawing: `/d/${name}.svg`,
    role: 'img',
    ariaLabel: label.trim(),
    style: `aspect-ratio:${w}/${h}`,
  });
  return el('figure', { className: ['drawing'] }, [slot]);
}

// ---- Headings ----------------------------------------------------------------

function heading(node, ctx) {
  const seen = (ctx.data.docsSlugs ??= new Map());
  const label = ctx.textContent(node).trim();
  const base = slugOf(label);
  let slug = base;
  while (seen.has(slug)) {
    seen.set(base, seen.get(base) + 1);
    slug = `${base}-${seen.get(base)}`;
  }
  seen.set(slug, 0);
  ctx.setProperty(node, 'id', slug);
  const anchor = el('a', { className: ['anchor'], href: `#${slug}`, ariaLabel: `Link to “${label}”` });
  ctx.wrapNode(node, el('div', { className: ['heading', node.tagName] }, [anchor]));
}

// ---- Callouts ----------------------------------------------------------------

function callout(node, ctx) {
  const first = node.children.find((child) => child.type === 'element');
  const lead = first?.tagName === 'p' && first.children.find((child) => child.type !== 'text' || child.value.trim());
  const kind = lead?.type === 'element' && lead.tagName === 'strong' ? ctx.textContent(lead).trim() : '';
  if (kind !== 'Note' && kind !== 'Warning') return;
  ctx.setField(node, 'tagName', 'div');
  ctx.setProperty(node, 'className', ['callout', kind.toLowerCase()]);
  ctx.setProperty(node, 'role', 'note');
}

// ---- Tables ------------------------------------------------------------------

// A table's cells carry their column's name. A table of three to five
// columns sets each row as a block where its column is narrow; one of six or
// more, too wide for any column, always does. A column of prose, with no
// code and cells of more than a few words, is marked `plain` and keeps a
// readable measure; the code beside it breaks instead.
const plainLength = 20;
function table(node, ctx) {
  const elements = (parent) => parent.children.filter((child) => child.type === 'element');
  const rows = elements(node).flatMap((section) => elements(section).map((row) => ({ section, cells: elements(row) })));
  const names = rows.find(({ section }) => section.tagName === 'thead')?.cells.map((cell) => ctx.textContent(cell).trim()) ?? [];
  const body = rows.filter(({ section }) => section.tagName === 'tbody');
  const hasCode = (cell) => JSON.stringify(cell).includes('"tagName":"code"');
  const plain = names.map((_, i) => {
    const cells = body.map(({ cells }) => cells[i]).filter(Boolean);
    return cells.every((cell) => !hasCode(cell)) && cells.some((cell) => ctx.textContent(cell).trim().length > plainLength);
  });
  for (const { cells } of body)
    cells.forEach((cell, i) => {
      if (names[i]) ctx.setProperty(cell, 'dataLabel', names[i]);
      if (plain[i]) ctx.setProperty(cell, 'className', ['plain']);
    });
  // A long name or number in a cell's text, such as a column name or a
  // balance, may break after an underscore or a comma.
  const open = (node) => {
    if (node.type === 'element' && node.tagName === 'code') return;
    if (!node.children?.some((child) => child.type === 'text' && /[^\s]{17,}/.test(child.value))) {
      node.children?.forEach(open);
      return;
    }
    ctx.setField(
      node,
      'children',
      node.children.flatMap((child) =>
        child.type === 'text' && /[^\s]{17,}/.test(child.value)
          ? child.value.split(/(?<=[_,])(?=\S)/).flatMap((piece, j) => [...(j ? [el('wbr', {})] : []), text(piece)])
          : [child],
      ),
    );
  };
  for (const { cells } of rows) cells.forEach(open);
  const form = names.length >= 6 ? ['wide'] : names.length >= 3 ? ['stacks'] : [];
  // A record's names take the width of the longest.
  const label = form[0] === 'wide' ? { style: `--label:${Math.max(...names.map((name) => name.length))}` } : {};
  ctx.wrapNode(node, el('div', { className: ['table', ...form], ...label }));
}

// ---- Inline code -------------------------------------------------------------

// Inline code breaks only between its words: a flag, a name or a short path
// stays whole. A longer word breaks after its slashes, and one without a
// slash wherever it must.
// A flag may break only after an inner hyphen, with at least four
// characters on each side, never after its leading "--". One of up to 24
// characters holds together wherever its column can widen (`flag`); a
// longer one, or any in a narrow table, uses those breaks.
function flag(word) {
  const pieces = word.split(/(?<=[^-]{3}-)(?=[^-]{4})/);
  if (pieces.length === 1) return [span('nb', [text(word)])];
  const children = pieces.flatMap((piece, j) => [...(j ? [el('wbr', {})] : []), span('nb', [text(piece)])]);
  return [span(word.length <= 24 ? 'flag' : 'flag-long', children)];
}

// Where a long code word may break: after a slash (not between two), a dot,
// an underscore, "::" or a hyphen inside a word.
const breaks = /(?<=\/(?!\/)|\.|_|::|\w-(?=\w))(?=.)/;

function inlineCode(node, ctx) {
  const parent = ctx.parent(node)?.tagName;
  if (parent === 'pre') return;
  // In a table cell any path breaks after its slashes and a word over 12
  // characters breaks where it must, so a column need not be as wide as its
  // longest code.
  const cell = parent === 'td';
  const long = cell ? 0 : 24;
  const short = cell ? 12 : 24;
  const whole = ctx.textContent(node);
  const words = whole.split(/( +)/);
  // Short code, such as `-l sync=info`, stays on one line in prose; in a
  // table cell its words may part.
  if (whole.length <= 16 && !(cell && words.length > 1) && !(cell && whole.includes('/')) && words.every((word, i) => i % 2 || word.length <= short)) {
    ctx.setProperty(node, 'className', ['nb']);
    return;
  }
  if (words.length === 1 && /^--?[A-Za-z]/.test(words[0])) {
    const [only] = flag(words[0]);
    ctx.setProperty(node, 'className', only.properties.className);
    ctx.setField(node, 'children', only.children);
    return;
  }
  if (words.length === 1 && (words[0].length <= long || !words[0].includes('/')) && words[0].length <= short) {
    ctx.setProperty(node, 'className', ['nb']);
    return;
  }
  // A long word with no place to break, such as a hash, breaks anywhere.
  if (words.length === 1 && !breaks.test(words[0]) && words[0].length > 24) {
    ctx.setProperty(node, 'className', ['long']);
    ctx.setField(node, 'children', keepEnd([text(words[0])]));
    return;
  }
  const children = words.flatMap((word, i) => {
    if (i % 2 || !word) return word ? [text(word)] : [];
    // A flag holds together up to 24 characters; a longer one breaks only
    // after an inner hyphen, with at least four characters on each side.
    if (/^--?[A-Za-z]/.test(word)) return flag(word);
    if (word.length <= long || (word.length <= short && !word.includes('/'))) return [span('nb', [text(word)])];
    // A long word breaks first after a slash, a dot, an underscore or "::",
    // and inside a piece only where nothing else fits.
    return word
      .split(breaks)
      .filter(Boolean)
      .flatMap((piece, j) => [...(j ? [el('wbr', {})] : []), piece.length <= short ? span('nb', [text(piece)]) : text(piece)]);
  });
  ctx.setField(node, 'children', children);
}

// ---- The plugin --------------------------------------------------------------

// The name carries a hash of this file and of the drawings, so a change to
// either changes Astro's config digest and the content store renders every
// page again.
const version = createHash('sha256')
  .update(readFileSync(fileURLToPath(import.meta.url)))
  .update(
    readdirSync(drawings)
      .filter((file) => file.endsWith('.svg'))
      .sort()
      .map((file) => file + readFileSync(new URL(file, drawings), 'utf8'))
      .join('\n'),
  )
  .digest('hex')
  .slice(0, 12);

export const docsMarkdown = {
  name: `docs-markdown ${version}`,
  element: [
    { filter: ['pre'], visit: codeBlock },
    { filter: ['h2', 'h3'], visit: heading },
    { filter: ['blockquote'], visit: callout },
    { filter: ['table'], visit: table },
    { filter: ['code'], visit: inlineCode },
  ],
};
