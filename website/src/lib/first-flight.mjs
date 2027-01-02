// Every page and every drawing arrives in one round trip. A server's first
// flight is ten TCP segments, about 14 KB with the headers, so each HTML file,
// its styles inline, must compress to no more than LIMIT bytes. After the
// build:
//   - a drawing drawn in several compositions becomes a shell and one part
//     per composition, fetched only where it shows (see split below);
//   - each file's styles lose the rules none of its elements can match, and
//     the keyframes no rule names: a rule stays while every class it names
//     appears in the file, in a drawing it takes in, or in a script;
//   - a file over LIMIT fails the build;
//   - every text file gets brotli (.br) and gzip (.gz) copies at their
//     strongest, for a server that sends files already compressed.
import { readFile, writeFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { brotliCompressSync, constants, gzipSync } from 'node:zlib';

export const LIMIT = 14_000;

const brotli = (bytes) =>
  brotliCompressSync(bytes, {
    params: {
      [constants.BROTLI_PARAM_QUALITY]: constants.BROTLI_MAX_QUALITY,
      [constants.BROTLI_PARAM_MODE]: constants.BROTLI_MODE_TEXT,
      [constants.BROTLI_PARAM_SIZE_HINT]: bytes.length,
    },
  });
const gzip = (bytes) => gzipSync(bytes, { level: 9 });
const compressed = /\.(html|css|js|mjs|svg|txt|md|json|xml|webmanifest)$/;

// ---- Unused rules ------------------------------------------------------------

// The blocks of a style sheet: [prelude, body], braces inside strings and
// comments left alone.
function blocks(css) {
  const out = [];
  let at = 0;
  while (at < css.length) {
    let i = at;
    let quote = '';
    while (i < css.length && (quote || (css[i] !== '{' && css[i] !== ';'))) {
      if (quote) quote = css[i] === '\\' ? (i++, quote) : css[i] === quote ? '' : quote;
      else if (css[i] === '"' || css[i] === "'") quote = css[i];
      i++;
    }
    if (i >= css.length) break;
    if (css[i] === ';') {
      out.push([css.slice(at, i + 1), null]);
      at = i + 1;
      continue;
    }
    let depth = 1;
    let j = i + 1;
    for (quote = ''; depth && j < css.length; j++) {
      if (quote) quote = css[j] === '\\' ? (j++, quote) : css[j] === quote ? '' : quote;
      else if (css[j] === '"' || css[j] === "'") quote = css[j];
      else if (css[j] === '{') depth++;
      else if (css[j] === '}') depth--;
    }
    out.push([css.slice(at, i).trim(), css.slice(i + 1, j - 1)]);
    at = j;
  }
  return out;
}

// A selector can match while every class it requires is known. Classes inside
// :not(), :is(), :where() and :has() are not required.
const matchable = (known) => (selector) => {
  const required = selector.replace(/:(?:not|is|where|has)\((?:[^()]|\([^()]*\))*\)/g, '');
  return [...required.matchAll(/\.(-?[_a-zA-Z][\w-]*)/g)].every(([, name]) => known.has(name));
};

// A selector list's selectors: its commas outside brackets and strings.
function selectors(list) {
  const out = [];
  let depth = 0;
  let quote = '';
  let from = 0;
  for (let i = 0; i < list.length; i++) {
    const c = list[i];
    if (quote) quote = c === '\\' ? (i++, quote) : c === quote ? '' : quote;
    else if (c === '"' || c === "'") quote = c;
    else if (c === '(' || c === '[') depth++;
    else if (c === ')' || c === ']') depth--;
    else if (c === ',' && !depth) {
      out.push(list.slice(from, i));
      from = i + 1;
    }
  }
  return [...out, list.slice(from)];
}

const words = (text, into = new Set()) => {
  for (const [word] of text.matchAll(/[_a-zA-Z][\w-]*/g)) into.add(word);
  return into;
};
const classes = (html, into = new Set()) => {
  for (const [, list] of html.matchAll(/\sclass="([^"]*)"/g)) for (const name of list.split(/\s+/)) if (name) into.add(name);
  return into;
};

// A sheet's rules that can match, each with the at-rules around it, and the
// keyframes those rules name.
function rules(css, known, around = []) {
  const can = matchable(known);
  const out = [];
  for (const [prelude, body] of blocks(css)) {
    if (body === null) out.push({ around, text: prelude });
    else if (/^@(media|supports|container|layer|scope)\b/.test(prelude)) out.push(...rules(body, known, [...around, prelude]));
    else if (prelude.startsWith('@')) out.push({ around, text: `${prelude}{${body}}`, frames: /^@(-webkit-)?keyframes\s/.test(prelude) ? prelude.split(/\s+/)[1] : null });
    else {
      const kept = selectors(prelude).filter(can);
      if (kept.length) out.push({ around, kept, body, text: `${kept.join(',')}{${body}}` });
    }
  }
  return out;
}
function keyframesUsed(list) {
  const named = new Set();
  for (const { text, frames } of list) if (!frames) for (const [, value] of text.matchAll(/animation(?:-name)?\s*:([^;}]*)/g)) words(value, named);
  return list.filter(({ frames }) => !frames || named.has(frames));
}
function sheet(list) {
  let css = '';
  let open = [];
  for (const { around, text } of list) {
    let same = 0;
    while (same < open.length && open[same] === around[same]) same++;
    css += '}'.repeat(open.length - same) + around.slice(same).map((at) => `${at}{`).join('') + text;
    open = around;
  }
  return css + '}'.repeat(open.length);
}
const styleOf = (html) => [...html.matchAll(/<style>([\s\S]*?)<\/style>/g)].map(([, css]) => css).join('');
const withStyle = (html, css) => {
  const bare = html.replace(/<style>[\s\S]*?<\/style>/g, '');
  return bare.includes('</head>') ? bare.replace('</head>', `<style>${css}</style></head>`) : `<style>${css}</style>${bare}`;
};

// ---- Compositions ----------------------------------------------------------------

// A drawing drawn in several compositions, one shown at a time by its own
// container queries, keeps each as an empty <svg> with `data-part`, its
// attributes whole so it holds its size. Its content and the rules only it
// needs are a part of their own (/d/NAME/1.html), which the page fetches
// once the composition shows.
function topSvgs(html) {
  const found = [];
  const tag = /<(\/?)svg\b[^>]*>/g;
  let depth = 0;
  let open;
  for (const m of html.matchAll(tag)) {
    if (!m[1]) {
      if (depth++ === 0) open = m;
    } else if (--depth === 0) found.push({ start: open.index, tagEnd: open.index + open[0].length, end: m.index, close: m.index + m[0].length, tag: open[0] });
  }
  return found.filter(({ tag }) => /\sclass="[^"]*\bill\b/.test(tag));
}

function split(file, html, known) {
  const svgs = topSvgs(html);
  if (svgs.length < 2) return null;
  const dir = file.slice(0, file.lastIndexOf('/') + 1);
  let shell = '';
  let at = 0;
  svgs.forEach((svg, i) => {
    shell += html.slice(at, svg.start) + svg.tag.replace(/^<svg/, `<svg data-part="/${dir}${i + 1}.html"`) + '</svg>';
    at = svg.close;
  });
  shell += html.slice(at);
  const css = styleOf(html);
  const own = svgs.map(({ tag }) => classes(tag));
  const shellKnown = new Set([...known, ...classes(shell)]);
  const keysOf = (list) => {
    const out = new Set();
    for (const rule of list) {
      const scope = rule.around.join('\n');
      if (rule.kept) for (const sel of rule.kept) out.add(`${scope}\n${sel}{${rule.body}}`);
      else out.add(`${scope}\n${rule.text}`);
    }
    return out;
  };
  const pick = (list, take) =>
    list.flatMap((rule) => {
      const scope = rule.around.join('\n');
      if (!rule.kept) return take(`${scope}\n${rule.text}`) ? [rule] : [];
      const kept = rule.kept.filter((sel) => take(`${scope}\n${sel}{${rule.body}}`));
      return kept.length ? [{ around: rule.around, kept, body: rule.body, text: `${kept.join(',')}{${rule.body}}` }] : [];
    });
  const baseKeys = keysOf(keyframesUsed(rules(css, shellKnown)));
  const each = svgs.map((svg, i) => {
    const content = html.slice(svg.tagEnd, svg.end);
    const others = new Set(own.filter((_, j) => j !== i).flatMap((set) => [...set]).filter((name) => !own[i].has(name)));
    const partKnown = new Set([...shellKnown].filter((name) => !others.has(name)));
    classes(content, partKnown);
    const list = keyframesUsed(rules(css, partKnown));
    return { content, list, keys: keysOf(list) };
  });
  const inShell = new Set(baseKeys);
  for (const k of each[0].keys) if (each.every(({ keys }) => keys.has(k))) inShell.add(k);
  const allRules = keyframesUsed(rules(css, new Set([...shellKnown, ...classes(html)])));
  const shellRules = pick(allRules, (k) => inShell.has(k));
  const parts = each.map(({ content, list }, i) => {
    const cssText = sheet(pick(list, (k) => !inShell.has(k)));
    return [`${dir}${i + 1}.html`, `${cssText ? `<style>${cssText}</style>` : ''}<svg>${content}</svg>`];
  });
  return { shell: withStyle(shell, sheet(shellRules)), parts };
}

// ---- The integration -----------------------------------------------------------

export const firstFlight = {
  name: 'first-flight',
  hooks: {
    'astro:build:done': async ({ dir, logger }) => {
      const root = fileURLToPath(dir);
      const listed = async () => (await readdir(root, { recursive: true })).filter((file) => !/\.(br|gz)$/.test(file));
      const read = (file) => readFile(join(root, file), 'utf8');
      const files = await listed();
      const html = new Map();
      for (const file of files.filter((name) => name.endsWith('.html'))) html.set(file, await read(file));

      // Every word the site's scripts and a page's own scripts hold: a class
      // they may add.
      const scripted = new Set();
      for (const file of files.filter((name) => /\.m?js$/.test(name))) words(await read(file), scripted);
      const scripts = (page) => {
        const set = new Set(scripted);
        for (const [, body] of page.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script\b[^>]*>/gi)) words(body, set);
        return set;
      };
      const known = (page) => classes(page, scripts(page));
      const prune = (page, set) => withStyle(page, sheet(keyframesUsed(rules(styleOf(page), set))));

      // The drawings first, so a page knows every class its drawings bring.
      for (const [file, page] of [...html].filter(([name]) => name.startsWith('d/'))) {
        const done = split(file, page, scripts(page));
        if (!done) html.set(file, prune(page, known(page)));
        else for (const [name, text] of [[file, done.shell], ...done.parts]) html.set(name, text);
      }
      for (const [file, page] of [...html].filter(([name]) => !name.startsWith('d/'))) {
        const set = known(page);
        for (const [, href] of page.matchAll(/\sdata-drawing="\/([^"]+)"/g)) {
          if (href.endsWith('.svg')) classes(await read(href), set);
          else for (const [name, text] of html) if (name.startsWith(href)) classes(text, set);
        }
        html.set(file, prune(page, set));
      }
      for (const [file, page] of html) await writeFile(join(root, file), page);

      const over = [];
      for (const file of (await listed()).filter((name) => compressed.test(name))) {
        const bytes = await readFile(join(root, file));
        const br = brotli(bytes);
        await writeFile(join(root, `${file}.br`), br);
        await writeFile(join(root, `${file}.gz`), gzip(bytes));
        if (file.endsWith('.html') && br.length > LIMIT) over.push(`${file}: ${br.length} bytes`);
      }
      if (over.length) throw new Error(`Pages over ${LIMIT} bytes compressed:\n  ${over.join('\n  ')}`);
      logger.info(`${html.size} pages and drawings, each within ${LIMIT} bytes compressed`);
    },
  },
};
