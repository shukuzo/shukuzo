// Text-mode art from the site's own drawings, shape-matched in Yuma Mono.
//
//   node src/ascii/tools/generate.mjs <piece> [--name=value ...]
//
// Pieces are the entries of PIECES below; each writes src/ascii/<piece>.ts.
// Every source comes from the dev server, at http://localhost:4321 unless
// `--dev=<address>` names another: the gate's path from the site's own
// module, any other drawing captured from a page. Any setting of a master can
// be overridden from the command line for every master of the piece
// (`--cols=80 --blur=1.4`); `--only=wide` runs one master; `--preview=<dir>`
// also writes a PNG of each master as the page sets it, and `--dry` skips
// writing the data. A master finished by hand (`hand: true` in the data) is
// kept as it is unless `--force` is given.
//
// A solid cell is written as `#`: the page sets it in a digit of the block
// hashes (src/ascii/blocks.ts), from the block the master's `from` names.
//
// Method. Chrome (headless, through the DevTools protocol, with its own
// throwaway profile) loads Yuma Mono and draws the source to a canvas at the
// cell's true aspect (0.6 em wide, one line tall). Each candidate character is
// drawn into one cell the same way. Both are box-filtered to a grid of samples
// and blurred a little. A cell the source covers evenly is set in a hex digit
// whose tone follows the cover (a full cell is solid, its digit cut into it);
// any other cell takes the character and tone whose blurred shape is nearest
// the source's, plus a cost per family of characters. A few passes then
// prefer, at each cell, what agrees with its neighbours across their shared
// edges, which keeps strokes whole and drops stray marks. Some pieces are not
// matched but laid on whole cells (`lay`). The site's build never runs this.

import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const site = resolve(here, '../../..');
const CHROME = `${process.env.HOME}/Applications/Google Chrome.app/Contents/MacOS/Google Chrome`;

// Character families. Every character here is in Yuma Mono's cmap.
const QUADS = '▀▄▌▐▖▗▘▝▙▛▜▟▚▞█';
const EIGHTHS = '▁▂▃▅▆▇▔▕▏▎▍▋▊▉';
const LINES = '─│╭╮╰╯┌┐└┘├┤┬┴┼╴╵╶╷';
const HEAVY = '━┃┏┓┗┛┣┫┳┻╋╸╹╺╻';
const ASCII = ".,:;'`-_~^=+*/\\|()<>[]!ilLrcoxvTYVJ";
// The strokes of a line drawing: `_.-'` repeated climbs at the iso 30°.
const STROKES = "_.-'/\\|";

// One master per use; shared settings sit in `base`.
const PIECES = {
  gate: {
    base: {
      // The logo (`gate` in src/lib/mark.ts): three rows of bars, each a solid
      // mass of hex, laid on whole cells (`lay: 'gate'`), so every edge of
      // its 16 grid falls between two characters. Each bar starts on a block
      // hash of its own, the first from the start of the run.
      lay: 'gate',
      weight: 600,
      from: 8_867_449,
      shapes: true,
    },
    masters: {
      // The social card, also the page source's: 10 px type on a 13 px
      // pitch, two lines to the logo's unit. Bars of 6 lines and gaps of 4,
      // halves of 22 cells and a doorway of 17 (the logo's 5 : 4), each cut
      // corner 4 cells by 2 lines: 366 by 338 px, the logo's 14 : 13 within
      // 1 %. The digits are cut in the soft mix, not the field, so from a
      // distance the bars read as the logo's mass and up close as the hashes.
      card: { size: 10, line: 13, bar: 6, gap: 4, half: 22, door: 17, notch: 4, cut: 'soft' },
    },
  },
  spot: {
    base: {
      // The eight spot drawings (src/components/illustrations/Spot.astro),
      // one master each, for the link-preview card: 10 px type on a 13 px
      // pitch, fine enough for an isometric edge to step evenly. Each crop is
      // the drawing's own extent in its 120-unit box, two units around it,
      // widened to the cells' aspect, as large as fits 468 by 468 px, the
      // card gate's width. Eyes and lids are hidden: text carries the
      // things, not their faces. Without the ASCII family, which set stray
      // letters on edges, strokes are blocks and box lines.
      source: '/preview/Spot?theme=dark',
      css: '.cast-eyes,.cast-lid{display:none}',
      size: 10,
      line: 13,
      weight: 600,
      blur: 1.0,
      sample: 12,
      families: { quads: QUADS, eighths: EIGHTHS, lines: LINES },
      cost: { quads: 0, eighths: 0.004, lines: 0.003 },
      tones: [1],
      style: 'inverse',
      even: 0.02,
      levels: [0.86, 0.45, 0.14],
      empty: 0.04,
      coherence: 0.5,
      passes: 4,
      strays: true,
      seed: 11,
    },
    masters: {
      state: { selector: '.spot-box .spot-state', from: 8_867_467, cols: 78, rows: 25, crop: [5.7, 31.8, 108.6, 75.4] },
      history: { selector: '.spot-box .spot-history', from: 8_867_478, cols: 78, rows: 35, crop: [18, 22, 84, 81.7] },
      // The roof's tile lines, closer than two cells, only stepped noise.
      keep: {
        selector: '.spot-box .spot-keep',
        from: 8_867_489,
        css: '.cast-eyes,.cast-lid,.cast-kura .cast-ink{display:none}',
        cols: 78, rows: 34, crop: [11.8, 11.5, 97.9, 92.5],
      },
      query: { selector: '.spot-box .spot-query', from: 8_867_496, cols: 78, rows: 23, crop: [2.6, 36, 110.2, 70.4] },
      waste: { selector: '.spot-box .spot-waste', from: 8_867_498, cols: 78, rows: 26, crop: [5.7, 31.5, 105.5, 76.2] },
      // The trip as one line: its dots, a cell apart, were stray marks.
      loop: {
        selector: '.spot-box .spot-loop',
        from: 8_867_503,
        css: '.cast-eyes,.cast-lid{display:none} .spot-trip{stroke-dasharray:none!important}',
        cols: 78, rows: 26, crop: [4.2, 28.1, 110.1, 79.5],
      },
      tests: { selector: '.spot-box .spot-tests', from: 8_867_511, cols: 78, rows: 18, crop: [2.6, 51.8, 111.7, 55.9] },
      crates: { selector: '.spot-box .spot-crates', from: 8_867_514, cols: 60, rows: 36, crop: [27.2, 18.4, 65.7, 85.4] },
    },
  },
  notkept: {
    base: {
      // The not-found page's stretch of chain: blocks #401 to #407 on a
      // ground line, numbered under it, each kept one a solid block of its
      // own hash, #404 faint hex thinning upward with a few digits drifting
      // off its top. Blocks of 8 by 4 cells, near square, 2 cells apart.
      lay: 'chain',
      weight: 600,
      from: 8_867_523,
      shapes: true,
      first: 401,
      count: 7,
      missing: 404,
      block: [8, 4],
      gap: 2,
      top: 3,
      wisp: [[1, 1], [2, 6], [3, 3]],
      cols: 70,
      rows: 9,
      seed: 404,
    },
    masters: {
      // Seven blocks at three sizes, 840, 630 and 420 px wide; five blocks,
      // #402 to #406, for phones, 300 px wide; three, #403 to #405, for the
      // narrowest, 180 px.
      wide: { size: 20, line: 26 },
      mid: { size: 15, line: 20 },
      small: { size: 10, line: 13 },
      phone: { size: 10, line: 13, first: 402, count: 5, cols: 50 },
      narrow: { size: 10, line: 13, first: 403, count: 3, cols: 30 },
    },
  },
};

// ---------------------------------------------------------------------------
// Arguments

const [pieceName, ...rest] = process.argv.slice(2);
const flags = Object.fromEntries(
  rest.map((a) => {
    const [k, ...v] = a.replace(/^--/, '').split('=');
    return [k, v.length ? v.join('=') : 'true'];
  }),
);
const DEV = flags.dev ?? 'http://localhost:4321';
const piece = PIECES[pieceName];
if (!piece) {
  console.error(`usage: node src/ascii/tools/generate.mjs <${Object.keys(PIECES).join('|')}> [--name=value ...]`);
  process.exit(2);
}
const parse = (v) => {
  if (v === 'true') return true;
  if (v === 'false') return false;
  if (/^-?[\d.]+$/.test(v)) return Number(v);
  if (/^[[{]/.test(v)) return JSON.parse(v);
  return v;
};
const overrides = Object.fromEntries(
  Object.entries(flags)
    .filter(([k]) => !['only', 'preview', 'dry', 'dump', 'dev', 'force'].includes(k))
    .map(([k, v]) => [k, parse(v)]),
);

// ---------------------------------------------------------------------------
// Chrome over the DevTools protocol

const profile = mkdtempSync(join(tmpdir(), 'ascii-gen-'));
const chrome = spawn(
  CHROME,
  ['--headless=new', `--user-data-dir=${profile}`, '--remote-debugging-port=0', '--hide-scrollbars', '--no-first-run', 'about:blank'],
  { stdio: 'ignore' },
);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let port;
for (let i = 0; i < 100 && !port; i++) {
  await sleep(100);
  const file = join(profile, 'DevToolsActivePort');
  if (existsSync(file)) port = readFileSync(file, 'utf8').split('\n')[0];
}
let targets;
for (let i = 0; i < 50 && !targets; i++) {
  try {
    targets = await (await fetch(`http://127.0.0.1:${port}/json`)).json();
  } catch {
    await sleep(100);
  }
}
const ws = new WebSocket(targets.find((t) => t.type === 'page').webSocketDebuggerUrl);
await new Promise((r) => ws.addEventListener('open', r));
let nextId = 0;
const pending = new Map();
ws.addEventListener('message', (e) => {
  const m = JSON.parse(e.data);
  if (m.id && pending.has(m.id)) {
    pending.get(m.id)(m);
    pending.delete(m.id);
  }
});
const send = (method, params = {}) =>
  new Promise((r, j) => {
    const k = ++nextId;
    pending.set(k, (m) => (m.error ? j(new Error(`${method}: ${m.error.message}`)) : r(m.result)));
    ws.send(JSON.stringify({ id: k, method, params }));
  });
const evaluate = async (expression) => {
  const r = await send('Runtime.evaluate', { expression, awaitPromise: true, returnByValue: true });
  if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description ?? r.exceptionDetails.text);
  return r.result.value;
};
const finish = async () => {
  ws.close();
  chrome.kill();
  // Chrome lets go of its profile a moment after it exits.
  await sleep(400);
  rmSync(profile, { recursive: true, force: true });
};

// ---------------------------------------------------------------------------
// Sources

async function sourceImage(cfg) {
  // The logo's path, from the module the site draws it with, and its box.
  if (cfg.source === 'gate') {
    await send('Page.navigate', { url: `${DEV}/favicon.svg` });
    await sleep(500);
    const found = await evaluate(
      `import('/src/lib/mark.ts').then(({ gate }) => { const p = document.createElementNS('http://www.w3.org/2000/svg', 'path'); p.setAttribute('d', gate); document.documentElement.append(p); const b = p.getBBox(); p.remove(); return { d: gate, box: [b.x, b.y, b.width, b.height] }; })`,
    );
    await send('Page.navigate', { url: 'about:blank' });
    await sleep(300);
    return { kind: 'paths', paths: [found.d], box: found.box };
  }
  // A drawing on a page of the dev server, in the dark theme (cream on near
  // black), captured at a high scale.
  const scale = cfg.captureScale ?? 4;
  await send('Emulation.setDeviceMetricsOverride', { width: 1400, height: 1000, deviceScaleFactor: scale, mobile: false });
  await send('Page.navigate', { url: `${DEV}${cfg.source}` });
  await sleep(1500);
  await evaluate('document.fonts.ready.then(() => 1)');
  // What the drawing has that text cannot carry (`css` hides it).
  if (cfg.css) await evaluate(`document.head.insertAdjacentHTML('beforeend', ${JSON.stringify(`<style>${cfg.css}</style>`)}); 1`);
  // The clip is in the document's coordinates.
  const rect = await evaluate(
    `(async () => { const el = document.querySelector(${JSON.stringify(cfg.selector)}); el.scrollIntoView(); await new Promise((r) => setTimeout(r, 300)); const r = el.getBoundingClientRect(); return { x: r.x + scrollX, y: r.y + scrollY, width: r.width, height: r.height }; })()`,
  );
  const shot = await send('Page.captureScreenshot', { format: 'png', clip: { ...rect, scale: 1 } });
  await send('Emulation.clearDeviceMetricsOverride');
  await send('Page.navigate', { url: 'about:blank' });
  await sleep(300);
  return { kind: 'image', dataUrl: `data:image/png;base64,${shot.data}`, width: rect.width, height: rect.height };
}

// ---------------------------------------------------------------------------
// The matcher, run in the page

const matcher = String(async function match(cfg, src, fontB64) {
  if (![...document.fonts].some((f) => f.family === 'YMGen' && f.status === 'loaded')) {
    const bytes = Uint8Array.from(atob(fontB64), (c) => c.charCodeAt(0));
    const face = new FontFace('YMGen', bytes.buffer, { weight: '400 700' });
    await face.load();
    document.fonts.add(face);
  }

  const SW = cfg.sample;
  const SH = Math.round((SW * cfg.line) / cfg.size / 0.6);
  const K = 4; // supersampling of each sample
  const N = SW * SH;

  // A drawing captured from a page: its pixels, and the box its ink spans.
  let img;
  let crop = cfg.crop;
  if (src.kind === 'image') {
    img = new Image();
    img.src = src.dataUrl;
    await img.decode();
    if (crop === 'auto') {
      const c = new OffscreenCanvas(img.naturalWidth, img.naturalHeight);
      const cg = c.getContext('2d', { willReadFrequently: true });
      cg.drawImage(img, 0, 0);
      const d = cg.getImageData(0, 0, c.width, c.height).data;
      let [x0, y0, x1, y1] = [Infinity, Infinity, -1, -1];
      for (let y = 0; y < c.height; y++)
        for (let x = 0; x < c.width; x++)
          if (d[(y * c.width + x) * 4] > 60) {
            x0 = Math.min(x0, x);
            x1 = Math.max(x1, x);
            y0 = Math.min(y0, y);
            y1 = Math.max(y1, y);
          }
      const k = img.naturalWidth / src.width;
      const [px, py] = cfg.pad ?? [0, 0]; // in source units
      crop = [x0 / k - px, y0 / k - py, (x1 - x0 + 1) / k + 2 * px, (y1 - y0 + 1) / k + 2 * py];
    }
  }
  const cols = cfg.cols;
  // Without a row count, the crop's height at the cell's aspect.
  const rows = cfg.rows ?? Math.round((crop[3] / crop[2]) * ((cols * SW) / SH));
  const W = cols * SW;
  const H = rows * SH;

  // Where the source lands. `place` maps the source's box onto whole cells
  // [c0, r0, c1, r1), each axis on its own scale, so the mark's edges fall on
  // cell edges; otherwise the crop's width spans the columns, centred on its
  // height.
  let ox, oy, ux, uy; // source units per sample, and the source point at sample 0, 0
  if (cfg.place) {
    const [c0, r0, c1, r1] = cfg.place;
    const [bx, by, bw, bh] = src.box;
    ux = bw / ((c1 - c0) * SW);
    uy = bh / ((r1 - r0) * SH);
    ox = bx - c0 * SW * ux;
    oy = by - r0 * SH * uy;
  } else {
    const [cx, cy, cw, chh] = crop;
    ux = uy = cw / W;
    ox = cx;
    oy = cy + chh / 2 - (H / 2) * uy;
  }

  // The source as ink, 0..1, on the sample grid.
  const canvas = new OffscreenCanvas(W * K, H * K);
  const g = canvas.getContext('2d', { willReadFrequently: true });
  g.fillStyle = '#000';
  g.fillRect(0, 0, W * K, H * K);
  if (src.kind === 'paths') {
    const [sx, sy] = [K / ux, K / uy];
    g.setTransform(sx, 0, 0, sy, -ox * sx, -oy * sy);
    g.fillStyle = '#fff';
    for (const d of src.paths) g.fill(new Path2D(d), 'evenodd');
    g.setTransform(1, 0, 0, 1, 0, 0);
  } else {
    const k = img.naturalWidth / src.width; // image px per source unit
    g.imageSmoothingQuality = 'high';
    g.drawImage(img, ox * k, oy * k, W * ux * k, H * uy * k, 0, 0, W * K, H * K);
  }
  const raw = g.getImageData(0, 0, W * K, H * K).data;
  const [field, cream] = cfg.levels255 ?? [23, 241];
  const S = new Float32Array(W * H);
  for (let y = 0; y < H * K; y++) {
    for (let x = 0; x < W * K; x++) {
      const i = (y * W * K + x) * 4;
      const v =
        src.kind === 'paths' ? raw[i] / 255 : Math.min(1, Math.max(0, ((raw[i] + raw[i + 1] + raw[i + 2]) / 3 - field) / (cream - field)));
      S[((y / K) | 0) * W + ((x / K) | 0)] += v / (K * K);
    }
  }

  // A separable Gaussian blur.
  function blur(a, w, h, sigma) {
    if (!sigma) return a.slice();
    const r = Math.ceil(sigma * 2.5);
    const ker = [];
    let sum = 0;
    for (let i = -r; i <= r; i++) {
      const v = Math.exp(-(i * i) / (2 * sigma * sigma));
      ker.push(v);
      sum += v;
    }
    for (let i = 0; i < ker.length; i++) ker[i] /= sum;
    const t = new Float32Array(w * h);
    const o = new Float32Array(w * h);
    for (let y = 0; y < h; y++)
      for (let x = 0; x < w; x++) {
        let v = 0;
        for (let i = -r; i <= r; i++) {
          const xx = x + i;
          if (xx >= 0 && xx < w) v += a[y * w + xx] * ker[i + r];
        }
        t[y * w + x] = v;
      }
    for (let y = 0; y < h; y++)
      for (let x = 0; x < w; x++) {
        let v = 0;
        for (let i = -r; i <= r; i++) {
          const yy = y + i;
          if (yy >= 0 && yy < h) v += t[yy * w + x] * ker[i + r];
        }
        o[y * w + x] = v;
      }
    return o;
  }
  // Ink (full cream) is drawn in shapes; softer tones are textures. Shapes
  // are matched against the ink alone.
  const INK = cfg.inkLevel ?? 0.75;
  const Sink = S.map((v) => (v >= INK ? v : 0));
  const Sb = blur(Sink, W, H, cfg.blur);

  // Candidates, each drawn into one cell. Hex digits are measured too, for
  // their weight; a solid cell is drawn as a full block, its digit cut out.
  const gc = new OffscreenCanvas(SW * K, SH * K);
  const gg = gc.getContext('2d', { willReadFrequently: true });
  const F = (SW * K) / 0.6;
  const baseline = 0.994 * F + (SH * K - 1.311 * F) / 2;
  function raster(ch) {
    gg.fillStyle = '#000';
    gg.fillRect(0, 0, SW * K, SH * K);
    gg.fillStyle = '#fff';
    gg.font = `${cfg.weight} ${F}px YMGen`;
    gg.fillText(ch, 0, baseline);
    const d = gg.getImageData(0, 0, SW * K, SH * K).data;
    const a = new Float32Array(N);
    for (let y = 0; y < SH * K; y++)
      for (let x = 0; x < SW * K; x++) a[((y / K) | 0) * SW + ((x / K) | 0)] += d[(y * SW * K + x) * 4] / 255 / (K * K);
    return a;
  }
  function candidate(ch, family, a = raster(ch)) {
    const b = blur(a, SW, SH, cfg.blur);
    let n = 0;
    let m = 0;
    for (let i = 0; i < N; i++) {
      n += b[i] * b[i];
      m += a[i];
    }
    return {
      ch,
      family,
      blur: b,
      norm: n,
      mean: m / N,
      left: Float32Array.from({ length: SH }, (_, y) => b[y * SW]),
      right: Float32Array.from({ length: SH }, (_, y) => b[y * SW + SW - 1]),
      top: b.slice(0, SW),
      bottom: b.slice(N - SW),
    };
  }
  const blank = candidate(' ', 'space');
  const cands = [blank];
  for (const [family, chars] of Object.entries(cfg.families)) for (const c of chars) cands.push(candidate(c, family));
  const hexes = [...'0123456789abcdef'].map((c) => candidate(c, 'hex')).sort((a, b) => a.mean - b.mean);
  const classes = [0, 1, 2, 3].map((k) => hexes.slice(k * 4, k * 4 + 4));
  const full = candidate('█', 'solid');
  const meanHex = hexes.reduce((s, h) => s + h.mean, 0) / hexes.length;
  // How a hex cell looks to its neighbours: solid, or an even grey.
  const evenGrey = (level) => candidate('', 'grey', new Float32Array(N).fill(level));

  let rnd = cfg.seed >>> 0 || 1;
  const random = () => {
    rnd ^= rnd << 13;
    rnd ^= rnd >>> 17;
    rnd ^= rnd << 5;
    return (rnd >>> 0) / 4294967296;
  };

  const cells = [];
  for (let r = 0; r < rows; r++)
    for (let c = 0; c < cols; c++) {
      const v = new Float32Array(N);
      let cover = 0;
      let sq = 0;
      let energy = 0;
      let ink = 0;
      let tint = 0;
      let tinted = 0;
      for (let y = 0; y < SH; y++)
        for (let x = 0; x < SW; x++) {
          const i = (r * SH + y) * W + c * SW + x;
          v[y * SW + x] = Sb[i];
          energy += Sb[i] * Sb[i];
          cover += S[i];
          sq += S[i] * S[i];
          if (S[i] >= INK) ink++;
          else if (S[i] > 0.06) {
            tint += S[i];
            tinted++;
          }
        }
      cover /= N;
      cells.push({
        r,
        c,
        v,
        cover,
        variance: sq / N - cover * cover,
        energy,
        ink: ink / N,
        tint: tinted / N, // share of the cell in a softer tone
        level: tinted ? tint / tinted : 0, // and that tone
      });
    }

  const QUADS_ALL = '▀▄▌▐▖▗▘▝▙▛▜▟▚▞█▁▂▃▅▆▇▔▕▏▎▍▋▊▉';
  const [solidLevel, softLevel, faintLevel] = cfg.levels;
  // A pick's tone is the ink it lays down: 1 ink, 0.62 soft, 0.28 faint, or
  // 4 for a solid cell.
  const TONE = { 1: 1, 2: 0.62, 3: 0.28, 4: 4 };
  const tones = cfg.tones;
  const hexDigit = (cls) => cls[(random() * cls.length) | 0];
  const at = (r, c) => (r < 0 || c < 0 || r >= rows || c >= cols ? null : cells[r * cols + c]);

  for (const cell of cells) {
    // A cell mostly in a softer tone: a hex digit in that tone, its weight by
    // how much of the cell the tone fills.
    if (cell.ink < 0.25 && cell.tint >= 0.5) {
      const tone = cell.level >= softLevel ? 2 : 3;
      const k = Math.max(0, Math.min(3, Math.floor((cell.tint - 0.5) * 8)));
      // A full cell takes any of the eight heaviest digits.
      const pool = k === 3 ? [...classes[2], ...classes[3]] : classes[k];
      cell.pick = { cand: { ...evenGrey(tone === 2 ? 0.25 : 0.1), ch: hexDigit(pool).ch }, tone: TONE[tone], fixed: true, hex: true };
      continue;
    }
    // An even cell: a hex digit, its tone by the cover.
    if (cell.variance <= cfg.even && cell.cover >= faintLevel) {
      const c = cell.cover;
      const solid = c >= solidLevel;
      const tone = solid ? (cfg.style === 'inverse' ? 4 : 1) : c >= softLevel ? 2 : 3;
      // Heavier digits where the cover is fuller, within the tone's band.
      const band = solid ? [solidLevel, 1.0001] : c >= softLevel ? [softLevel, solidLevel] : [faintLevel, softLevel];
      const k = Math.max(0, Math.min(3, Math.floor(((c - band[0]) / (band[1] - band[0])) * 4)));
      // A solid cell is full however heavy its digit, so it takes any digit.
      const cls = solid && cfg.style === 'inverse' ? hexes : classes[k];
      const look = solid && cfg.style === 'inverse' ? full : evenGrey(tone === 1 ? meanHex : tone === 2 ? 0.25 : 0.1);
      cell.pick = { cand: { ...look, ch: hexDigit(cls).ch }, tone: TONE[tone], fixed: true, hex: true };
      continue;
    }
    if (cell.ink * 1 < cfg.empty) {
      cell.pick = { cand: blank, tone: 1, fixed: true };
      continue;
    }
    // Where the stroke through a cell clearly is not upright, upright
    // characters cost more (the structure tensor of the blurred ink).
    let slanted = false;
    if (cfg.upright) {
      let jxx = 0;
      let jyy = 0;
      let jxy = 0;
      for (let y = 1; y < SH - 1; y++)
        for (let x = 1; x < SW - 1; x++) {
          const gx = cell.v[y * SW + x + 1] - cell.v[y * SW + x - 1];
          const gy = cell.v[(y + 1) * SW + x] - cell.v[(y - 1) * SW + x];
          jxx += gx * gx;
          jyy += gy * gy;
          jxy += gx * gy;
        }
      const coherent = Math.hypot(jxx - jyy, 2 * jxy) / (jxx + jyy + 1e-9);
      // An upright stroke's gradient runs across it, along x.
      const across = Math.abs(0.5 * Math.atan2(2 * jxy, jxx - jyy)); // 0 when the gradient is horizontal
      slanted = coherent > 0.5 && across > (25 * Math.PI) / 180;
    }
    const options = [];
    for (const cand of cands) {
      let dot = 0;
      for (let i = 0; i < N; i++) dot += cell.v[i] * cand.blur[i];
      const bent = slanted && '│|╵╷▏▕'.includes(cand.ch) ? cfg.upright : 0;
      for (const t of cand.family === 'space' ? [1] : tones) {
        const e = (cell.energy - 2 * t * dot + t * t * cand.norm) / N;
        options.push({ cand, tone: t, cost: e + bent + (cfg.cost[cand.family] ?? 0) + (t < 1 ? cfg.toneCost ?? 0.01 : 0) });
      }
    }
    options.sort((a, b) => a.cost - b.cost);
    cell.options = options.slice(0, cfg.keep ?? 10);
    cell.pick = cell.options[0];
  }

  // Agreement across shared edges.
  const edgeCost = (a, ta, b, tb, sa, sb) => {
    const ea = a[sa];
    const eb = b[sb];
    let e = 0;
    for (let i = 0; i < ea.length; i++) {
      const d = ea[i] * (ta === 4 ? 1 : ta) - eb[i] * (tb === 4 ? 1 : tb);
      e += d * d;
    }
    return e / ea.length;
  };
  for (let pass = 0; pass < cfg.passes; pass++) {
    let changed = 0;
    for (const cell of cells) {
      if (cell.pick.fixed) continue;
      let best = cell.pick;
      let bestCost = Infinity;
      for (const o of cell.options) {
        let e = o.cost;
        for (const [n, mine, theirs] of [
          [at(cell.r, cell.c - 1), 'left', 'right'],
          [at(cell.r, cell.c + 1), 'right', 'left'],
          [at(cell.r - 1, cell.c), 'top', 'bottom'],
          [at(cell.r + 1, cell.c), 'bottom', 'top'],
        ]) {
          if (n) e += cfg.coherence * edgeCost(o.cand, o.tone, n.pick.cand, n.pick.tone, mine, theirs);
        }
        if (e < bestCost) {
          bestCost = e;
          best = o;
        }
      }
      if (best !== cell.pick) {
        cell.pick = best;
        changed++;
      }
    }
    if (!changed) break;
  }

  // Loose hex on the empty field, kept a cell or more away from every mark
  // and, with `outside`, out of the placed source's box.
  if (cfg.noise) {
    const { density, margin = 1, outside = false } = cfg.noise;
    const [c0, r0, c1, r1] = cfg.place ?? [0, 0, 0, 0];
    for (const cell of cells) {
      if (cell.pick.cand.ch !== ' ') continue;
      if (outside && cell.r >= r0 && cell.r < r1 && cell.c >= c0 && cell.c < c1) continue;
      let near = false;
      for (let dr = -margin; dr <= margin && !near; dr++)
        for (let dc = -margin * 2; dc <= margin * 2 && !near; dc++) {
          const n = at(cell.r + dr, cell.c + dc);
          if (n && n.pick.cand.ch !== ' ' && !n.pick.noise) near = true;
        }
      if (near || random() >= density) continue;
      cell.pick = { cand: { ...blank, ch: hexDigit(hexes).ch }, tone: 0.3, fixed: true, noise: true };
    }
  }

  // A lone quarter of a block, touching no other block, is a stray mark.
  if (cfg.strays) {
    const blocky = (p) => p.tone === 4 || QUADS_ALL.includes(p.cand.ch);
    const lone = [];
    for (const cell of cells) {
      if (!'▖▗▘▝▁▔▕▏'.includes(cell.pick.cand.ch)) continue;
      const near = [
        [0, -1],
        [0, 1],
        [-1, 0],
        [1, 0],
      ].some(([dr, dc]) => {
        const n = at(cell.r + dr, cell.c + dc);
        return n && n.pick.cand.ch !== ' ' && blocky(n.pick) && !'▖▗▘▝▁▔▕▏'.includes(n.pick.cand.ch);
      });
      if (!near) lone.push(cell);
    }
    for (const cell of lone) cell.pick = { cand: blank, tone: 1, fixed: true };
  }

  // Dashes, cut in text: a vertical stroke loses one row in `rows`, any other
  // stroke `gap` columns in `along`.
  if (cfg.dash) {
    const { along, gap, rows: every } = cfg.dash;
    for (const cell of cells) {
      const ch = cell.pick.cand.ch;
      if (ch === ' ') continue;
      const vertical = '│|╵╷'.includes(ch);
      if (vertical ? cell.r % every === every - 1 : cell.c % along >= along - gap) cell.pick = { cand: blank, tone: 1, fixed: true };
    }
  }

  const lines = [];
  const toneLines = [];
  for (let r = 0; r < rows; r++) {
    let line = '';
    let tl = '';
    for (let c = 0; c < cols; c++) {
      const p = cells[r * cols + c].pick;
      line += p.cand.ch;
      const t = cfg.paint ? String(cfg.paint) : p.tone === 4 ? '4' : p.tone === 1 ? '1' : p.tone >= 0.5 ? '2' : '3';
      tl += p.cand.ch === ' ' ? '0' : t;
    }
    lines.push(line);
    toneLines.push(tl);
  }
  // The source as the matcher saw it, for --dump.
  const seen = new OffscreenCanvas(W, H);
  const sg = seen.getContext('2d');
  const px = sg.createImageData(W, H);
  for (let i = 0; i < W * H; i++) {
    px.data[i * 4] = px.data[i * 4 + 1] = px.data[i * 4 + 2] = S[i] * 255;
    px.data[i * 4 + 3] = 255;
  }
  sg.putImageData(px, 0, 0);
  const blob = await seen.convertToBlob();
  const seenUrl = await new Promise((r) => {
    const fr = new FileReader();
    fr.onload = () => r(fr.result);
    fr.readAsDataURL(blob);
  });
  return { cols, rows, lines, tones: toneLines, classes: classes.map((k) => k.map((c) => c.ch).join('')), seen: seenUrl };
});

// ---------------------------------------------------------------------------
// The preview: the master set in a <pre> as the page sets it.

const previewPage = String(async function preview(m, fontB64, o) {
  if (![...document.fonts].some((f) => f.family === 'YMGen' && f.status === 'loaded')) {
    const bytes = Uint8Array.from(atob(fontB64), (c) => c.charCodeAt(0));
    const face = new FontFace('YMGen', bytes.buffer, { weight: '400 700' });
    await face.load();
    document.fonts.add(face);
  }
  document.body.innerHTML = '';
  document.body.style.cssText = `margin:0;background:${o.field}`;
  const pre = document.createElement('pre');
  pre.style.cssText = `margin:0;padding:${o.pad}px;display:inline-block;font-family:YMGen;font-weight:${o.weight};font-size:${o.size}px;line-height:${o.line}px;letter-spacing:0;font-variant-ligatures:none;color:${o.ink};font-variation-settings:'GRAD' -50`;
  const style = {
    1: `color:${o.ink}`,
    2: `color:${o.soft}`,
    3: `color:${o.faint}`,
    4: `color:${o.cut};background:${o.ink}`,
  };
  m.lines.forEach((line, r) => {
    let i = 0;
    while (i < line.length) {
      const t = m.tones[r][i];
      let j = i;
      while (j < line.length && m.tones[r][j] === t) j++;
      const span = document.createElement('span');
      if (style[t]) span.style.cssText = style[t];
      span.textContent = line.slice(i, j);
      pre.append(span);
      i = j;
    }
    pre.append('\n');
  });
  document.body.append(pre);
  const r = pre.getBoundingClientRect();
  return { width: Math.ceil(r.width), height: Math.ceil(r.height) };
});

// ---------------------------------------------------------------------------

// Pieces laid on whole cells rather than matched. The grid starts blank;
// `put` sets one cell.
function grid(cols, rows) {
  const text = Array.from({ length: rows }, () => Array(cols).fill(' '));
  const tone = Array.from({ length: rows }, () => Array(cols).fill('0'));
  const put = (r, c, ch, t) => {
    text[r][c] = ch;
    tone[r][c] = t;
  };
  const done = () => ({ cols, rows, lines: text.map((l) => l.join('')), tones: tone.map((l) => l.join('')), classes: [], seen: 'data:,' });
  return { put, done };
}
const HEX = '0123456789abcdef';
const xorshift = (seed) => {
  let rnd = seed >>> 0 || 1;
  return () => {
    rnd ^= rnd << 13;
    rnd ^= rnd >>> 17;
    rnd ^= rnd << 5;
    return (rnd >>> 0) / 4294967296;
  };
};

// A bar: `bar` lines of solid cells, its outer ends half leaves of one cell
// each (▟ at the top-left, ▛ at the bottom-right), its doorway ends flat.
function bar(put, r, c, w, h, left, right) {
  for (let i = 0; i < h; i++)
    for (let j = 0; j < w; j++) {
      if (left && i === 0 && j === 0) put(r + i, c + j, '▟', '1');
      else if (right && i === h - 1 && j === w - 1) put(r + i, c + j, '▛', '1');
      else put(r + i, c + j, '#', '4');
    }
}

// A block character as the part of its cell it inks: rectangles in eighths
// of the cell, [left, top, right, bottom]. Only Yuma Mono's own (U+2580 to
// U+259F; it has no Symbols for Legacy Computing).
const BLOCKS = {
  '▀': [[0, 0, 8, 4]],
  '▄': [[0, 4, 8, 8]],
  '▌': [[0, 0, 4, 8]],
  '▐': [[4, 0, 8, 8]],
  '▖': [[0, 4, 4, 8]],
  '▗': [[4, 4, 8, 8]],
  '▘': [[0, 0, 4, 4]],
  '▝': [[4, 0, 8, 4]],
  '▙': [[0, 0, 4, 8], [4, 4, 8, 8]],
  '▛': [[0, 0, 8, 4], [0, 4, 4, 8]],
  '▜': [[0, 0, 8, 4], [4, 4, 8, 8]],
  '▟': [[4, 0, 8, 8], [0, 4, 4, 8]],
  '▚': [[0, 0, 4, 4], [4, 4, 8, 8]],
  '▞': [[4, 0, 8, 4], [0, 4, 4, 8]],
  '▔': [[0, 0, 8, 1]],
  '▕': [[7, 0, 8, 8]],
  ...Object.fromEntries([1, 2, 3, 5, 6, 7].map((k, i) => ['▁▂▃▅▆▇'[i], [[0, 8 - k, 8, 8]]])),
  ...Object.fromEntries([1, 2, 3, 5, 6, 7].map((k, i) => ['▏▎▍▋▊▉'[i], [[0, 0, k, 8]]])),
};

const LAYS = {
  // The gate: a full bar over two rows of two, each bar `bar` lines, rows
  // `gap` lines apart, the short bars `half` cells either side of a `door`.
  // A bar's outer end is cut back as the logo's is (`gate` in
  // src/lib/mark.ts): `notch` cells by a third of the bar's lines, at its
  // top-left and bottom-right. Each cell takes, of blank, solid and the block
  // characters, the one whose ink differs from the true shape at the fewest
  // of 16 × 16 samples. With `digits: 'alternate'` only every other line of a
  // bar is solid; the lines between are full blocks in ink.
  async gate(cfg) {
    const { size, line: L, bar: h, gap, half, door, notch } = cfg;
    const cw = 0.6 * size;
    const t = h * L;
    const [nw, nh] = [notch * cw, t / 3];
    const cols = 2 * half + door;
    const rows = 3 * h + 2 * gap;
    // [first line, first cell, cells, cut at the left, cut at the right]
    const bars = [[0, 0, cols, true, true]];
    for (const i of [1, 2]) bars.push([i * (h + gap), 0, half, true, false], [i * (h + gap), half + door, half, false, true]);
    const inked = (x, y) =>
      bars.some(([r, c, w, left, right]) => {
        const [x0, y0, x1, y1] = [c * cw, r * L, (c + w) * cw, r * L + t];
        if (x < x0 || x >= x1 || y < y0 || y >= y1) return false;
        if (left && x - x0 < nw && y - y0 < nh) return false;
        if (right && x1 - x <= nw && y1 - y <= nh) return false;
        return true;
      });
    const S = 16;
    const sampled = (rects) =>
      Uint8Array.from({ length: S * S }, (_, n) => {
        const [u, w] = [(((n % S) + 0.5) / S) * 8, ((Math.floor(n / S) + 0.5) / S) * 8];
        return rects.some(([a, b, c, d]) => u >= a && u < c && w >= b && w < d) ? 1 : 0;
      });
    const choices = [[' ', '0', new Uint8Array(S * S)], ['#', '4', new Uint8Array(S * S).fill(1)], ...Object.entries(BLOCKS).map(([ch, rects]) => [ch, '1', sampled(rects)])];
    const { put, done } = grid(cols, rows);
    for (let r = 0; r < rows; r++)
      for (let c = 0; c < cols; c++) {
        const truth = Uint8Array.from({ length: S * S }, (_, n) => (inked((c + ((n % S) + 0.5) / S) * cw, (r + (Math.floor(n / S) + 0.5) / S) * L) ? 1 : 0));
        let best;
        let fewest = Infinity;
        for (const [ch, tone, ink] of choices) {
          let wrong = 0;
          for (let n = 0; n < S * S; n++) wrong += ink[n] !== truth[n];
          if (wrong < fewest) [best, fewest] = [[ch, tone], wrong];
        }
        // Solid lines between the hash lines, where digits are on alternate lines.
        if (best[0] === '#' && cfg.digits === 'alternate' && (r % (h + gap)) % 2 === 1) best = ['█', '1'];
        put(r, c, ...best);
      }
    return done();
  },

  // A stretch of chain on a ground line, each block numbered under it: kept
  // blocks solid, the missing one in faint hex that thins toward its top and
  // drifts up off it in a few loose digits (`wisp`, cells above its top-left).
  chain(cfg) {
    const { cols, rows, first, count, missing, block: [bw, bh], gap, top, wisp } = cfg;
    const random = xorshift(cfg.seed);
    const { put, done } = grid(cols, rows);
    const span = count * bw + (count - 1) * gap;
    const c0 = Math.floor((cols - span) / 2);
    for (let i = 0; i < count; i++) {
      const n = first + i;
      const c = c0 + i * (bw + gap);
      if (n === missing) {
        // Its bottom line whole, fewer digits on each line above: the state
        // leaving.
        for (let r = 0; r < bh; r++) {
          const order = [...Array(bw).keys()].sort(() => random() - 0.5);
          const kept = Math.round(bw * (1 - (0.6 * (bh - 1 - r)) / (bh - 1)));
          for (const j of order.slice(0, kept)) put(top + r, c + j, HEX[(random() * 16) | 0], '3');
        }
        for (const [dr, dc] of wisp) put(top - dr, c + dc, HEX[(random() * 16) | 0], '3');
      } else bar(put, top, c, bw, bh, true, true);
      const label = `#${n}`;
      const lc = c + Math.floor((bw - label.length) / 2);
      [...label].forEach((ch, k) => put(top + bh + 1, lc + k, ch, n === missing ? '2' : '1'));
    }
    for (let c = c0 - 1; c <= c0 + span; c++) put(top + bh, c, '▔', '2');
    return done();
  },
};

const { hashed } = await import(join(site, 'src/ascii/blocks.ts'));
const fontB64 = readFileSync(join(site, 'src/assets/fonts/YumaMono.woff2')).toString('base64');
const file = join(site, 'src/ascii', `${pieceName}.ts`);
const written = existsSync(file) ? (await import(`${file}?${Date.now()}`))[pieceName] : {};
const out = {};
try {
  for (const [name, master] of Object.entries(piece.masters)) {
    if (flags.only && flags.only !== name) continue;
    const cfg = { ...piece.base, ...master, ...overrides };
    // A master finished by hand stays as it is, and is what the preview
    // shows, unless --force.
    const kept = written[name]?.hand && !flags.force ? written[name] : null;
    let m;
    if (kept) {
      console.error(`${pieceName}.${name} is finished by hand; kept (pass --force to replace it)`);
      m = { ...kept, lines: kept.text, tones: kept.tone };
    } else {
      const t0 = Date.now();
      const result = cfg.lay
        ? await LAYS[cfg.lay](cfg)
        : await evaluate(`(${matcher})(${JSON.stringify(cfg)}, ${await sourceImage(cfg).then(JSON.stringify)}, ${JSON.stringify(fontB64)})`);
      // A solid cell's character is the page's to set, from the block hashes.
      result.lines = result.lines.map((line, r) => [...line].map((ch, c) => (result.tones[r][c] === '4' ? '#' : ch)).join(''));
      console.log(`${pieceName}.${name}: ${result.cols} × ${result.rows} in ${Date.now() - t0} ms; hex by weight ${result.classes.join(' ')}`);
      if (flags.dump) writeFileSync(`${flags.dump}-${name}.png`, Buffer.from(result.seen.split(',')[1], 'base64'));
      delete result.seen;
      m = { ...result, size: cfg.size, line: cfg.line, from: cfg.from, shapes: cfg.shapes, cut: cfg.cut };
    }
    const solid = m.tones.join('').split('4').length - 1;
    console.log(`  ${solid} solid cells from block #${m.from}`);
    out[name] = m;
    if (flags.preview) {
      mkdirSync(flags.preview, { recursive: true });
      const shown = { ...m, lines: hashed({ ...m, text: m.lines, tone: m.tones }) };
      for (const theme of ['dark', 'light']) {
        for (const scale of [1, 2]) {
          const field = theme === 'dark' ? '#111110' : '#f7f5ee';
          const ink = theme === 'dark' ? '#ece8dd' : '#1c1b19';
          const mix = (p) => `color-mix(in srgb, ${ink} ${p}%, ${field})`;
          const o = {
            field,
            ink,
            soft: mix(theme === 'dark' ? 70 : 86),
            faint: mix(28),
            cut: { soft: mix(theme === 'dark' ? 70 : 86), faint: mix(28) }[cfg.cut] ?? field,
            weight: cfg.weight,
            size: cfg.size,
            line: cfg.line,
            pad: 16,
          };
          await send('Emulation.setDeviceMetricsOverride', { width: 1600, height: 1200, deviceScaleFactor: scale, mobile: false });
          const box = await evaluate(`(${previewPage})(${JSON.stringify(shown)}, ${JSON.stringify(fontB64)}, ${JSON.stringify(o)})`);
          const shot = await send('Page.captureScreenshot', { format: 'png', clip: { x: 0, y: 0, ...box, scale: 1 } });
          writeFileSync(join(flags.preview, `${pieceName}-${name}-${theme}-${scale}x.png`), Buffer.from(shot.data, 'base64'));
        }
      }
    }
  }
} finally {
  await finish();
}

if (!flags.dry) {
  // The masters already written stay, in the piece's order, unless run
  // again here.
  const masters = {};
  for (const name of Object.keys(piece.masters)) {
    const m = out[name];
    if (m) {
      masters[name] = { cols: m.cols, rows: m.rows, size: m.size, line: m.line, from: m.from, shapes: m.shapes, cut: m.cut, hand: m.hand, text: m.lines, tone: m.tones };
    } else if (written[name]) masters[name] = written[name];
  }
  const list = (a) => a.map((l) => `      ${JSON.stringify(l)},`).join('\n');
  const body = Object.entries(masters)
    .map(([name, m]) => {
      const flagsOf = [m.shapes && '    shapes: true,', m.cut && `    cut: '${m.cut}',`, m.hand && '    hand: true,'].filter(Boolean).join('\n');
      return (
        `  ${name}: {\n    cols: ${m.cols},\n    rows: ${m.rows},\n    size: ${m.size},\n    line: ${m.line},\n    from: ${m.from},\n` +
        (flagsOf ? `${flagsOf}\n` : '') +
        `    text: [\n${list(m.text)}\n    ],\n    tone: [\n${list(m.tone)}\n    ],\n  },`
      );
    })
    .join('\n');
  writeFileSync(
    file,
    `// Generated by tools/generate.mjs (${pieceName}); edit the generator, not this,\n` +
      `// except a master marked \`hand\`, which was finished here.\n` +
      `// text: the characters, one string per line; a solid cell is \`#\`, set on the\n` +
      `// page in a digit of the block hashes from block \`from\` (blocks.ts).\n` +
      `// tone: one digit per cell, 0 blank, 1 ink, 2 soft, 3 faint, 4 solid (an ink\n` +
      `// cell, its character cut out).\n` +
      `import type { Master } from './types';\n\n` +
      `export const ${pieceName}: Record<string, Master> = {\n${body}\n};\n`,
  );
  console.log(`wrote ${file}`);
}
