// The link-preview images and the touch icon, captured from the dev server.
//
//   node src/ascii/tools/capture.mjs [--dev=<address>]
//
// Each card page under /preview/social (src/pages/preview/social) is shot at
// exactly 1280 × 640: the home page's to public/social.png, each
// documentation page's to public/social/<slug>.png. The touch icon,
// public/apple-touch-icon.png, is the favicon's gate on the dark field at
// 180 px, eight pixels to its grid's one, so every edge stays on a whole
// pixel. The dev server is http://localhost:4321 unless `--dev` names
// another. Chrome runs headless with its own throwaway profile. The site's
// build never runs this.
//
// Every image is one ink on one field, its edges blends of the two, so each
// is written with a palette of sixteen steps from the night field to the
// chalk ink (the dark theme's soft and faint mixes among them): a quarter of
// Chrome's full-colour file, no pixel more than a few levels off. A pixel off
// that line stops the capture.

import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { crc32, deflateSync, inflateSync } from 'node:zlib';

const here = dirname(fileURLToPath(import.meta.url));
const site = resolve(here, '../../..');
const CHROME = process.env.CHROME ?? `${process.env.HOME}/Applications/Google Chrome.app/Contents/MacOS/Google Chrome`;
const flags = Object.fromEntries(
  process.argv
    .slice(2)
    .filter((a) => a.startsWith('--'))
    .map((a) => {
      const [k, v = 'true'] = a.slice(2).split('=');
      return [k, v];
    }),
);
const unknown = Object.keys(flags).filter((k) => k !== 'dev');
if (unknown.length) throw new Error(`unknown setting: --${unknown.join(', --')}`);
const DEV = flags.dev ?? 'http://localhost:4321';

const slugs = readdirSync(join(site, 'src/content/docs'))
  .filter((f) => f.endsWith('.md'))
  .map((f) => f.slice(0, -3))
  .sort();

// ---------------------------------------------------------------------------
// Sixteen-step PNG

const tokens = readFileSync(join(site, 'src/styles/tokens.css'), 'utf8');
const colour = (name) => {
  const hex = tokens.match(new RegExp(`--${name}: #([0-9a-f]{6});`))[1];
  return [0, 2, 4].map((i) => parseInt(hex.slice(i, i + 2), 16));
};
const FIELD = colour('night');
const INK = colour('chalk');
// Steps from field (0) to ink (1); the two nearest the soft and faint mixes
// are moved onto them.
const STEPS = [...Array(16).keys()].map((i) => i / 15);
const nearest = (t) => STEPS.reduce((best, s, i) => (Math.abs(s - t) < Math.abs(STEPS[best] - t) ? i : best), 0);
STEPS[nearest(0.28)] = 0.28;
STEPS[nearest(0.7)] = 0.7;
const PALETTE = STEPS.map((t) => FIELD.map((f, k) => Math.round(f + (INK[k] - f) * t)));
// The most a channel may be off once set in a step: an anti-aliased edge
// between two steps.
const OFF = 16;

// Chrome's PNG (8-bit RGB or RGBA, not interlaced) as pixels.
function pixels(png) {
  let at = 8;
  let width;
  let height;
  let bpp;
  const data = [];
  while (at < png.length) {
    const length = png.readUInt32BE(at);
    const kind = png.toString('ascii', at + 4, at + 8);
    const body = png.subarray(at + 8, at + 8 + length);
    if (kind === 'IHDR') {
      [width, height] = [body.readUInt32BE(0), body.readUInt32BE(4)];
      if (body[8] !== 8 || body[12] !== 0) throw new Error('a screenshot that is not 8-bit and progressive');
      bpp = { 2: 3, 6: 4 }[body[9]];
      if (!bpp) throw new Error(`a screenshot of PNG colour type ${body[9]}`);
    }
    if (kind === 'IDAT') data.push(body);
    at += 12 + length;
  }
  const raw = inflateSync(Buffer.concat(data));
  const stride = width * bpp;
  const out = Buffer.alloc(height * stride);
  for (let y = 0; y < height; y++) {
    const filter = raw[y * (stride + 1)];
    const row = y * stride;
    for (let x = 0; x < stride; x++) {
      const a = x >= bpp ? out[row + x - bpp] : 0;
      const b = y ? out[row - stride + x] : 0;
      const c = x >= bpp && y ? out[row - stride + x - bpp] : 0;
      const p = a + b - c;
      const predict = [0, a, b, (a + b) >> 1, Math.abs(p - a) <= Math.abs(p - b) && Math.abs(p - a) <= Math.abs(p - c) ? a : Math.abs(p - b) <= Math.abs(p - c) ? b : c][filter];
      out[row + x] = (raw[y * (stride + 1) + 1 + x] + predict) & 255;
    }
  }
  return { width, height, bpp, out };
}

const chunk = (kind, body) => {
  const head = Buffer.alloc(4);
  head.writeUInt32BE(body.length);
  const typed = Buffer.concat([Buffer.from(kind, 'ascii'), body]);
  const crc = Buffer.alloc(4);
  crc.writeUInt32BE(crc32(typed));
  return Buffer.concat([head, typed, crc]);
};

// The screenshot in the sixteen steps, four bits a pixel.
function stepped(png, name) {
  const { width, height, bpp, out } = pixels(png);
  const span = INK.map((v, k) => v - FIELD[k]);
  const length = span.reduce((sum, v) => sum + v * v, 0);
  const stride = Math.ceil(width / 2) + 1;
  const index = Buffer.alloc(height * stride);
  for (let y = 0; y < height; y++)
    for (let x = 0; x < width; x++) {
      const at = (y * width + x) * bpp;
      const rgb = [out[at], out[at + 1], out[at + 2]];
      const t = Math.min(1, Math.max(0, rgb.reduce((sum, v, k) => sum + (v - FIELD[k]) * span[k], 0) / length));
      const step = nearest(t);
      const off = Math.max(...rgb.map((v, k) => Math.abs(v - PALETTE[step][k])));
      if (off > OFF) throw new Error(`${name}: the pixel at ${x}, ${y} is not a blend of field and ink`);
      index[y * stride + 1 + (x >> 1)] |= x & 1 ? step : step << 4;
    }
  const header = Buffer.alloc(13);
  header.writeUInt32BE(width, 0);
  header.writeUInt32BE(height, 4);
  header[8] = 4;
  header[9] = 3;
  return Buffer.concat([
    Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]),
    chunk('IHDR', header),
    chunk('PLTE', Buffer.from(PALETTE.flat())),
    chunk('IDAT', deflateSync(index, { level: 9 })),
    chunk('IEND', Buffer.alloc(0)),
  ]);
}

// ---------------------------------------------------------------------------
// Chrome over the DevTools protocol

const profile = mkdtempSync(join(tmpdir(), 'ascii-capture-'));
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
let loaded = () => {};
ws.addEventListener('message', (e) => {
  const m = JSON.parse(e.data);
  if (m.id && pending.has(m.id)) {
    pending.get(m.id)(m);
    pending.delete(m.id);
  }
  if (m.method === 'Page.loadEventFired') loaded();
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

// Loads `url` at `width` × `height`, checks it holds `expect` (a selector),
// waits for its fonts and a frame after them, and writes the screenshot to
// `out`.
async function shoot(url, width, height, expect, out) {
  await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: false });
  const load = new Promise((r) => (loaded = r));
  const { errorText } = await send('Page.navigate', { url });
  if (errorText) throw new Error(`${url}: ${errorText}`);
  await load;
  if (!(await evaluate(`!!document.querySelector(${JSON.stringify(expect)})`))) throw new Error(`${url} has no ${expect}`);
  await evaluate('document.fonts.ready.then(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))))');
  const box = await evaluate(`(() => {
    const { scrollWidth: w, scrollHeight: h } = document.documentElement;
    return [w, h];
  })()`);
  if (box[0] > width || box[1] > height) throw new Error(`${url} is ${box[0]} × ${box[1]}, larger than ${width} × ${height}`);
  const { data } = await send('Page.captureScreenshot', {
    format: 'png',
    clip: { x: 0, y: 0, width, height, scale: 1 },
  });
  const png = stepped(Buffer.from(data, 'base64'), url);
  writeFileSync(out, png);
  console.log(`wrote ${out} (${(png.length / 1024).toFixed(1)} KB)`);
}

try {
  await send('Page.enable');
  await shoot(`${DEV}/preview/social?t=0`, 1280, 640, '.card', join(site, 'public/social.png'));
  mkdirSync(join(site, 'public/social'), { recursive: true });
  for (const slug of slugs) {
    await shoot(`${DEV}/preview/social/${slug}?t=0`, 1280, 640, '.card', join(site, 'public/social', `${slug}.png`));
  }
  // The touch icon: the favicon's path, its 16 grid at 8 px, centred on the
  // night field (the gate spans 14 by 13 of the grid's units).
  const favicon = readFileSync(join(site, 'public/favicon.svg'), 'utf8');
  const d = favicon.match(/ d="([^"]+)"/)[1];
  const hex = (rgb) => `#${rgb.map((v) => v.toString(16).padStart(2, '0')).join('')}`;
  const icon = `<!doctype html><html><body style="margin:0;background:${hex(FIELD)}">
    <svg xmlns="http://www.w3.org/2000/svg" width="180" height="180" viewBox="0 0 180 180" shape-rendering="crispEdges" style="display:block">
      <path fill="${hex(INK)}" transform="translate(26 30) scale(8)" d="${d}"/>
    </svg></body></html>`;
  await shoot(`data:text/html;base64,${Buffer.from(icon).toString('base64')}`, 180, 180, 'svg', join(site, 'public/apple-touch-icon.png'));
} finally {
  await finish();
}
