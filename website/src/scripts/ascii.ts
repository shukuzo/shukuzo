// Text-mode art, decoded once. Every <pre data-ascii> holds its final
// characters in the HTML. The first time a piece comes on screen it resolves
// from random hex into them in a diagonal sweep, at twelve frames a second,
// and then rests for good: nothing moves it again. Just before it comes on
// screen it waits as random hex, so it is never seen whole before its decode.
// A piece above the screen when the page opens (an anchor or a reload), or
// not shown at all then (another screen size's master), rests as written.
// With reduced motion, or ?t= in the URL (frozen previews), nothing runs.

const TICK = 1000 / 12;
const SWEEP = 500; // the decode, ms
const HEX = '0123456789abcdef';
const SPACE = 32;
const NEWLINE = 10;

let state = 0x2545f491;
const rand = (n: number) => {
  state ^= state << 13;
  state ^= state >>> 17;
  state ^= state << 5;
  return (state >>> 0) % n;
};

// waiting: as written, not yet seen; scrambled: random hex, about to be
// seen; decoding; rested: as written, for good.
type Stage = 'waiting' | 'scrambled' | 'decoding' | 'rested';

interface Piece {
  nodes: Text[];
  final: string[]; // per text node, its characters at rest
  marks: { node: number; at: number }[]; // the cells that are not blank
  sweep: Float32Array; // per mark: where the decode reaches it, 0 to 1
  stage: Stage;
  start: number; // ms, or 0 to start at the next frame
}

function read(pre: HTMLElement): Piece {
  const cs = getComputedStyle(pre);
  const cell = parseFloat(cs.fontSize) * 0.6;
  const line = parseFloat(cs.lineHeight);
  const nodes: Text[] = [];
  const walker = document.createTreeWalker(pre, NodeFilter.SHOW_TEXT);
  while (walker.nextNode()) nodes.push(walker.currentNode as Text);
  const marks: Piece['marks'] = [];
  const reach: number[] = [];
  let [r, c] = [0, 0];
  nodes.forEach((t, node) => {
    for (let at = 0; at < t.data.length; at++) {
      const code = t.data.charCodeAt(at);
      if (code === NEWLINE) {
        r += 1;
        c = 0;
        continue;
      }
      if (code !== SPACE) {
        marks.push({ node, at });
        reach.push(c * cell + r * line);
      }
      c += 1;
    }
  });
  const span = Math.max(1, ...reach);
  return {
    nodes,
    final: nodes.map((t) => t.data),
    marks,
    sweep: Float32Array.from(reach, (v) => v / span),
    stage: 'waiting',
    start: 0,
  };
}

// Every mark in random hex, but those `kept` says, which show their own
// character.
function show(p: Piece, kept: (k: number) => boolean) {
  const texts = p.final.map((s) => [...s]);
  p.marks.forEach(({ node, at }, k) => {
    if (!kept(k)) texts[node][at] = HEX[rand(16)];
  });
  p.nodes.forEach((t, i) => {
    const text = texts[i].join('');
    if (t.data !== text) t.data = text;
  });
}
function scramble(p: Piece) {
  show(p, () => false);
}
function rest(p: Piece) {
  p.nodes.forEach((t, i) => {
    if (t.data !== p.final[i]) t.data = p.final[i];
  });
}

const decoding = new Set<Piece>();
let last = 0;

function frame(now: number) {
  if (!decoding.size) return;
  requestAnimationFrame(frame);
  if (now - last < TICK - 4) return;
  last = now;
  for (const p of decoding) {
    if (!p.start) p.start = now;
    const t = (now - p.start) / SWEEP;
    if (t < 1) {
      show(p, (k) => p.sweep[k] < t);
      continue;
    }
    rest(p);
    p.stage = 'rested';
    decoding.delete(p);
  }
}

function decode(p: Piece) {
  if (p.stage === 'waiting') scramble(p);
  p.stage = 'decoding';
  p.start = 0;
  if (!decoding.size) requestAnimationFrame(frame);
  decoding.add(p);
}

const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
const frozen = new URLSearchParams(location.search).has('t');
const pres = [...document.querySelectorAll<HTMLElement>('pre[data-ascii]')];

if (!reduced && !frozen && pres.length) {
  const pieces = new Map(pres.map((pre) => [pre as Element, read(pre)]));
  const unreported = new Set(pieces.keys());

  // Near the screen, a piece waits as random hex; leaving that band unseen,
  // it is as written again, and passed for good if it left above the
  // screen. At its first report, a piece above the screen or not shown has
  // been passed, and rests.
  const near = new IntersectionObserver(
    (entries) => {
      for (const entry of entries) {
        const p = pieces.get(entry.target)!;
        if (unreported.delete(entry.target) && entry.boundingClientRect.bottom <= 0) p.stage = 'rested';
        if (entry.isIntersecting && p.stage === 'waiting') {
          scramble(p);
          p.stage = 'scrambled';
        } else if (!entry.isIntersecting && p.stage === 'scrambled') {
          rest(p);
          p.stage = entry.boundingClientRect.bottom <= 0 ? 'rested' : 'waiting';
        }
      }
    },
    { rootMargin: '50% 0px' },
  );
  // On screen it decodes; leaving mid-decode, it rests at once.
  const seen = new IntersectionObserver((entries) => {
    for (const entry of entries) {
      const p = pieces.get(entry.target)!;
      if (entry.isIntersecting && (p.stage === 'waiting' || p.stage === 'scrambled')) decode(p);
      else if (!entry.isIntersecting && p.stage === 'decoding') {
        decoding.delete(p);
        rest(p);
        p.stage = 'rested';
      }
    }
  });

  // A piece already on screen is scrambled before it is first painted;
  // opened at an anchor, the page has yet to jump, so the observers decide.
  const anchored = location.hash.length > 1 && document.getElementById(decodeURIComponent(location.hash.slice(1)));
  for (const [pre, p] of pieces) {
    const box = pre.getBoundingClientRect();
    if (!anchored && box.height && box.top < innerHeight && box.bottom > 0) {
      scramble(p);
      p.stage = 'scrambled';
      unreported.delete(pre);
    }
    near.observe(pre);
    seen.observe(pre);
  }
}

export {};
