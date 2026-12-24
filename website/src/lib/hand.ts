// The inked line. Exact geometry in, a brush-pen line out: each segment bends
// slowly (one gentle bow every 30 to 50 px, about a pixel at most) and every
// corner is softened, so a cube still reads as a cube and only a second look
// shows it was drawn by hand. Everything returns an SVG path `d` string.
//
//   hand(points, { closed, seed, wobble, round })   a polyline or polygon of screen points
//   handLine(a, b, opts)                            one segment
//   handRect(x, y, w, h, opts)                      a rectangle (closed)
//   handEllipse(cx, cy, rx, ry, opts)               an ellipse, no seam where it closes
//   handCircle(cx, cy, r, opts)                     a circle
//   handCurve(points, opts)                         a smooth curve through screen points
//   handIso(points, u, opts)                        3D points through iso.ts's project
//   handBox(x, y, z, w, d, h, u, opts)              an isometric box: { top, left, right, outline, inner }
//
// Options (all optional):
//   closed   polygon instead of polyline (hand, handIso); default false
//   seed     mixed into every wobble; default 0
//   wobble   the largest sideways bend of a long segment, in px; default 0.9.
//            Segments shorter than about 50 px bend less, under 10 px not at all.
//   round    corner radius in px; default 1.6 (never more than a third of a side)
//
// Shared edges agree. A segment's bend depends only on its two end points,
// the seed and `wobble`, never on its direction or the shape it belongs to, so
// two faces that share an edge (with the same options) draw the same curve
// along it and meet with no gap or overlap. Only the last `round` px at each
// end differ, where each shape turns its own corner, and the stroke covers that.
//
// Deterministic. The bend is seeded from the segment's own coordinates, so the
// same shape at another place bends differently and the same call always gives
// the same string. A shape drawn in local coordinates and placed by a
// transform (a cast character, say) passes a `seed` taken from its position,
// so two copies do not wobble alike.

import { project, type Point } from './iso';

export type Vec = [x: number, y: number];

export interface Hand {
  closed?: boolean;
  seed?: number;
  wobble?: number;
  round?: number;
}

const WOBBLE = 0.9;
const ROUND = 1.6;
const SPAN = 40; // px between bends

type Cubic = [Vec, Vec, Vec, Vec];

// Mulberry32: small, fast and the same on every machine.
export function random(seed: number) {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Coordinates are compared and hashed at a tenth of a pixel, the precision
// iso.ts rounds to, so a corner computed twice is the same corner.
const tenth = (v: number) => Math.round(v * 10);

/** A 32-bit hash of some numbers (each taken at a tenth of a unit). */
export function seedOf(...values: number[]): number {
  let h = 0x811c9dc5;
  for (const v of values) {
    h = Math.imul(h ^ tenth(v), 0x01000193);
    h ^= h >>> 13;
    h = Math.imul(h, 0x5bd1e995);
    h ^= h >>> 15;
  }
  return h >>> 0;
}

const num = (v: number) => String(Math.round(v * 10) / 10 + 0);
// Join numbers, dropping the space before a minus sign.
const nums = (vs: number[]) => vs.map(num).join(' ').replace(/ -/g, '-');
const at = (p: Vec) => nums(p);

// The bent segment from p to q as cubic pieces. The bend is built from the
// end point that sorts first, so it is the same set of points whichever way
// the segment is drawn.
function bend(p: Vec, q: Vec, seed: number, wobble: number): Cubic[] {
  const flip = tenth(p[0]) > tenth(q[0]) || (tenth(p[0]) === tenth(q[0]) && tenth(p[1]) > tenth(q[1]));
  const [a, b] = flip ? [q, p] : [p, q];
  const dx = b[0] - a[0];
  const dy = b[1] - a[1];
  const length = Math.hypot(dx, dy);
  if (length < 0.05) return [];
  const amp = wobble * Math.min(1, Math.max(0, (length - 10) / 40));
  const pieces: Cubic[] = [];
  if (amp < 0.12) {
    pieces.push([a, a, b, b]);
  } else {
    const rand = random(seedOf(a[0], a[1], b[0], b[1], seed));
    const n = Math.max(2, Math.round(length / SPAN));
    const [nx, ny] = [-dy / length, dx / length];
    // A hand bows its lines one way more often than the other (here up and a
    // little to the left), so opposite sides of a shape lean alike instead of
    // swelling apart. Later bends mostly alternate, so a long line sways.
    const lean = ny + 0.3 * nx < 0 ? 1 : -1;
    let side = rand() < 0.75 ? lean : -lean;
    const knots: Vec[] = [a];
    for (let i = 1; i < n; i++) {
      const t = (i + (rand() - 0.5) * 0.3) / n;
      const off = side * amp * (0.55 + 0.45 * rand());
      if (rand() < 0.75) side = -side;
      knots.push([a[0] + dx * t + nx * off, a[1] + dy * t + ny * off]);
    }
    knots.push(b);
    // Catmull-Rom through the knots, as cubic Béziers.
    for (let i = 0; i < n; i++) {
      const k0 = knots[Math.max(i - 1, 0)];
      const [k1, k2] = [knots[i], knots[i + 1]];
      const k3 = knots[Math.min(i + 2, n)];
      pieces.push([
        k1,
        [k1[0] + (k2[0] - k0[0]) / 6, k1[1] + (k2[1] - k0[1]) / 6],
        [k2[0] - (k3[0] - k1[0]) / 6, k2[1] - (k3[1] - k1[1]) / 6],
        k2,
      ]);
    }
  }
  return flip ? pieces.reverse().map(([c0, c1, c2, c3]) => [c3, c2, c1, c0]) : pieces;
}

const lerp = (a: Vec, b: Vec, t: number): Vec => [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t];

// The part of a cubic between parameters t0 and t1 (de Casteljau). A straight
// piece stays marked straight, so it is written as a line.
function part([p0, p1, p2, p3]: Cubic, t0: number, t1: number): Cubic {
  if (p0 === p1 && p2 === p3) {
    const [s, e] = [lerp(p0, p3, t0), lerp(p0, p3, t1)];
    return [s, s, e, e];
  }
  const split = (c: Cubic, t: number): [Cubic, Cubic] => {
    const [a, b, c2, d] = c;
    const ab = lerp(a, b, t);
    const bc = lerp(b, c2, t);
    const cd = lerp(c2, d, t);
    const abc = lerp(ab, bc, t);
    const bcd = lerp(bc, cd, t);
    const m = lerp(abc, bcd, t);
    return [
      [a, ab, abc, m],
      [m, bcd, cd, d],
    ];
  };
  const tail = t0 > 0 ? split([p0, p1, p2, p3], t0)[1] : ([p0, p1, p2, p3] as Cubic);
  return t1 < 1 ? split(tail, (t1 - t0) / (1 - t0))[0] : tail;
}

const straight = ([a, b, c, d]: Cubic) => a === b && c === d;
const piece = (c: Cubic) => (straight(c) ? `L${at(c[3])}` : `C${nums([...c[1], ...c[2], ...c[3]])}`);

/** A polyline (or, with `closed`, a polygon) through screen points, inked by hand. */
export function hand(points: Vec[], opts: Hand = {}): string {
  const { closed = false, seed = 0, wobble = WOBBLE, round = ROUND } = opts;
  const p = points.filter((v, i) => {
    const prev = points[(i + points.length - 1) % points.length];
    return (i === 0 && !closed) || tenth(v[0]) !== tenth(prev[0]) || tenth(v[1]) !== tenth(prev[1]);
  });
  const m = p.length;
  if (m < 2) return '';
  const count = closed ? m : m - 1;
  const segments = Array.from({ length: count }, (_, i) => {
    const [a, b] = [p[i], p[(i + 1) % m]];
    return { a, b, length: Math.hypot(b[0] - a[0], b[1] - a[1]), pieces: bend(a, b, seed, wobble) };
  });
  // Each segment gives up `trim` px at a rounded corner, at most a third of itself.
  const corner = (i: number) => closed || (i > 0 && i < m - 1);
  const trim = (s: (typeof segments)[number]) => Math.min(round, s.length / 3);
  const trimmed = segments.map((s, i) => {
    const n = s.pieces.length;
    const span = s.length / n;
    const head = corner(i) ? trim(s) / span : 0;
    const tail = corner((i + 1) % m) ? trim(s) / span : 0;
    return s.pieces.map((c, j) => part(c, j === 0 ? head : 0, j === n - 1 ? 1 - tail : 1));
  });
  let d = `M${at(trimmed[0][0][0])}`;
  trimmed.forEach((pieces, i) => {
    d += pieces.map(piece).join('');
    const next = trimmed[(i + 1) % count];
    if (i + 1 < count || closed) {
      const vertex = p[(i + 1) % m];
      const start = next[0][0];
      if (round > 0) d += `Q${nums([...vertex, ...start])}`;
    }
  });
  return closed ? d + 'Z' : d;
}

/** One segment. */
export const handLine = (a: Vec, b: Vec, opts: Hand = {}) => hand([a, b], { ...opts, closed: false });

/** A rectangle from its top-left corner. */
export const handRect = (x: number, y: number, w: number, h: number, opts: Hand = {}) =>
  hand(
    [
      [x, y],
      [x + w, y],
      [x + w, y + h],
      [x, y + h],
    ],
    { ...opts, closed: true },
  );

/**
 * An ellipse, very slightly out of true (its radius swells and shrinks by up
 * to `wobble` px around the turn), closing smoothly with no seam.
 */
export function handEllipse(cx: number, cy: number, rx: number, ry: number, opts: Hand = {}): string {
  const { seed = 0, wobble = WOBBLE } = opts;
  const r = Math.max(rx, ry);
  const n = Math.min(12, Math.max(4, Math.round((2 * Math.PI * r) / SPAN)));
  const rand = random(seedOf(cx, cy, rx, ry, seed));
  const amp = (wobble * Math.min(1, Math.max(0, (r - 4) / 20))) / r;
  const [a2, p2, a3, p3, start] = [
    amp * (0.6 + 0.4 * rand()),
    rand() * 2 * Math.PI,
    amp * 0.4 * rand(),
    rand() * 2 * Math.PI,
    rand() * 2 * Math.PI,
  ];
  const rho = (t: number) => 1 + a2 * Math.cos(2 * t + p2) + a3 * Math.cos(3 * t + p3);
  const drho = (t: number) => -2 * a2 * Math.sin(2 * t + p2) - 3 * a3 * Math.sin(3 * t + p3);
  const point = (t: number): Vec => [cx + rx * rho(t) * Math.cos(t), cy + ry * rho(t) * Math.sin(t)];
  const tangent = (t: number): Vec => [
    rx * (drho(t) * Math.cos(t) - rho(t) * Math.sin(t)),
    ry * (drho(t) * Math.sin(t) + rho(t) * Math.cos(t)),
  ];
  const step = (2 * Math.PI) / n;
  const k = (4 / 3) * Math.tan(step / 4);
  let d = `M${at(point(start))}`;
  for (let i = 0; i < n; i++) {
    const [t0, t1] = [start + i * step, start + (i + 1) * step];
    const [p0, p1] = [point(t0), point(t1)];
    const [v0, v1] = [tangent(t0), tangent(t1)];
    d += `C${nums([p0[0] + v0[0] * k, p0[1] + v0[1] * k, p1[0] - v1[0] * k, p1[1] - v1[1] * k, ...p1])}`;
  }
  return d + 'Z';
}

/** A circle. */
export const handCircle = (cx: number, cy: number, r: number, opts: Hand = {}) => handEllipse(cx, cy, r, r, opts);

/**
 * A smooth curve through screen points (Catmull-Rom), each point between the
 * ends nudged sideways by up to `wobble` px, seeded by its own coordinates.
 * The ends stay exact. For branches, paths and anything else that bends.
 */
export function handCurve(points: Vec[], opts: Hand = {}): string {
  const { seed = 0, wobble = WOBBLE } = opts;
  const m = points.length;
  if (m < 3) return hand(points, { ...opts, closed: false });
  const knots = points.map((p, i): Vec => {
    if (i === 0 || i === m - 1) return p;
    const [a, b] = [points[i - 1], points[i + 1]];
    const [dx, dy] = [b[0] - a[0], b[1] - a[1]];
    const length = Math.hypot(dx, dy) || 1;
    const off = (random(seedOf(p[0], p[1], seed))() * 2 - 1) * wobble;
    return [p[0] - (dy / length) * off, p[1] + (dx / length) * off];
  });
  let d = `M${at(knots[0])}`;
  for (let i = 0; i < m - 1; i++) {
    const k0 = knots[Math.max(i - 1, 0)];
    const [k1, k2] = [knots[i], knots[i + 1]];
    const k3 = knots[Math.min(i + 2, m - 1)];
    d += `C${nums([k1[0] + (k2[0] - k0[0]) / 6, k1[1] + (k2[1] - k0[1]) / 6, k2[0] - (k3[0] - k1[0]) / 6, k2[1] - (k3[1] - k1[1]) / 6, ...k2])}`;
  }
  return d;
}

/** A rectangle whose top-left and bottom-right corners step in by `c`. */
export const cutRect = (x: number, y: number, w: number, h: number, c: number) =>
  `M${x + c} ${y}H${x + w}V${y + h - c}H${x + w - c}V${y + h}H${x}V${y + c}H${x + c}Z`;

/** The convex hull of screen points, in counter-clockwise order. */
export function hull(points: Vec[]): Vec[] {
  const pts = [...points].sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const cross = (o: Vec, a: Vec, b: Vec) => (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0]);
  const half = (list: Vec[]) =>
    list.reduce<Vec[]>((h, p) => {
      while (h.length >= 2 && cross(h[h.length - 2], h[h.length - 1], p) <= 0) h.pop();
      return [...h, p];
    }, []);
  return [...half(pts).slice(0, -1), ...half([...pts].reverse()).slice(0, -1)];
}

/** A polyline or polygon of world points, projected with iso.ts (u: one unit in px). */
export const handIso = (points: Point[], u: number, opts: Hand = {}) =>
  hand(
    points.map((q) => project(q, u)),
    opts,
  );

/**
 * An isometric box whose far corner is (x, y, z), as iso.ts's `box` draws it:
 * `top`, `left` (the y + d face, facing down-left) and `right` (the x + w
 * face, facing down-right) are closed faces that share their edges exactly;
 * `outline` is the silhouette, closed; `inner` the three edges that meet at
 * the near top corner, open. Draw a box with one fill as `outline` and
 * `inner`; draw faces of different tones as `left`, `right`, `top`.
 */
export function handBox(x: number, y: number, z: number, w: number, d: number, h: number, u: number, opts: Hand = {}) {
  const t = z + h;
  const c: Record<string, Point> = {
    farTop: [x, y, t],
    rightTop: [x + w, y, t],
    nearTop: [x + w, y + d, t],
    leftTop: [x, y + d, t],
    rightBottom: [x + w, y, z],
    nearBottom: [x + w, y + d, z],
    leftBottom: [x, y + d, z],
  };
  const face = (points: Point[]) => handIso(points, u, { ...opts, closed: true });
  const edge = (a: Point, b: Point) => handIso([a, b], u, { ...opts, closed: false });
  return {
    top: face([c.farTop, c.rightTop, c.nearTop, c.leftTop]),
    left: face([c.leftTop, c.nearTop, c.nearBottom, c.leftBottom]),
    right: face([c.nearTop, c.rightTop, c.rightBottom, c.nearBottom]),
    outline: face([c.farTop, c.rightTop, c.rightBottom, c.nearBottom, c.leftBottom, c.leftTop]),
    inner: edge(c.nearTop, c.rightTop) + edge(c.nearTop, c.leftTop) + edge(c.nearTop, c.nearBottom),
  };
}
