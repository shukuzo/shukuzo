// Path builders in the grammar of Yuma Sans Display, for the logo marks. Every
// function returns an SVG path `d` string in the mark's own units (the marks
// draw on a 96 box, the small versions on a 16 box), numbers to 0.01, all
// outlines clockwise on screen, so shapes that overlap fill as one under the
// default nonzero rule.
//
//   quarter(from, corner, to)      one superellipse quarter (exponent about
//                                  2.16): a cubic from `from` to `to` turning
//                                  around `corner`, each handle reaching 0.6 of
//                                  the way to the corner. A path command only
//                                  (`C…`); the pen must stand at `from`.
//   shape(corners)                 a closed polygon, each corner [x, y, r]
//                                  rounded by a quarter whose ends lie r along
//                                  its two edges (r = 0 or absent: sharp). No
//                                  clamping: two radii on one edge must fit it.
//   rect(x, y, w, h, r)            a rectangle; r one radius, or four
//                                  [top-left, top-right, bottom-right,
//                                  bottom-left].
//   oval(cx, cy, rx, ry)           a superellipse in a box, four quarters: an
//                                  eye, a round.
//   bar(x, y, w, t, left, right)   a horizontal bar t thick; each end 'leaf'
//                                  (half leaf, round 0.8 t: top-left at the
//                                  left end, bottom-right at the right end) or
//                                  'flat'.
//   stroke(points, t, o)           a stroke t thick along a centre line of
//                                  horizontal and vertical runs, every point
//                                  after the first a turn or the end; t may be
//                                  [bar, stem], the horizontal runs' and the
//                                  vertical runs' weights. o.radius is each
//                                  turn's outside radius, one for all or one
//                                  per turn in order (the inside one is the
//                                  radius less the mean of the two runs'
//                                  weights, sharp if that is 0 or less);
//                                  o.start and o.end are 'flat' (cut level
//                                  across the run) or 'leaf' (half leaf, on a
//                                  horizontal run only).
//   dot(cx, cy, r)                 a true dot, the only circle.

export type Pt = [x: number, y: number];
export type Corner = [x: number, y: number, r?: number];
export type End = 'leaf' | 'flat';

/** How far a superellipse quarter's handles reach toward its corner. */
export const HANDLE = 0.6;

const n = (v: number) => String(Math.round(v * 100) / 100 + 0);
const at = (p: Pt) => `${n(p[0])} ${n(p[1])}`;

export function quarter(from: Pt, corner: Pt, to: Pt): string {
  const h1: Pt = [from[0] + HANDLE * (corner[0] - from[0]), from[1] + HANDLE * (corner[1] - from[1])];
  const h2: Pt = [to[0] + HANDLE * (corner[0] - to[0]), to[1] + HANDLE * (corner[1] - to[1])];
  return `C${at(h1)} ${at(h2)} ${at(to)}`;
}

export function shape(corners: Corner[]): string {
  const m = corners.length;
  const toward = (p: Pt, q: Pt, r: number): Pt => {
    const d = Math.hypot(q[0] - p[0], q[1] - p[1]);
    return [p[0] + ((q[0] - p[0]) * r) / d, p[1] + ((q[1] - p[1]) * r) / d];
  };
  const turns = corners.map(([x, y, r = 0], i) => {
    const p: Pt = [x, y];
    const prev = corners[(i + m - 1) % m];
    const next = corners[(i + 1) % m];
    return r > 0
      ? { p, a: toward(p, [prev[0], prev[1]], r), b: toward(p, [next[0], next[1]], r) }
      : { p, a: p, b: p };
  });
  let d = `M${at(turns[0].b)}`;
  for (let i = 1; i <= m; i++) {
    const { p, a, b } = turns[i % m];
    d += `L${at(a)}`;
    if (a !== b) d += quarter(a, p, b);
  }
  return d + 'Z';
}

export function rect(x: number, y: number, w: number, h: number, r: number | [number, number, number, number] = 0) {
  const [tl, tr, br, bl] = typeof r === 'number' ? [r, r, r, r] : r;
  return shape([
    [x, y, tl],
    [x + w, y, tr],
    [x + w, y + h, br],
    [x, y + h, bl],
  ]);
}

export function oval(cx: number, cy: number, rx: number, ry: number): string {
  const [l, r, t, b] = [cx - rx, cx + rx, cy - ry, cy + ry];
  return (
    `M${at([cx, t])}` +
    quarter([cx, t], [r, t], [r, cy]) +
    quarter([r, cy], [r, b], [cx, b]) +
    quarter([cx, b], [l, b], [l, cy]) +
    quarter([l, cy], [l, t], [cx, t]) +
    'Z'
  );
}

export const bar = (x: number, y: number, w: number, t: number, left: End = 'leaf', right: End = 'leaf') =>
  rect(x, y, w, t, [left === 'leaf' ? 0.8 * t : 0, 0, right === 'leaf' ? 0.8 * t : 0, 0]);

export function stroke(
  points: Pt[],
  t: number | [bar: number, stem: number],
  o: { radius?: number | number[]; start?: End; end?: End } = {},
): string {
  const { radius = 0, start = 'flat', end = 'flat' } = o;
  const [tb, ts] = typeof t === 'number' ? [t, t] : t;
  // Half the weight of a run going d: a horizontal run is a bar.
  const half = (d: Pt) => (d[1] === 0 ? tb : ts) / 2;
  const turn = (i: number) => (typeof radius === 'number' ? radius : radius[i - 1]);
  const dirs = points.slice(1).map((q, i) => {
    const [dx, dy] = [q[0] - points[i][0], q[1] - points[i][1]];
    if (dx !== 0 && dy !== 0) throw new Error(`stroke: run ${i} is neither horizontal nor vertical`);
    const len = Math.hypot(dx, dy);
    return [dx / len, dy / len] as Pt;
  });
  // The left of travel, on screen (y down).
  const left = (d: Pt): Pt => [d[1], -d[0]];
  const leaf = (which: End, d: Pt) => {
    if (which === 'flat') return 0;
    if (d[1] !== 0) throw new Error('stroke: a half leaf ends a horizontal run only');
    return 0.8 * tb;
  };
  const side = (s: 1 | -1): Corner[] =>
    points.map((p, i) => {
      if (i === 0 || i === points.length - 1) {
        const d = dirs[Math.min(i, dirs.length - 1)];
        const nv = left(d);
        return [p[0] + s * half(d) * nv[0], p[1] + s * half(d) * nv[1]];
      }
      const [din, dout] = [dirs[i - 1], dirs[i]];
      const cross = din[0] * dout[1] - din[1] * dout[0];
      if (cross === 0) throw new Error(`stroke: point ${i} is not a turn`);
      const [a, b] = [left(din), left(dout)];
      const [hin, hout] = [half(din), half(dout)];
      // A turn to the right on screen puts the left side outside it.
      const r = cross > 0 === (s === 1) ? turn(i) : turn(i) - hin - hout;
      return [p[0] + s * (hin * a[0] + hout * b[0]), p[1] + s * (hin * a[1] + hout * b[1]), Math.max(0, r)];
    });
  const l = side(1);
  const r = side(-1).reverse();
  // A half leaf rounds the start's left corner and the end's right corner:
  // top-left at a bar's left end, bottom-right at its right end.
  l[0][2] = leaf(start, dirs[0]);
  r[0][2] = leaf(end, dirs[dirs.length - 1]);
  return shape([...l, ...r]);
}

export function dot(cx: number, cy: number, r: number): string {
  return `M${n(cx - r)} ${n(cy)}a${n(r)} ${n(r)} 0 1 0 ${n(2 * r)} 0a${n(r)} ${n(r)} 0 1 0 ${n(-2 * r)} 0Z`;
}

/**
 * A closed eye: a shallow arch t thick hanging from a level line at `top`,
 * w wide outside and `depth` deep, its two ends cut level on that line. Each
 * half of each edge is one superellipse quarter turning around the point
 * `slope` of the half width in from the end, at the arch's bottom; the inner
 * edge starts `cut` in from each outer end (the end's level width). Drawn
 * clockwise like every other outline.
 */
export function lid(cx: number, top: number, w: number, depth: number, t: number, slope = 0.3, cut = t * 1.15): string {
  const h = w / 2;
  const [x0, x1] = [cx - h, cx + h];
  const [i0, i1] = [x0 + cut, x1 - cut];
  const ih = h - cut;
  const [yo, yi] = [top + depth, top + depth - t];
  return (
    `M${at([x0, top])}` +
    `L${at([i0, top])}` +
    quarter([i0, top], [i0 + slope * ih, yi], [cx, yi]) +
    quarter([cx, yi], [i1 - slope * ih, yi], [i1, top]) +
    `L${at([x1, top])}` +
    quarter([x1, top], [x1 - slope * h, yo], [cx, yo]) +
    quarter([cx, yo], [x0 + slope * h, yo], [x0, top]) +
    'Z'
  );
}
