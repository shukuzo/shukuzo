// True isometric projection. World axes: +x runs down-right on screen, +y
// down-left, +z up. `u` is the length of one world unit in px. Every screen
// coordinate is rounded to one decimal.

export type Point = [x: number, y: number, z: number];
export type Plane = 'left' | 'right' | 'top';

const cos30 = Math.cos(Math.PI / 6);
const round = (n: number) => Math.round(n * 10) / 10 + 0; // + 0 turns -0 into 0

export function project([x, y, z]: Point, u: number): [number, number] {
  return [round((x - y) * cos30 * u), round((x + y) * 0.5 * u - z * u)];
}

/** A `points="…"` string. */
export function pts(points: Point[], u: number): string {
  return points.map((p) => project(p, u).join(',')).join(' ');
}

/** A `d="…"` string. */
export function path(points: Point[], u: number, close = false): string {
  const d = points.map((p, i) => (i ? 'L' : 'M') + project(p, u).join(' ')).join('');
  return close ? d + 'Z' : d;
}

/**
 * The three visible faces of a box whose far corner is (x, y, z), as point
 * strings. `left` is the y + d face (it faces down-left), `right` the x + w face
 * (it faces down-right). The faces at x and at y are hidden.
 */
export function box(x: number, y: number, z: number, w: number, d: number, h: number, u: number) {
  const t = z + h;
  return {
    top: pts([[x, y, t], [x + w, y, t], [x + w, y + d, t], [x, y + d, t]], u),
    left: pts([[x, y + d, t], [x + w, y + d, t], [x + w, y + d, z], [x, y + d, z]], u),
    right: pts([[x + w, y + d, t], [x + w, y, t], [x + w, y, z], [x + w, y + d, z]], u),
  };
}

/**
 * An SVG `matrix(…)` that lays flat artwork, drawn in px with its origin at
 * (0, 0), onto a plane through the world point `origin`:
 * - `left`, a wall facing down-left: art x runs along world +x, art y down the wall;
 * - `right`, a wall facing down-right: art x runs along world −y, art y down the wall;
 * - `top`, a floor: art x runs along world +x, art y along world +y.
 */
export function planeMatrix(plane: Plane, origin: Point, u: number): string {
  const [e, f] = project(origin, u);
  const c = Math.round(cos30 * 1e4) / 1e4;
  const [a, b, cc, dd] = {
    left: [c, 0.5, 0, 1],
    right: [c, -0.5, 0, 1],
    top: [c, 0.5, -c, 0.5],
  }[plane];
  return `matrix(${a} ${b} ${cc} ${dd} ${e} ${f})`;
}
