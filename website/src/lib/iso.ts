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
