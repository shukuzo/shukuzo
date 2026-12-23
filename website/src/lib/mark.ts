// The mark: the gate. A full bar over two rows of two, the doorway open
// between them, on a 16 grid: bars three units thick, rows two apart, each
// bar's outer end cut back one unit, top-left at the left and bottom-right at
// the right. Every edge is on a whole unit, so at a multiple of 16 px every
// edge is on a pixel. public/favicon.svg carries the same path.
export const gate =
  'M2 1H15V3H14V4H1V2H2ZM2 6H6V9H1V7H2ZM10 6H15V8H14V9H10ZM2 11H6V14H1V12H2ZM10 11H15V13H14V14H10Z';

/** The gate set in a square of `side` units whose top-left corner is (x, y):
 * its ink, 14 by 13 of the grid's units, as wide as the square and centred
 * down it. Fill `d` under `transform`. */
export function gateIn(x: number, y: number, side: number) {
  const k = side / 14;
  const at = (v: number) => Math.round(v * 1000) / 1000;
  return { d: gate, transform: `translate(${at(x - k)} ${at(y + (side - 13 * k) / 2 - k)}) scale(${at(k)})` };
}
