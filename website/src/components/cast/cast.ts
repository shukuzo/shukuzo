// Shared measures of the cast, for the components and for the illustrations
// that place them. A character's size is its screen width in px; these turn
// that into world units, so a scene can line characters up with iso.ts.

/** A block is 1 × 1 world units on the ground and this tall. */
export const BLOCK_HEIGHT = 0.85;

/** One world unit, in px, of a block `size` px wide. */
export const blockUnit = (size: number) => size / Math.sqrt(3);

/** How far up, in px, the foot of the next block in a stack sits. */
export const blockStep = (size: number) => BLOCK_HEIGHT * blockUnit(size);

/**
 * The outline weight for a character `size` px wide: 3 from about 56 px up,
 * easing to 2 at 28 px so a small character keeps its face.
 */
export const castStroke = (size: number) => Math.round(Math.min(3, Math.max(2, 1.2 + size / 32)) * 10) / 10;

/** A sealed file's footprint (x by y) and thickness, in world units. */
export const SEALED = { w: 1, d: 1.36, h: 0.2 };

/** One world unit, in px, of a sealed file `size` px wide. */
export const sealedUnit = (size: number) => size / ((SEALED.w + SEALED.d) * Math.cos(Math.PI / 6));

/**
 * A closed eye on a face, in pixels: three runs along the face (through
 * `plane`, an iso.ts planeMatrix string, from art point cx - half to cx + half
 * at cy), the middle one a step lower than the two ends (step > 0, asleep) or
 * higher (step < 0, happy). The step stands upright, as an open eye's sides do.
 */
export function lidStep(plane: string, cx: number, cy: number, half: number, step: number): string {
  const [a, b, c, d, e, f] = plane.match(/-?[\d.]+/g)!.map(Number);
  const n = (v: number) => Math.round(v * 10) / 10;
  const at = (x: number, y: number) => `${n(a * x + c * y + e)} ${n(b * x + d * y + f)}`;
  const [ends, middle] = [cy - step / 2, cy + step / 2];
  const [x0, x1, x2, x3] = [cx - half, cx - half / 2, cx + half / 2, cx + half];
  return `M${at(x0, ends)}L${at(x1, ends)}L${at(x1, middle)}L${at(x2, middle)}L${at(x2, ends)}L${at(x3, ends)}`;
}
