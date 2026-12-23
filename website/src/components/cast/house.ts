// The storehouse's and the shed's shared body: one footprint, one gable roof,
// drawn in a local frame that turns to face either way.
//
// Local coordinates [f, s, z]: f runs from the front wall (0, the gable end
// with the door) back to the rear wall (D); s runs along the front from the
// near corner (0, the side wall the viewer sees) to the far corner (S); z up.
// 'right' puts the front on the down-right face, 'left' on the down-left face.
// Either way f + s orders things for painting: the smaller, the nearer.

import { handIso, seedOf, type Hand } from '../../lib/hand';
import { planeMatrix, type Point } from '../../lib/iso';

export type Facing = 'left' | 'right';
export type Local = [f: number, s: number, z: number];

/**
 * World units: front width S, depth D, wall height H, roof rise R above the
 * eaves, gable overhang og, eave overhang oe, roof thickness th.
 */
export const HOUSE = { S: 1.5, D: 1.9, H: 1.3, R: 0.54, og: 0.15, oe: 0.14, th: 0.12 };

const cos30 = Math.cos(Math.PI / 6);

/** One world unit, in px, of a house whose roof is `size` px wide on screen. */
export const houseUnit = (size: number) =>
  size / ((HOUSE.D + HOUSE.S + 2 * HOUSE.og + 2 * HOUSE.oe) * cos30);

/** The roof's underside and top at s, and the eave and ridge heights. */
export function roofAt(s: number) {
  const { S, H, R, th } = HOUSE;
  const under = H + R - (R / (S / 2)) * Math.abs(s - S / 2);
  return { under, top: under + th };
}

export function houseFrame(facing: Facing, u: number, seed: number) {
  const { S, D } = HOUSE;
  const world = ([f, s, z]: Local): Point => (facing === 'right' ? [D / 2 - f, S / 2 - s, z] : [S / 2 - s, D / 2 - f, z]);
  // Each part gets its own seed, so repeated shapes do not wobble alike.
  const ink = (points: Local[], opts: Hand = {}) =>
    handIso(points.map(world), u, { ...opts, seed: seedOf(seed, opts.seed ?? 0) });
  const shape = (points: Local[], opts: Hand = {}) => ink(points, { ...opts, closed: true });
  // A flat art box laid on the front wall (f = 0) or the near side wall
  // (s = 0), spanning [a0, a1] along it and [z0, z1] up it: the transform,
  // and the art's width and height in px. Art x runs to the screen's right.
  const front = (s0: number, s1: number, z0: number, z1: number) => ({
    transform:
      facing === 'right' ? planeMatrix('right', world([0, s0, z1]), u) : planeMatrix('left', world([0, s1, z1]), u),
    width: (s1 - s0) * u,
    height: (z1 - z0) * u,
  });
  const side = (f0: number, f1: number, z0: number, z1: number) => ({
    transform:
      facing === 'right' ? planeMatrix('left', world([f1, 0, z1]), u) : planeMatrix('right', world([f0, 0, z1]), u),
    width: (f1 - f0) * u,
    height: (z1 - z0) * u,
  });
  // The visible faces of an upright prism on a ground polygon of [f, s]
  // points, from z0 to z1: the side faces turned toward the viewer, then the top.
  const prism = (ground: [number, number][], z0: number, z1: number, base: number) => {
    const w = ground.map(([f, s]) => world([f, s, 0]));
    const area = w.reduce((sum, p, i) => {
      const q = w[(i + 1) % w.length];
      return sum + p[0] * q[1] - q[0] * p[1];
    }, 0);
    const sides = ground.flatMap(([f, s], i) => {
      const [g, t] = ground[(i + 1) % ground.length];
      const [p, q] = [w[i], w[(i + 1) % w.length]];
      const [ex, ey] = [q[0] - p[0], q[1] - p[1]];
      const facing = Math.sign(area) * (ey - ex) > 0;
      return facing ? [shape([[f, s, z0], [g, t, z0], [g, t, z1], [f, s, z1]], { seed: base + i })] : [];
    });
    return [...sides, shape(ground.map(([f, s]) => [f, s, z1] as Local), { seed: base + 9 })];
  };
  return { world, ink, shape, front, side, prism };
}

/** The walls, the roof and its ridge of a house, as hand-drawn paths. */
export function houseBody(frame: ReturnType<typeof houseFrame>) {
  const { S, D, H, R, og, oe, th } = HOUSE;
  const { ink, shape } = frame;
  const near = roofAt(-oe);
  const ridge = roofAt(S / 2);
  const [f0, f1] = [-og, D + og];
  return {
    side: shape([[0, 0, 0], [D, 0, 0], [D, 0, H], [0, 0, H]], { seed: 1 }),
    front: shape([[0, 0, 0], [0, S, 0], [0, S, H], [0, S / 2, H + R], [0, 0, H]], { seed: 2 }),
    // The far slope shows above the ridge; the near slope comes down over the side wall.
    farSlope: shape([[f0, S / 2, ridge.top], [f1, S / 2, ridge.top], [f1, S + oe, near.top], [f0, S + oe, near.top]], { seed: 3 }),
    nearSlope: shape([[f0, S / 2, ridge.top], [f0, -oe, near.top], [f1, -oe, near.top], [f1, S / 2, ridge.top]], { seed: 4 }),
    eave: shape([[f0, -oe, near.top], [f1, -oe, near.top], [f1, -oe, near.under], [f0, -oe, near.under]], { seed: 5 }),
    // The roof's front edge: a chevron as thick as the roof.
    verge: shape(
      [
        [f0, -oe, near.top],
        [f0, S / 2, ridge.top],
        [f0, S + oe, near.top],
        [f0, S + oe, near.under],
        [f0, S / 2, ridge.under],
        [f0, -oe, near.under],
      ],
      { seed: 6 },
    ),
    ridgeLine: ink([[f0, S / 2, ridge.top], [f1, S / 2, ridge.top]], { seed: 7 }),
  };
}
