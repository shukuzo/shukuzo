// The layout of Substrate's trie drawn as a tree, shared by Tree.astro and by
// any illustration that needs to know where its nodes are (to send a Read up
// the highlighted path, say). The same props always give the same tree.
//
// Coordinates are px relative to the foot of the trunk, y up the screen being
// negative: the root node sits just above (0, 0), the values spread across
// `width` around x = 0, the highest about `height` above the foot.

import { seedOf, type Vec } from '../../lib/hand';

export interface TreeShape {
  /** Spread of the crown, px; default 240. */
  width?: number;
  /** From the foot of the trunk to the highest values, px; default 260. */
  height?: number;
  /** How many steps from the root to the deepest values; default 4. */
  levels?: number;
  /** Which tree; default 1. */
  seed?: number;
  /** The value whose path is highlighted: its index, left to right; true for one chosen by the seed; default none. */
  path?: number | boolean;
  /** How many old copies of the highlighted path are kept beside it; default 0. */
  old?: number;
}

export interface TreeNode {
  x: number;
  y: number;
  level: number;
  /** Index of the parent in `nodes`, -1 for the root. */
  parent: number;
  /** A value (a leaf of the trie) rather than a branching node. */
  value: boolean;
}

export interface TreeLayout {
  /** Side of a branching node, px. */
  node: number;
  /** The trunk and the ground it stands on, as point lists. */
  trunk: Vec[][];
  nodes: TreeNode[];
  /** Indices of the values, left to right. */
  values: number[];
  /** Indices from the root to the highlighted value; empty without a path. */
  path: number[];
  /** Each old copy of the path, as points from its root to its value, fanning out from the crown's middle. */
  old: Vec[][];
  /** The curve's points from node a's top to node b's foot (b a child of a). */
  branch(a: Vec, b: Vec, bIsValue: boolean): Vec[];
}

function random(seed: number) {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

interface Raw {
  level: number;
  children: Raw[];
}

export function treeLayout(shape: TreeShape = {}): TreeLayout {
  const { width = 240, height = 260, levels = 4, seed = 1, path: wanted, old = 0 } = shape;
  const rand = random(seedOf(seed, levels, width, height));
  const node = Math.round(Math.min(18, Math.max(10, height / 17)) * 10) / 10;

  // Grow: the root forks two or three ways; higher up a node mostly forks in
  // two, sometimes runs on alone (a trie's extension), and from the second
  // level a branch may end early in a value.
  const grow = (level: number): Raw => {
    if (level === levels || (level >= 2 && rand() < 0.2)) return { level, children: [] };
    const r = rand();
    const n = level === 0 ? (r < 0.55 ? 2 : 3) : r < 0.22 ? 1 : r < 0.88 ? 2 : 3;
    return { level, children: Array.from({ length: n }, () => grow(level + 1)) };
  };
  const root = grow(0);
  // Keep the crown sparse: about one value per 32 px of spread.
  const budget = Math.max(3, Math.round(width / 32));
  const leaves = (r: Raw): number => (r.children.length ? r.children.reduce((a, c) => a + leaves(c), 0) : 1);
  for (let guard = 0; leaves(root) > budget && guard < 200; guard++) {
    const forks: Raw[] = [];
    const walk = (r: Raw) => {
      if (r.children.length > 1 && r.level > 0) forks.push(r);
      r.children.forEach(walk);
    };
    walk(root);
    if (!forks.length) break;
    const deepest = Math.max(...forks.map((f) => f.level));
    const pick = forks.filter((f) => f.level === deepest);
    pick[Math.floor(rand() * pick.length)].children.pop();
  }

  // Place: values spread evenly in order across the crown, each fork above
  // the middle of what it holds; outer branches sit lower, as in a real crown.
  const count = leaves(root);
  const trunk = Math.max(node * 1.4, height * 0.09);
  const nodes: TreeNode[] = [];
  const values: number[] = [];
  let next = 0;
  const place = (r: Raw, parent: number): number => {
    const i = nodes.length;
    nodes.push({ x: 0, y: 0, level: r.level, parent, value: !r.children.length });
    if (!r.children.length) {
      const t = (next + 0.5) / count - 0.5;
      next += 1;
      nodes[i].x = t * width + (rand() - 0.5) * (width / count) * 0.25;
      values.push(i);
    } else {
      const kids = r.children.map((c) => place(c, i));
      const mean = kids.reduce((a, k) => a + nodes[k].x, 0) / kids.length;
      nodes[i].x = mean * 0.92 + (rand() - 0.5) * node * 0.6;
    }
    return i;
  };
  place(root, -1);
  const shift = nodes[0].x;
  for (const n of nodes) {
    n.x -= shift;
    const reach = Math.min(1, Math.abs(n.x) / (width / 2));
    const rise = n.level / levels;
    n.y = -trunk - (height - trunk) * rise * (1 - 0.22 * reach * reach) + (n.level ? (rand() - 0.5) * node * 0.8 : 0);
  }

  // The highlighted path, from the root up to one value.
  const target =
    wanted === undefined || wanted === false
      ? -1
      : wanted === true
        ? values[Math.floor(rand() * values.length)]
        : values[Math.max(0, Math.min(values.length - 1, wanted))];
  const path: number[] = [];
  for (let i = target; i >= 0; i = nodes[i].parent) path.unshift(i);

  // Old copies of the path, each a little further out from the crown's
  // middle than the last, and a little lower.
  const gap = node * 1.05;
  const out = path.length && nodes[path[path.length - 1]].x > 0 ? 1 : -1;
  const oldPaths: Vec[][] = Array.from({ length: path.length ? old : 0 }, (_, k) =>
    path.map((i): Vec => [nodes[i].x + out * (k + 1) * gap, nodes[i].y + (k + 1) * gap * 0.22]),
  );

  // A branch leaves the top of its node upward and leaning out, and comes
  // into its child from below.
  const branch = (a: Vec, b: Vec, bIsValue: boolean): Vec[] => {
    const p0: Vec = [a[0], a[1] - node / 2];
    const p3: Vec = [b[0], b[1] + (bIsValue ? node * 0.1 : node / 2)];
    const dy = p3[1] - p0[1];
    const c1: Vec = [p0[0] + (p3[0] - p0[0]) * 0.25, p0[1] + dy * 0.5];
    const c2: Vec = [p3[0] - (p3[0] - p0[0]) * 0.1, p3[1] - dy * 0.38];
    const bez = (t: number): Vec => {
      const s = 1 - t;
      return [
        s * s * s * p0[0] + 3 * s * s * t * c1[0] + 3 * s * t * t * c2[0] + t * t * t * p3[0],
        s * s * s * p0[1] + 3 * s * s * t * c1[1] + 3 * s * t * t * c2[1] + t * t * t * p3[1],
      ];
    };
    return [0, 0.34, 0.67, 1].map(bez);
  };

  // The trunk, standing on a low mound of ground.
  const trunkLines: Vec[][] = [
    [
      [0, -node * 0.3],
      [0, -trunk + node / 2],
    ],
    [
      [-node * 1.7, node * 0.12],
      [-node * 0.7, -node * 0.2],
      [0, -node * 0.3],
      [node * 0.7, -node * 0.2],
      [node * 1.7, node * 0.12],
    ],
  ];

  return { node, trunk: trunkLines, nodes, values, path, old: oldPaths, branch };
}
