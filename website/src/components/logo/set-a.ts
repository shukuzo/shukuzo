// Logo candidates, set A: see candidates.ts for what an entry holds.
import type { Candidate } from './candidates';
import Fold from './Fold.astro';
import FoldSmall from './FoldSmall.astro';
import Coil from './Coil.astro';
import CoilSmall from './CoilSmall.astro';
import Door from './Door.astro';
import DoorSmall from './DoorSmall.astro';

export const setA: Candidate[] = [
  { label: '1 Fold', full: Fold, small: FoldSmall },
  { label: '6 Coil', full: Coil, small: CoilSmall },
  { label: '4 Door', full: Door, small: DoorSmall },
];
