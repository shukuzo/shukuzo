// Logo candidates, set C: see candidates.ts for what an entry holds.
import type { Candidate } from './candidates';
import Kept from './Kept.astro';
import KeptSmall from './KeptSmall.astro';
import Rest from './Rest.astro';
import RestSmall from './RestSmall.astro';
import Wink from './Wink.astro';
import WinkSmall from './WinkSmall.astro';
import WinkTile from './WinkTile.astro';

export const setC: Candidate[] = [
  { label: '3 Wink', full: Wink, small: WinkSmall, tile: WinkTile },
  { label: '5 Kept', full: Kept, small: KeptSmall },
  { label: '7 Rest', full: Rest, small: RestSmall },
];
