// Logo candidates, set B: see candidates.ts for what an entry holds.
import type { Candidate } from './candidates';
import Kura from './Kura.astro';
import KuraSmall from './KuraSmall.astro';
import Small from './Small.astro';
import SmallSmall from './SmallSmall.astro';
import Gate from './Gate.astro';
import GateSmall from './GateSmall.astro';

export const setB: Candidate[] = [
  { label: '2 Kura', full: Kura, small: KuraSmall },
  { label: '8 Small', full: Small, small: SmallSmall },
  { label: '9 Gate', full: Gate, small: GateSmall },
];
