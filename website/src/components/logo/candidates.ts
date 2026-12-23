// Logo candidates shown side by side at /preview/logo. Each is a component
// that draws one square <svg> `size` px wide in currentColor:
//   full   every size the small one does not take
//   small  optional, 24 px and below
//   tile   optional, the symbol on an ink square, drawn by the candidate
//          itself; without it the page sets `full` (or `small`) inset on an
//          ink square in the field colour
// The list is the three sets in order;
// add a candidate by appending to a set, and the page needs nothing else.
import { setA } from './set-a';
import { setB } from './set-b';
import { setC } from './set-c';

type Drawing = (props: { size: number }) => unknown;

export interface Candidate {
  label: string;
  full: Drawing;
  small?: Drawing;
  tile?: Drawing;
}

/** The size where a candidate's small version takes over. */
export const SMALL = 24;

export const candidates: Candidate[] = [...setA, ...setB, ...setC];
