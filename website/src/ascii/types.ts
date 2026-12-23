// A master of a text-mode piece: one grid of characters for one screen size.
// The type is set at `size` px on a `line` px pitch, so a cell is 0.6·size by
// line px; both are whole pixels, so block characters tile without seams.
export interface Master {
  cols: number;
  rows: number;
  size: number;
  line: number;
  /** The characters, one string of `cols` per line. A solid cell holds `#`
   * here; the page sets it in a digit of the block hashes (blocks.ts). */
  text: string[];
  /** One digit per cell: 0 blank, 1 ink, 2 soft, 3 faint, 4 solid (an ink
   * cell with its character cut out in the field's colour). */
  tone: string[];
  /** The Finney block whose hash the solid cells start from. */
  from: number;
  /** Each solid shape starts on a block of its own. */
  shapes?: boolean;
  /** A solid cell's digit in the soft mix rather than the field's colour:
   * the mass reads solid from a distance, the digits up close. */
  cut?: 'soft';
  /** Finished by hand: the generator leaves it as it is. */
  hand?: boolean;
}
