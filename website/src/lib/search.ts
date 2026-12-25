// The site's search: how well words match an entry's fields.

// Case and the curly apostrophe do not matter; lengths stay, so a match's
// place in the folded text is its place in the text.
export const fold = (text: string) => text.toLowerCase().replace(/[‘’]/g, "'");

// Each word must be found in one of the fields; a field's weight counts for
// the best place each word is found, more at the start of a word. A title
// outweighs a heading, a heading the text.
export const score = (words: string[], fields: [string, number][]) => {
  let total = 0;
  for (const word of words) {
    let best = 0;
    for (const [text, weight] of fields) {
      const at = text.indexOf(word);
      if (at < 0) continue;
      const start = at === 0 || !/[\p{L}\p{N}]/u.test(text[at - 1]);
      best = Math.max(best, weight * (start ? 1.5 : 1));
    }
    if (!best) return 0;
    total += best;
  }
  return total;
};
