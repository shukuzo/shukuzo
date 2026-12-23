// Path data that compresses best. The drawings write every path in absolute
// coordinates at a tenth of a pixel; written relative, with no separator a
// reader does not need and a line along an axis as h or v, the same points
// take a fifth less markup, and every copy of a shape reads the same. Every
// relative value is the exact difference of two decimals the drawing wrote,
// so the shape does not move.

const ARGS = { M: 2, L: 2, H: 1, V: 1, C: 6, S: 4, Q: 4, T: 2, A: 7, Z: 0 };
const TOKEN = /[MLHVCSQTAZmlhvcsqtaz]|-?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?/g;

/** The same path, written as briefly as its points allow. */
export function compactPath(d) {
  const tokens = d.match(TOKEN);
  if (!tokens || tokens.some((t) => /[eE]/.test(t))) return d;
  // Exact arithmetic: integers at the finest precision the path uses.
  let places = 0;
  for (const t of tokens) {
    const dot = t.indexOf('.');
    if (dot >= 0) places = Math.max(places, t.length - dot - 1);
  }
  if (places > 4) return d;
  const scale = 10 ** places;
  const write = (v) => {
    const s = (Math.abs(v) / scale).toFixed(places).replace(/(\.\d*?)0+$/, '$1').replace(/\.$/, '').replace(/^0\./, '.');
    return v < 0 ? '-' + s : s;
  };

  let out = '';
  let command = '';
  let previous = ''; // the last command written
  let lastNumber = ''; // the last number written
  let [x, y, startX, startY] = [0, 0, 0, 0];
  let i = 0;
  while (i < tokens.length) {
    if (/[A-Za-z]/.test(tokens[i])) command = tokens[i++];
    const upper = command.toUpperCase();
    const relative = command !== upper;
    if (upper === 'Z') {
      out += 'z';
      previous = 'z';
      [x, y] = [startX, startY];
      continue;
    }
    const raw = tokens.slice(i, i + ARGS[upper]);
    if (raw.length < ARGS[upper] || raw.some((t) => /[A-Za-z]/.test(t))) return d;
    i += raw.length;
    const v = raw.map((t) => Math.round(Number(t) * scale));
    const absolute =
      upper === 'H'
        ? [relative ? x + v[0] : v[0]]
        : upper === 'V'
          ? [relative ? y + v[0] : v[0]]
          : upper === 'A'
            ? [...v.slice(0, 5), relative ? x + v[5] : v[5], relative ? y + v[6] : v[6]]
            : v.map((k, j) => (relative ? k + (j % 2 ? y : x) : k));
    const offsets =
      upper === 'H'
        ? [absolute[0] - x]
        : upper === 'V'
          ? [absolute[0] - y]
          : upper === 'A'
            ? [...absolute.slice(0, 5), absolute[5] - x, absolute[6] - y]
            : absolute.map((k, j) => k - (j % 2 ? y : x));

    const form = (values, letter) => {
      const numbers = values.map((k, j) => (upper === 'A' && (j === 3 || j === 4) ? String(k / scale) : write(k)));
      let body = '';
      numbers.forEach((n, j) => {
        if (j === 0) body = n;
        else body += n.startsWith('-') || (n.startsWith('.') && numbers[j - 1].includes('.')) ? n : ' ' + n;
      });
      // A repeated command needs no letter; pairs after a move are lines.
      const implied = (letter === previous && letter.toUpperCase() !== 'M') || (previous === 'M' && letter === 'L') || (previous === 'm' && letter === 'l');
      if (!implied) return { text: letter + body, letter, last: numbers.at(-1) };
      const glued = body.startsWith('-') || (body.startsWith('.') && lastNumber.includes('.'));
      return { text: (glued ? '' : ' ') + body, letter, last: numbers.at(-1) };
    };
    // Always relative, even where absolute would be shorter: a shape drawn
    // twice is then written the same twice, which compresses to almost
    // nothing. A line along an axis is an h or a v.
    const chosen =
      upper === 'L' && offsets[0] === 0
        ? form([offsets[1]], 'v')
        : upper === 'L' && offsets[1] === 0
          ? form([offsets[0]], 'h')
          : form(offsets, upper.toLowerCase());
    out += chosen.text;
    previous = chosen.letter;
    lastNumber = chosen.last;

    if (upper === 'H') x = absolute[0];
    else if (upper === 'V') y = absolute[0];
    else [x, y] = absolute.slice(-2);
    if (upper === 'M') {
      [startX, startY] = [x, y];
      command = relative ? 'l' : 'L';
    }
  }
  return out.length < d.length ? out : d;
}

/** Every path in a page of HTML, compacted. */
export const compactPaths = (html) => html.replace(/ d="([^"]+)"/g, (_, d) => ` d="${compactPath(d)}"`);
