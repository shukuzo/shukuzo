const keywords = new Set(
  (
    'SELECT FROM JOIN LEFT RIGHT INNER OUTER FULL CROSS ON USING AND OR NOT WHERE UNNEST BETWEEN GROUP BY ORDER ' +
    'HAVING LIMIT OFFSET AS IS NULL IN LIKE ILIKE EXISTS DESC ASC DISTINCT ALL UNION EXCEPT INTERSECT WITH ' +
    'CASE WHEN THEN ELSE END OVER PARTITION TRUE FALSE CAST INTERVAL'
  ).split(' '),
);

export function sqlTokens(line) {
  const out = [];
  const token = /(--.*$)|(X'[0-9a-fA-F…]*')|('(?:[^']|'')*'|"[^"]*")|([A-Za-z_][A-Za-z0-9_]*)|([^A-Za-z_'"X-]+|.)/g;
  for (const [, comment, bytes, quoted, word, rest] of line.matchAll(token)) {
    if (comment) out.push(['comment', comment]);
    else if (bytes) out.push(['bytes', bytes]);
    else if (word && keywords.has(word)) out.push(['keyword', word]);
    else out.push(['plain', quoted ?? word ?? rest]);
  }
  return out;
}
