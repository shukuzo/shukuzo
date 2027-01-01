// The documentation's search index: for each page its title, group, lede and
// the text before its first heading, and each heading with its anchor and
// the whole text under it, so a match anywhere lands on its section.
import { href } from '../../lib/docs-nav';
import { documentation } from '../../lib/docs-text';

const entities: Record<string, string> = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ' };
const plain = (html: string) => {
  let text = html;
  let prev;
  do {
    prev = text;
    text = text
      .replace(/<button\b[\s\S]*?<\/button\b[^>]*>/gi, '')
      // Each line of a code block is a word apart from the next.
      .replace(/<span class="line\b/gi, ' $&')
      .replace(/<\/?(?:p|li|ul|ol|div|pre|h\d|table|thead|tbody|tr|td|th|blockquote|br)\b[^>]*>/gi, ' ')
      .replace(/<[^>]+>/g, '');
  } while (text !== prev);
  return text
    .replace(/&(#x[0-9a-f]+|#\d+|\w+);/gi, (whole, name: string) =>
      name[0] === '#'
        ? String.fromCodePoint(name[1].toLowerCase() === 'x' ? parseInt(name.slice(2), 16) : +name.slice(1))
        : (entities[name] ?? whole),
    )
    .replace(/\s+/g, ' ')
    .trim();
};

export async function GET() {
  const index = (await documentation()).map(({ slug, group, entry }) => {
    // [before the first heading, level, id, heading, text, level, id, …]
    const parts = (entry.rendered?.html ?? '').split(/<h([23]) id="([^"]+)"[^>]*>([\s\S]*?)<\/h\1>/);
    const headings = [];
    for (let i = 1; i < parts.length; i += 4)
      headings.push({ title: plain(parts[i + 2]), id: parts[i + 1], text: plain(parts[i + 3]) });
    return {
      title: entry.data.title,
      group,
      href: href(slug),
      lede: entry.data.lede,
      text: plain(parts[0]),
      headings,
    };
  });
  return new Response(JSON.stringify(index), { headers: { 'Content-Type': 'application/json' } });
}
