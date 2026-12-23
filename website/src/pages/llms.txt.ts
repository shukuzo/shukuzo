// The documentation's map for language models: a summary, then each group's
// pages with their Markdown addresses and ledes.
import type { APIRoute } from 'astro';
import { groups } from '../lib/docs-nav';
import { documentation, markdownHref, markdownResponse } from '../lib/docs-text';

export const GET: APIRoute = async ({ site }) => {
  const docs = await documentation();
  const address = (slug: string) => (site ? new URL(markdownHref(slug), site).href : markdownHref(slug));
  const index = docs.find(({ slug }) => slug === 'index')!.entry;
  // The docs index's opening paragraph: its first block of plain text.
  const summary = (index.body ?? '')
    .split(/\n\s*\n/)
    .map((block) => block.trim())
    .find((block) => block && !/^[#>|`\-*\d]/.test(block))!
    .replace(/\s*\n\s*/g, ' ');
  const sections = groups.map(
    (group) =>
      `## ${group.name}\n\n` +
      docs
        .filter(({ group: name }) => name === group.name)
        .map(({ slug, entry }) => `- [${entry.data.title}](${address(slug)}): ${entry.data.lede}`)
        .join('\n'),
  );
  return markdownResponse(`# Shukuzo\n\n> ${summary}\n\n${sections.join('\n\n')}\n`, 'text/plain');
};
