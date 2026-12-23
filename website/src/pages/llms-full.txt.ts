// The whole documentation as one Markdown text, page after page in the
// navigation's order, each led by its address.
import type { APIRoute } from 'astro';
import { documentation, markdownHref, markdownOf, markdownResponse } from '../lib/docs-text';

export const GET: APIRoute = async ({ site }) => {
  const docs = await documentation();
  const address = (slug: string) => (site ? new URL(markdownHref(slug), site).href : markdownHref(slug));
  const text = docs.map(({ slug, entry }) => `<!-- ${address(slug)} -->\n\n${markdownOf(entry)}`).join('\n');
  return markdownResponse(text, 'text/plain');
};
