// The whole documentation as one Markdown text, page after page in the
// navigation's order, each led by its address.
import type { APIRoute } from 'astro';
import { documentation, markdownOf, markdownResponse, markdownUrl } from '../lib/docs-text';

export const GET: APIRoute = async ({ site }) => {
  const docs = await documentation();
  const text = docs.map(({ slug, entry }) => `<!-- ${markdownUrl(slug, site)} -->\n\n${markdownOf(entry)}`).join('\n');
  return markdownResponse(text, 'text/plain');
};
