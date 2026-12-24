// The documentation as Markdown, for readers that take text rather than
// pages: each page at /docs/<slug>.md, and the whole set as /llms.txt and
// /llms-full.txt.
import { getCollection, type CollectionEntry } from 'astro:content';
import { pages } from './docs-nav';

// A page's Markdown address: /docs/<slug>.md, and /docs/index.md for /docs.
export const markdownHref = (slug: string) => `/docs/${slug}.md`;
export const markdownUrl = (slug: string, site?: URL) => (site ? new URL(markdownHref(slug), site).href : markdownHref(slug));

// A link to a documentation page leads to its Markdown, its fragment kept.
const relink = (body: string) =>
  body.replace(/\]\(\/docs(?:\/([a-z0-9-]+))?\/?(#[^)\s]*)?\)/g, (_, slug: string | undefined, fragment = '') =>
    `](${markdownHref(slug ?? 'index')}${fragment})`,
  );

// A drawing has no text of its own; its label stands in for it.
const undraw = (body: string) =>
  body.replace(/^```drawing[ \t]+\S+[ \t]+(.+?)[ \t]*\n```[ \t]*$/gm, (_, label: string) => `[Drawing: ${label}]`);

export const markdownOf = (entry: CollectionEntry<'docs'>) =>
  `# ${entry.data.title}\n\n${entry.data.lede}\n\n${undraw(relink((entry.body ?? '').trim()))}\n`;

// Every page in the navigation's order, with its group and its entry.
export const documentation = async () => {
  const entries = new Map((await getCollection('docs')).map((entry) => [entry.id, entry]));
  return pages.map((page) => {
    const entry = entries.get(page.slug);
    if (!entry) throw new Error(`src/lib/docs-nav.ts lists ${page.slug}, which has no file in src/content/docs.`);
    return { ...page, entry };
  });
};

export const markdownResponse = (text: string, type = 'text/markdown') =>
  new Response(text, { headers: { 'Content-Type': `${type}; charset=utf-8` } });
