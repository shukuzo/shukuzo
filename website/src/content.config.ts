import { defineCollection } from 'astro:content';
import { glob } from 'astro/loaders';
import { z } from 'astro/zod';

// The documentation: one Markdown file per page, its slug the file name.
const docs = defineCollection({
  loader: glob({ pattern: '*.md', base: './src/content/docs' }),
  schema: z.object({
    title: z.string(),
    // What a search result and the browser's tab show: the page in the words
    // people search with.
    documentTitle: z.string(),
    lede: z.string(),
    spot: z.enum(['state', 'history', 'keep', 'query']).optional(),
  }),
});

export const collections = { docs };
