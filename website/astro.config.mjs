import { defineConfig } from 'astro/config';
import { readFile, writeFile, readdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { compactPaths } from './src/lib/paths.mjs';
import { docsMarkdown } from './src/lib/docs-markdown.mjs';
import { brokenDocsLinks } from './src/lib/docs-links.mjs';
import { firstFlight } from './src/lib/first-flight.mjs';

// The drawings are inline SVG, most of the home page's bytes; each built page
// carries its paths in their shortest exact form.
const shortPaths = {
  name: 'short-paths',
  hooks: {
    'astro:build:done': async ({ dir }) => {
      const root = fileURLToPath(dir);
      for (const file of await readdir(root, { recursive: true })) {
        if (!file.endsWith('.html')) continue;
        const path = join(root, file);
        await writeFile(path, compactPaths(await readFile(path, 'utf8')));
      }
    },
  },
};

// The documentation's Markdown goes through its own plugin, and a build with
// a documentation link that leads nowhere fails.
const docs = {
  name: 'docs',
  hooks: {
    'astro:config:setup': ({ config }) => {
      config.markdown.processor.options.hastPlugins.push(docsMarkdown);
    },
    'astro:build:done': async ({ dir }) => {
      const broken = await brokenDocsLinks(fileURLToPath(dir));
      if (broken.length) throw new Error(`Documentation links that lead nowhere:\n  ${broken.join('\n  ')}`);
    },
  },
};

export default defineConfig({
  site: 'https://shukuzo.org',
  // The toolbar would cover drawings in preview screenshots.
  devToolbar: { enabled: false },
  // The other page is fetched while the pointer rests on its link, so it
  // opens at once.
  prefetch: { prefetchAll: true, defaultStrategy: 'hover' },
  // The documentation's code is set in one colour; its plugin marks what
  // matters.
  markdown: { syntaxHighlight: false },
  // A page's styles travel in its first bytes, so it renders from them alone.
  build: { inlineStylesheets: 'always' },
  scopedStyleStrategy: 'class',
  // Scripts run after the page is parsed either way, so none rides in a
  // page's first bytes; each is a file of its own, cached across pages.
  vite: { build: { assetsInlineLimit: 0 } },
  integrations: [shortPaths, docs, firstFlight],
});
