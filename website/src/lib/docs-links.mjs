// After a build: every link into the documentation, and every "#" link on a
// documentation page, must name a built page and an id on it. The build fails
// with the list of those that do not.
import { readFile, readdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { join } from 'node:path';

const entities = { amp: '&', quot: '"', lt: '<', gt: '>', '#39': "'" };
const decode = (s) => s.replace(/&(amp|quot|lt|gt|#39);/g, (_, name) => entities[name]);
const attributes = (html, name) => [...html.matchAll(new RegExp(`\\s${name}="([^"]*)"`, 'g'))].map((m) => decode(m[1]));

// "docs/keeping/index.html" is /docs/keeping; "docs/search.json" is itself.
const pathOf = (file) => '/' + file.replace(/(^|\/)index\.html$/, '').replace(/\.html$/, '');

export async function brokenDocsLinks(root) {
  const pages = new Map();
  for (const file of await readdir(root, { recursive: true })) {
    if (!file.endsWith('.html')) continue;
    const html = await readFile(join(root, file), 'utf8');
    pages.set(pathOf(file), { ids: new Set(attributes(html, 'id')), hrefs: attributes(html, 'href') });
  }
  const broken = [];
  for (const [path, { hrefs }] of pages) {
    const inDocs = path === '/docs' || path.startsWith('/docs/');
    for (const href of new Set(hrefs)) {
      if (!(href.startsWith('/docs') || (inDocs && href.startsWith('#')))) continue;
      const [target, fragment] = href.split('#');
      const targetPath = (target || path).replace(/\/$/, '') || '/';
      const page = pages.get(targetPath);
      if (!page) {
        if (!existsSync(join(root, targetPath))) broken.push(`${path}: ${href} (no such page)`);
        continue;
      }
      if (fragment && !page.ids.has(decodeURIComponent(fragment)))
        broken.push(`${path}: ${href} (no #${decodeURIComponent(fragment)} on ${targetPath})`);
    }
  }
  return broken.sort();
}
