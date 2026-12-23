// The drawings arrive on their own. A slot ([data-drawing], see Drawing.astro)
// names a drawing's address; once the slot is within two screens of view the
// drawing is fetched and takes the slot's place. A drawing page's styles go
// to the head, each once; a bare SVG takes the slot's role and label. Inline
// scripts in a drawing run as it lands, and its scenes join the scene
// controller.
//
// A drawing drawn in several compositions comes as empty compositions, each
// with `data-part` naming its content (src/lib/first-flight.mjs); the one its
// container queries show is fetched and filled, and another when a change of
// size shows it.

import { adopt } from './scenes';

const parser = new DOMParser();
const styles = new Set([...document.querySelectorAll('style')].map((style) => style.textContent));

async function fetched(href: string, bare = false) {
  const response = await fetch(href);
  if (!response.ok) return null;
  const source = await response.text();
  const page = parser.parseFromString(bare ? `<body>${source}` : source, 'text/html');
  for (const style of page.querySelectorAll('style')) {
    if (styles.has(style.textContent)) style.remove();
    else document.head.append(style);
    styles.add(style.textContent);
  }
  return page;
}

// ---- Compositions ------------------------------------------------------------

const asked = new WeakSet<Element>();
async function part(composition: SVGSVGElement) {
  asked.add(composition);
  const page = await fetched(composition.dataset.part!);
  const content = page?.body.querySelector('svg');
  if (!content) return;
  composition.append(...content.childNodes);
  composition.removeAttribute('data-part');
  adopt(composition);
}
const parts = (root: ParentNode) => {
  for (const composition of root.querySelectorAll<SVGSVGElement>('svg[data-part]'))
    if (!asked.has(composition) && composition.getClientRects().length) part(composition);
};
const resized = new ResizeObserver((entries) => entries.forEach(({ target }) => parts(target)));

// ---- Slots -------------------------------------------------------------------

async function fill(slot: HTMLElement) {
  const href = slot.dataset.drawing!;
  const bare = href.endsWith('.svg');
  const page = await fetched(href, bare);
  if (!page) return;
  const nodes = [...page.body.childNodes];
  if (bare) {
    const svg = nodes.find((node): node is SVGSVGElement => node instanceof SVGSVGElement);
    for (const name of ['role', 'aria-label']) {
      const value = slot.getAttribute(name);
      if (value !== null) svg?.setAttribute(name, value);
    }
  }
  slot.replaceWith(...nodes);

  for (const node of nodes) {
    if (!(node instanceof Element)) continue;
    // Scripts that came in through the parser never run; a fresh copy does.
    for (const old of node.matches('script') ? [node] : node.querySelectorAll('script')) {
      const script = document.createElement('script');
      script.textContent = old.textContent;
      old.replaceWith(script);
    }
    adopt(node);
    if (node.querySelector('svg[data-part]')) {
      parts(node);
      resized.observe(node);
    }
  }
}

const near = new IntersectionObserver(
  (entries) => {
    for (const { target, isIntersecting } of entries) {
      if (!isIntersecting) continue;
      near.unobserve(target);
      fill(target as HTMLElement);
    }
  },
  { rootMargin: '200% 0px' },
);

for (const slot of document.querySelectorAll<HTMLElement>('[data-drawing]')) near.observe(slot);

export {};
