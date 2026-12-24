// The documentation's one script: code copies, the rail marks the section
// being read, the navigation opens as a sheet on narrow screens, and search.
// Each page reads completely without it.

const doc = document;
const wide = matchMedia('(min-width: 68.75rem)');
const sheet = doc.getElementById('docs-nav')!;

// A polite voice for what changes without moving focus.
const said = Object.assign(doc.createElement('p'), { className: 'visually-hidden' });
said.setAttribute('aria-live', 'polite');
doc.body.append(said);
const say = (words: string) => {
  said.textContent = '';
  requestAnimationFrame(() => (said.textContent = words));
};

// Scroll `box` so that `item` stands a third of the way down it, when it is
// near or past an edge.
const keepInView = (box: HTMLElement, item: Element) => {
  const outer = box.getBoundingClientRect();
  const inner = item.getBoundingClientRect();
  if (inner.top < outer.top + 32 || inner.bottom > outer.bottom - 32)
    box.scrollTop += inner.top - outer.top - box.clientHeight / 3;
};

// ---- Copy ---------------------------------------------------------------------

// A block copies its lines as written, one per line, whatever wraps them on
// screen; a shell block copies its commands as the shell takes them, without
// comments (zsh reads "#" as a word).
const lines = (code: Element, shell: boolean) =>
  [...code.querySelectorAll('.line')]
    .map((line) => {
      const copy = line.cloneNode(true) as Element;
      if (shell) for (const comment of copy.querySelectorAll('.comment')) comment.remove();
      return copy.textContent!.trimEnd();
    })
    .filter((line) => !shell || line)
    .join('\n');

for (const button of doc.querySelectorAll<HTMLButtonElement>('.prose .code .copy')) {
  const box = button.closest<HTMLElement>('.code')!;
  const code = box.querySelector('code')!;
  let reset = 0;
  button.addEventListener('click', () => {
    navigator.clipboard?.writeText(lines(code, box.dataset.lang === 'sh')).then(
      () => {
        button.textContent = 'Copied';
        button.dataset.done = '';
        say('Copied');
        clearTimeout(reset);
        reset = window.setTimeout(() => {
          button.textContent = 'Copy';
          delete button.dataset.done;
        }, 1000);
      },
      () => {},
    );
  });
}

// The page's own Markdown, fetched as the copy happens; the clipboard takes
// the promise, so the copy keeps the click's permission while it waits.
const copyPage = doc.querySelector<HTMLButtonElement>('.copy-page');
if (copyPage) {
  let reset = 0;
  copyPage.addEventListener('click', () => {
    if (!navigator.clipboard?.write || typeof ClipboardItem === 'undefined') return;
    const text = fetch(copyPage.dataset.markdown!).then((response) => {
      if (!response.ok) throw new Error(`${copyPage.dataset.markdown}: ${response.status}`);
      return response.text();
    });
    navigator.clipboard
      .write([new ClipboardItem({ 'text/plain': text.then((body) => new Blob([body], { type: 'text/plain' })) })])
      .then(
        () => {
          copyPage.textContent = 'Copied';
          copyPage.dataset.done = '';
          say('Copied');
          clearTimeout(reset);
          reset = window.setTimeout(() => {
            copyPage.textContent = 'Copy page';
            delete copyPage.dataset.done;
          }, 1000);
        },
        () => {},
      );
  });
}

// ---- The section being read --------------------------------------------------------

const tocLinks = [...doc.querySelectorAll<HTMLAnchorElement>('.toc a')];
const rail = doc.querySelector<HTMLElement>('.rail');
const sections = [...new Set(tocLinks.map((link) => decodeURIComponent(link.hash.slice(1))))]
  .map((id) => doc.getElementById(id))
  .filter((el): el is HTMLElement => el !== null);
let reading: string | undefined;
let queued = 0;
const markReading = () => {
  queued = 0;
  // The last heading above a line a quarter of the way down the screen; at
  // the foot of the page, the last section.
  const line = innerHeight / 4;
  let id = '';
  for (const heading of sections) {
    if (heading.getBoundingClientRect().top > line) break;
    id = heading.id;
  }
  const end = doc.documentElement;
  if (sections.length && end.scrollTop + innerHeight >= end.scrollHeight - 4) id = sections.at(-1)!.id;
  if (id === reading) return;
  reading = id;
  for (const link of tocLinks) {
    if (decodeURIComponent(link.hash.slice(1)) === id) link.setAttribute('aria-current', 'true');
    else link.removeAttribute('aria-current');
  }
  unfold();
};

// The rail shows the third-level headings of the section being read only.
// While the pointer is over the rail its items hold still, and the rail
// unfolds the new section once the pointer leaves.
let pointed = false;
const unfold = () => {
  if (!rail || pointed) return;
  const link = rail.querySelector('a[aria-current]');
  const open = link?.closest('.toc > li');
  for (const item of rail.querySelectorAll('.toc > li')) item.classList.toggle('open', item === open);
  if (link) keepInView(rail, link);
  edges(rail);
};
rail?.addEventListener('pointerenter', () => (pointed = true));
rail?.addEventListener('pointerleave', () => {
  pointed = false;
  unfold();
});

// A column taller than the screen fades at each edge that hides more of it.
function edges(box: HTMLElement) {
  box.toggleAttribute('data-above', box.scrollTop > 1);
  box.toggleAttribute('data-below', box.scrollTop + box.clientHeight < box.scrollHeight - 1);
}
for (const box of doc.querySelectorAll<HTMLElement>('.rail, .docs-nav')) {
  box.addEventListener('scroll', () => edges(box), { passive: true });
  new ResizeObserver(() => edges(box)).observe(box);
}

if (sections.length) {
  addEventListener('scroll', () => (queued ||= requestAnimationFrame(markReading)), { passive: true });
  addEventListener('resize', () => (queued ||= requestAnimationFrame(markReading)), { passive: true });
  markReading();
}

// ---- The navigation sheet -----------------------------------------------------------

// Wide screens show the navigation as a column; it opens at the current page.
const current = sheet.querySelector<HTMLElement>('[aria-current="page"]');
if (wide.matches && current) keepInView(sheet, current);

// Narrow screens open it over the page, which waits, inert, until it closes;
// focus then returns to the control that opened it.
const behind = () => doc.querySelectorAll<HTMLElement>('.skip, .masthead, .docs-bar, main, .rail, footer');
const menu = doc.querySelector<HTMLElement>('.docs-bar .menu');
let focusOnOpen: HTMLElement | null = null;
let opener: HTMLElement | null = null;
// A search result on this page closes the sheet on its way to a heading.
let toHeading = false;
sheet.addEventListener('beforetoggle', (event) => {
  const open = (event as ToggleEvent).newState === 'open';
  for (const el of behind()) el.inert = open;
});
sheet.addEventListener('toggle', (event) => {
  if ((event as ToggleEvent).newState === 'open') {
    (focusOnOpen ?? current ?? sheet.querySelector<HTMLElement>('a'))?.focus();
    focusOnOpen = null;
  } else {
    const lost = !doc.activeElement || doc.activeElement === doc.body || sheet.contains(doc.activeElement);
    if (lost && !toHeading) (opener ?? menu)?.focus({ preventScroll: true });
    opener = null;
    toHeading = false;
  }
});
wide.addEventListener('change', () => {
  if (wide.matches && sheet.matches(':popover-open')) sheet.hidePopover();
});

// ---- Search ---------------------------------------------------------------------------

interface Heading {
  title: string;
  id: string;
  text: string;
}
interface Page {
  title: string;
  group: string;
  href: string;
  lede: string;
  text: string;
  headings: Heading[];
}
interface Hit {
  where: string;
  title: string;
  href: string;
  text: string;
  score: number;
  order: number;
}

let index: Promise<Page[]> | undefined;
const load = () =>
  (index ??= fetch('/docs/search.json')
    .then((response) => {
      if (!response.ok) throw new Error(`search index: ${response.status}`);
      return response.json();
    })
    .catch((error) => {
      index = undefined;
      throw error;
    }));

// Case and the curly apostrophe do not matter; lengths stay, so a match's
// place in the folded text is its place in the text.
const fold = (text: string) => text.toLowerCase().replace(/[‘’]/g, "'");
const escape = (text: string) => text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

// Each word must be found in one of the fields; a field's weight counts for
// the best place each word is found, more at the start of a word. A title
// outweighs a heading, a heading the text.
const score = (words: string[], fields: [string, number][]) => {
  let total = 0;
  for (const word of words) {
    let best = 0;
    for (const [text, weight] of fields) {
      const at = text.indexOf(word);
      if (at < 0) continue;
      const start = at === 0 || !/[\p{L}\p{N}]/u.test(text[at - 1]);
      best = Math.max(best, weight * (start ? 1.5 : 1));
    }
    if (!best) return 0;
    total += best;
  }
  return total;
};

// The sentence around the first word found, or the text's start when no
// word is in it, its words marked; a sentence too long to show is cut to
// the words around the match.
const sentenceEnd = /[.!?](?=\s+[\p{Lu}\d`"(])/gu;
const marked = (text: string, words: string[], around = false) => {
  const folded = fold(text);
  let from = 0;
  let to = text.length;
  if (around) {
    const found = Math.min(...words.map((word) => folded.indexOf(word)).filter((at) => at >= 0), Infinity);
    const first = found === Infinity ? 0 : found;
    for (const end of text.matchAll(sentenceEnd)) {
      if (end.index! < first) from = end.index! + 1;
      else {
        to = end.index! + 1;
        break;
      }
    }
    while (text[from] === ' ') from++;
    if (to - from > 180) {
      if (first - from > 60) from = text.lastIndexOf(' ', first - 40) + 1;
      to = Math.min(to, from + 170);
      const space = text.lastIndexOf(' ', to);
      if (to < text.length && space > first) to = space;
    }
  }
  const ranges: [number, number][] = [];
  for (const word of words)
    for (let at = folded.indexOf(word, from); at >= 0 && at < to; at = folded.indexOf(word, at + word.length))
      ranges.push([at, Math.min(to, at + word.length)]);
  ranges.sort((a, b) => a[0] - b[0]);
  let html = from > 0 && !/[.!?]\s*$/.test(text.slice(0, from)) ? '…' : '';
  let at = from;
  for (const [start, end] of ranges) {
    if (end <= at) continue;
    html += escape(text.slice(at, Math.max(at, start))) + '<mark>' + escape(text.slice(Math.max(at, start), end)) + '</mark>';
    at = end;
  }
  html += escape(text.slice(at, to)) + (around && to < text.length && !/[.!?]$/.test(text.slice(0, to)) ? '…' : '');
  return html;
};

const find = (pages: Page[], query: string): Hit[] => {
  const words = [...new Set(fold(query).split(/\s+/).filter(Boolean))];
  if (!words.length) return [];
  const phrase = words.join(' ');
  const hits: Hit[] = [];
  let order = 0;
  const has = (text: string) => words.some((word) => fold(text).includes(word));
  for (const page of pages) {
    const title = fold(page.title);
    const found = score(words, [
      [title, 8],
      [fold(page.lede), 1],
      [fold(page.text), 1],
    ]);
    if (found)
      hits.push({
        where: page.group,
        title: marked(page.title, words),
        href: page.href,
        text: marked(has(page.lede) || !has(page.text) ? page.lede : page.text, words, true),
        score: found + (title.startsWith(phrase) ? 6 : title.includes(phrase) ? 3 : 0),
        order: order++,
      });
    for (const heading of page.headings) {
      const name = fold(heading.title);
      const found = score(words, [
        [name, 4],
        [fold(heading.text), 1],
      ]);
      if (found)
        hits.push({
          where: page.title,
          title: marked(heading.title, words),
          href: `${page.href}#${heading.id}`,
          text: marked(heading.text, words, true),
          score: found + (name.startsWith(phrase) ? 3 : name.includes(phrase) ? 1.5 : 0),
          order: order++,
        });
    }
  }
  return hits.sort((a, b) => b.score - a.score || a.order - b.order).slice(0, 10);
};

for (const search of doc.querySelectorAll<HTMLElement>('[data-search]')) {
  const field = search.querySelector('input')!;
  const panel = search.querySelector<HTMLElement>('.panel')!;
  const list = search.querySelector<HTMLElement>('.results')!;
  const none = search.querySelector<HTMLElement>('.none')!;
  const voice = search.querySelector<HTMLElement>('[data-said]')!;
  let hits: Hit[] = [];
  let active = -1;

  const show = (open: boolean) => {
    panel.hidden = !open;
    field.setAttribute('aria-expanded', String(open));
    if (!open) field.removeAttribute('aria-activedescendant');
  };
  const choose = (i: number) => {
    if (i === active) return;
    active = i;
    list.querySelectorAll('[role="option"]').forEach((option, j) => {
      option.setAttribute('aria-selected', String(j === i));
      if (j === i) {
        field.setAttribute('aria-activedescendant', option.id);
        option.scrollIntoView({ block: 'nearest' });
      }
    });
  };
  const render = async () => {
    const query = field.value.trim();
    if (!query) {
      hits = [];
      active = -1;
      list.replaceChildren();
      show(false);
      return;
    }
    let pages: Page[];
    try {
      pages = await load();
    } catch {
      return;
    }
    if (field.value.trim() !== query) return;
    hits = find(pages, query);
    active = -1;
    list.innerHTML = hits
      .map(
        (hit, i) =>
          `<li role="option" id="${list.id}-${i}" aria-selected="false"><a href="${hit.href}" tabindex="-1">` +
          `<span class="where">${escape(hit.where)}</span><span class="title">${hit.title}</span>` +
          (hit.text ? `<span class="text">${hit.text}</span>` : '') +
          '</a></li>',
      )
      .join('');
    none.hidden = hits.length > 0;
    none.textContent = hits.length ? '' : `Nothing in the docs matches “${query}”.`;
    show(true);
    choose(hits.length ? 0 : -1);
    voice.textContent = hits.length ? `${hits.length} result${hits.length === 1 ? '' : 's'}` : 'No results';
  };
  const go = (href: string) => {
    show(false);
    const url = new URL(href, location.href);
    if (url.pathname === location.pathname) {
      field.blur();
      toHeading = true;
      if (sheet.matches(':popover-open')) sheet.hidePopover();
    }
    location.assign(url);
  };

  field.addEventListener('input', render);
  field.addEventListener('focus', () => {
    load().catch(() => {});
    if (field.value.trim() && hits.length + (none.hidden ? 0 : 1)) show(true);
  });
  field.addEventListener('keydown', (event) => {
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      if (!hits.length) return;
      event.preventDefault();
      if (panel.hidden) show(true);
      const step = event.key === 'ArrowDown' ? 1 : -1;
      choose((active + step + hits.length) % hits.length);
    } else if (event.key === 'Enter') {
      event.preventDefault();
      if (hits[active]) go(hits[active].href);
    } else if (event.key === 'Escape') {
      // Escape closes the results first; then it leaves the field, or
      // closes the sheet the field is in.
      event.preventDefault();
      if (!panel.hidden) show(false);
      else if (sheet.contains(search) && sheet.matches(':popover-open')) sheet.hidePopover();
      else field.blur();
    }
  });
  list.addEventListener('mousemove', (event) => {
    const option = (event.target as Element).closest('[role="option"]');
    if (option) choose([...list.children].indexOf(option));
  });
  list.addEventListener('click', (event) => {
    const link = (event.target as Element).closest('a');
    if (!link || event.metaKey || event.ctrlKey || event.shiftKey) return;
    event.preventDefault();
    go(link.href);
  });
  search.addEventListener('focusout', (event) => {
    if (!search.contains(event.relatedTarget as Node)) show(false);
  });
  doc.addEventListener('pointerdown', (event) => {
    if (!search.contains(event.target as Node)) show(false);
  });
}

// "/" or Cmd/Ctrl-K reaches the search: the masthead's field where it shows,
// otherwise the sheet's, opening the sheet. So does the bar's Search button.
const masthead = doc.querySelector<HTMLInputElement>('.masthead [data-search] input');
const inSheet = sheet.querySelector<HTMLInputElement>('[data-search] input');
const openSearch = () => {
  if (masthead?.checkVisibility()) {
    masthead.focus();
    masthead.select();
  } else if (inSheet) {
    focusOnOpen = inSheet;
    if (sheet.matches(':popover-open')) inSheet.focus();
    else sheet.showPopover();
  }
};
const findButton = doc.querySelector<HTMLElement>('[data-find]');
findButton?.addEventListener('click', () => {
  opener = findButton;
  openSearch();
});
doc.addEventListener('keydown', (event) => {
  const typing = (event.target as Element).closest?.('input, textarea, select, [contenteditable]');
  const slash = event.key === '/' && !typing && !event.metaKey && !event.ctrlKey && !event.altKey;
  const k = event.key.toLowerCase() === 'k' && (event.metaKey || event.ctrlKey) && !event.altKey;
  if (!slash && !k) return;
  event.preventDefault();
  openSearch();
});

export {};
