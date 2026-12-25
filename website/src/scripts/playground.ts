// The playground: the address after the # says what to read, a statement is
// made of it, and its rows are drawn. Every control only changes the address,
// so a view can be sent as a link and Back undoes a step.
import { Type, type DataType, type Table } from '@uwdata/flechette';
import { query } from '../lib/flight-web';
import { fold, score } from '../lib/search';
import { catalogue, condition, history, reach, sources, statement, type Source } from '../lib/statement';

const h = <K extends keyof HTMLElementTagNameMap>(
  tag: K,
  props: Partial<HTMLElementTagNameMap[K]> = {},
  ...children: (Node | string)[]
): HTMLElementTagNameMap[K] => {
  const element = document.createElement(tag);
  Object.assign(element, props);
  element.append(...children);
  return element;
};
const part = <T extends HTMLElement>(name: string) => document.querySelector<T>(`[data-${name}]`)!;
const page = document.querySelector('.playground')!;
const field = part<HTMLInputElement>('field');
const starters = part('starters');
const tree = part('tree');
const about = part('about');
const controls = part('controls');
const code = part<HTMLTextAreaElement>('code');
const status = part('status');
const rows = part('rows');

// ---- The address ----------------------------------------------------------

type Change = (state: URLSearchParams) => void;
const first = starters.querySelector('a')!.hash;
const address = () => location.hash || first;
const state = () => new URLSearchParams(address().slice(1));
const changed = (change: Change) => {
  const next = state();
  change(next);
  return `#${next}`;
};
const go = (change: Change) => {
  location.hash = changed(change);
};
const put =
  (key: string, value: string): Change =>
  (next) =>
    value ? next.set(key, value) : next.delete(key);

// Draws a part again; the control in use keeps its focus, a field the text
// being typed too.
const draw = (box: HTMLElement, ...children: (Node | string)[]) => {
  const used = document.activeElement;
  const name = box.contains(used) && used!.getAttribute('name');
  box.replaceChildren(...children);
  const again = name && box.querySelector<HTMLElement>(`[name="${CSS.escape(name)}"]`);
  if (!again) return;
  again.focus();
  if (!(used instanceof HTMLInputElement && again instanceof HTMLInputElement)) return;
  if (used.value !== used.defaultValue) again.value = used.value;
  again.setSelectionRange(used.selectionStart, used.selectionEnd);
};

// ---- The list -------------------------------------------------------------

const all = query(catalogue).then((table) => {
  const list = sources(table.toArray() as Parameters<typeof sources>[0]);
  return new Map(list.map((source) => [source.from, source]));
});

const parts = (name: string) => name.split(/(?<=[._])|(?<=[a-z\d])(?=[A-Z])/);
const spaced = (name: string) => fold(parts(name).join(' '));
// A name that does not fit breaks between its parts.
const breaking = (name: string) => parts(name).flatMap((part) => [part, h('wbr')]);
const entry = (source: Source, name: string, ...detail: string[]) =>
  h(
    'li',
    {},
    h('a', { href: `#from=${source.from}` }, h('code', {}, ...breaking(name)), ...detail.map((text) => h('span', {}, text))),
  );

const browse = (list: Source[]) =>
  [...Map.groupBy(list, ({ pallet }) => pallet)].map(([pallet, members]) =>
    h(
      'details',
      {},
      h('summary', {}, pallet || 'Blocks, calls and events'),
      ...[...Map.groupBy(members, ({ kind }) => kind)].flatMap(([kind, found]) => [
        h('h3', {}, kind),
        h('ul', {}, ...found.map((source) => entry(source, source.name))),
      ]),
    ),
  );

const search = async () => {
  // A storage entry's changes are one step from its value.
  const list = [...(await all).values()].filter(({ kind }) => kind !== 'Changes');
  // Names are in the singular, and a word is found inside a longer one.
  const words = fold(field.value)
    .split(/\s+/)
    .map((word) => word.replace(/s$/, ''))
    .filter(Boolean);
  starters.hidden = words.length > 0;
  if (!words.length) return tree.replaceChildren(...browse(list));
  const found = list
    .map((source) => ({
      source,
      points: score(words, [
        [spaced(source.name), 4],
        [fold(source.from), 3],
        [fold(source.kind), 2],
        [fold(source.about), 1],
      ]),
    }))
    .filter(({ points }) => points)
    // Of two that match as well, the shorter name says more of it.
    .sort((a, b) => b.points - a.points || a.source.name.length - b.source.name.length)
    .slice(0, 50);
  tree.replaceChildren(
    found.length
      ? h('ul', {}, ...found.map(({ source }) => entry(source, source.from, source.about)))
      : h('p', {}, 'Nothing found.'),
  );
};

// ---- The controls ---------------------------------------------------------

const labelled = (text: string, control: HTMLElement) => h('label', {}, text, control);
const input = (name: string, value: string, placeholder: string, change: (value: string) => void) => {
  const box = h('input', { name, defaultValue: value, placeholder, autocomplete: 'off', spellcheck: false });
  box.onchange = () => {
    box.defaultValue = box.value;
    change(box.value.trim());
  };
  return box;
};

const spans = { all: 0, 'last hour': 300, 'last day': 7200, 'last week': 50_400, 'last month': 216_000 };

const control = (source: Source, now: URLSearchParams) => {
  const fields: Node[] = [];
  // A storage entry has two tables, with the same keys.
  if (source.kind === 'State' || source.kind === 'Changes') {
    const from = `${source.pallet}.${source.name}`;
    const keys = now.getAll('where').filter((where) => where.startsWith('key_'));
    const link = (textContent: string, from: string) =>
      h('a', {
        href: `#${new URLSearchParams([['from', from], ...keys.map((where) => ['where', where])])}`,
        ariaCurrent: from === source.from ? 'true' : null,
        name: textContent,
        textContent,
      });
    fields.push(h('p', {}, link('Value', from), link('Every change', `changes.${from}`)));
  }
  if (source.kind === 'Functions')
    source.inputs.forEach(([name, type], i) =>
      fields.push(
        labelled(
          name,
          input(`arg ${i}`, now.getAll('arg')[i] ?? '', type, (value) =>
            go((next) => {
              const values = source.inputs.map((_, k) => next.getAll('arg')[k] ?? '');
              values[i] = value;
              next.delete('arg');
              values.forEach((text) => next.append('arg', text));
            }),
          ),
        ),
      ),
    );
  if (history(source)) {
    const span = h('select', { name: 'last' }, ...Object.entries(spans).map(([text, blocks]) => new Option(text, String(blocks))));
    span.value = String(reach(now));
    span.onchange = () => go(put('last', span.value));
    fields.push(labelled('Blocks', span));
  }
  fields.push(
    labelled('At a block or a date', input('at', now.get('at') ?? '', 'now', (value) => go(put('at', value)))),
  );
  if (now.has('show'))
    fields.push(h('p', {}, h('a', { href: changed(put('show', '')), textContent: 'All columns' })));
  return fields;
};

// ---- The rows -------------------------------------------------------------

// A statement written by hand may bring more rows than a page can hold.
const most = 1000;

interface Leaf {
  path: string;
  type: DataType;
  values: unknown[];
}
// A struct is a column for each of its fields, all the way down.
const leaves = (path: string, type: DataType, values: unknown[]): Leaf[] =>
  type.typeId === Type.Struct
    ? type.children.flatMap(({ name, type }) =>
        leaves(
          `${path}.${name}`,
          type,
          values.map((value) => (value as Record<string, unknown> | null)?.[name]),
        ),
      )
    : [{ path, type, values }];

const print = (value: unknown, type: DataType): string => {
  if (value === null || value === undefined) return '';
  if (type.typeId === Type.Struct)
    return `{${type.children
      .map(({ name, type }) => ({ name, type, held: (value as Record<string, unknown>)[name] }))
      .filter(({ held }) => held != null)
      .map(({ name, type, held }) => `${name}: ${print(held, type)}`)
      .join(', ')}}`;
  if ('children' in type)
    return `[${Array.from(value as Iterable<unknown>, (item) => print(item, type.children[0].type)).join(', ')}]`;
  if (type.typeId === Type.Date) return new Date(value as number).toISOString().slice(0, 10);
  if (type.typeId === Type.Timestamp) return new Date(value as number).toISOString().replace('T', ' ');
  if (value instanceof Uint8Array) return `0x${value.toHex()}`;
  if (type.typeId === Type.Decimal && type.scale) {
    const digits = String(value).replace('-', '').padStart(type.scale + 1, '0');
    return `${(value as bigint) < 0 ? '-' : ''}${digits.slice(0, -type.scale)}.${digits.slice(-type.scale)}`;
  }
  return String(value);
};
const numeric = ({ typeId }: DataType) => typeId === Type.Int || typeId === Type.Float || typeId === Type.Decimal;

const title = (path: string) => {
  const end = path.lastIndexOf('.') + 1;
  return [h('span', {}, path.slice(0, end)), path.slice(end)];
};

const head = ({ path }: Leaf, shown: Leaf[], now: URLSearchParams) => {
  const order = now.get('order');
  const [down, up] = [order === `-${path}`, order === path];
  const where = now.getAll('where').find((text) => condition(text).path === path);
  const typed = where?.slice(path.length + 1).replace(/^= /, '') ?? '';
  const filter = input(`where ${path}`, typed, 'filter', (value) =>
    go((next) => {
      const others = next.getAll('where').filter((text) => condition(text).path !== path);
      next.delete('where');
      others.forEach((text) => next.append('where', text));
      const [, sign = '=', rest] = value.match(/^(<>|[<>]=?|!?=)?\s*(.*)$/)!;
      if (rest) next.append('where', `${path} ${sign} ${rest}`);
    }),
  );
  filter.ariaLabel = `Filter ${path}`;
  const hide = (next: URLSearchParams) => {
    next.delete('show');
    shown.filter((other) => other.path !== path).forEach((other) => next.append('show', other.path));
  };
  return h(
    'th',
    { scope: 'col', ariaSort: down ? 'descending' : up ? 'ascending' : null },
    h(
      'div',
      {},
      h('a', { name: `order ${path}`, href: changed(put('order', down ? path : up ? '' : `-${path}`)) }, ...title(path)),
      h('a', { href: changed(hide), ariaLabel: `Hide ${path}`, textContent: '×' }),
    ),
    filter,
  );
};

const cell = ({ type, values }: Leaf, i: number) =>
  h('td', { className: numeric(type) ? 'number' : '' }, print(values[i], type));

const result = (table: Table, source: Source | undefined, now: URLSearchParams) => {
  const used = [now.get('order')?.replace('-', ''), ...now.getAll('where').map((where) => condition(where).path)];
  const every = table.schema.fields.flatMap(({ name, type }, i) =>
    leaves(name, type, table.getChildAt(i).toArray() as unknown[]),
  );
  // A variant that no row holds is left out, when there are others.
  const held = ({ values }: Leaf) => values.some((value) => value != null);
  const shown = every.some(held)
    ? every.filter((leaf) => !leaf.path.includes('.') || used.includes(leaf.path) || held(leaf))
    : every;
  if (source?.single)
    return h(
      'table',
      { className: 'single' },
      ...shown.map((leaf) =>
        h('tr', {}, h('th', { scope: 'row' }, ...breaking(leaf.path.replace(/^value\./, ''))), cell(leaf, 0)),
      ),
    );
  return h(
    'table',
    {},
    h(
      'thead',
      {},
      h('tr', {}, ...shown.map((leaf) => (source ? head(leaf, shown, now) : h('th', { scope: 'col' }, leaf.path)))),
    ),
    h('tbody', {}, ...Array.from({ length: Math.min(table.numRows, most) }, (_, i) => h('tr', {}, ...shown.map((leaf) => cell(leaf, i))))),
  );
};

// ---- One path: the address, the statement, the rows ------------------------

let running = new AbortController();
const run = async () => {
  running.abort();
  running = new AbortController();
  const { signal } = running;
  const now = state();
  page.classList.toggle('picked', location.hash !== '');
  for (const link of starters.querySelectorAll('a')) link.ariaCurrent = link.hash === address() ? 'true' : null;
  status.textContent = 'Reading…';
  rows.dataset.waiting = '';
  try {
    const source = now.has('sql') ? undefined : (await all).get(now.get('from')!);
    if (signal.aborted) return;
    about.replaceChildren(
      h('h2', {}, h('a', { href: '#', ariaLabel: 'Back to the list' }, '← '), ...breaking(now.get('from') ?? 'Your statement')),
      h('p', {}, source?.about ?? ''),
    );
    if (!source && !now.has('sql')) throw new Error(`The chain has no ${now.get('from')}.`);
    draw(controls, ...(source ? control(source, now) : []));
    const missing = source?.kind === 'Functions' && source.inputs.find((_, i) => !now.getAll('arg')[i]);
    code.value = code.defaultValue = source ? statement(now, source) : now.get('sql')!;
    code.rows = code.value.split('\n').length;
    if (!source || missing) rows.replaceChildren();
    if (missing) throw new Error(`Fill in ${missing[0]}.`);
    const start = performance.now();
    const table = await query(code.value, signal);
    const time = ((performance.now() - start) / 1000).toFixed(1);
    draw(rows, result(table, source, now));
    rows.scrollTop = 0;
    const count = table.numRows;
    status.textContent = `${count.toLocaleString('en')} ${count === 1 ? 'row' : 'rows'} in ${time} s. `;
    if (count > most) status.append('The first 1,000 are below.');
    if (source && count === 100 && !now.has('limit'))
      status.append(h('a', { href: changed(put('limit', String(most))), textContent: 'Show 1,000' }));
    // After an error the last rows stay faint: they are not its answer.
    delete rows.dataset.waiting;
  } catch (error) {
    if (signal.aborted) return;
    status.textContent = (error as Error).message;
  }
};

const node = 'finney.shukuzo.org';
const copies: Record<string, (sql: string) => string> = {
  sql: (sql) => sql,
  terminal: (sql) =>
    `docker run --rm ghcr.io/shukuzo/shukuzo query --connect http://${node}:8815 -- '${sql.replaceAll("'", `'\\''`)}'`,
  python: (sql) => `# pip install adbc-driver-flightsql pyarrow
from adbc_driver_flightsql import dbapi

node = dbapi.connect("grpc+tls://${node}:443", autocommit=True)
rows = node.execute("""
${sql.replace(/\\|"""/g, (found) => found.replace(/./g, '\\$&'))}
""").fetchall()
`,
};
for (const button of document.querySelectorAll<HTMLButtonElement>('[data-copy]')) {
  const label = button.textContent;
  button.onclick = async () => {
    await navigator.clipboard.writeText(copies[button.dataset.copy!](code.value));
    button.textContent = 'Copied';
    setTimeout(() => (button.textContent = label), 1000);
  };
}

// Only an edited statement takes the controls' place.
const write = () => {
  if (code.value === code.defaultValue) run();
  else location.hash = `${new URLSearchParams({ sql: code.value })}`;
};
part('run').onclick = write;
code.onkeydown = (event) => {
  if (event.key === 'Enter' && (event.metaKey || event.ctrlKey)) write();
};
rows.onclick = ({ target }) => (target as Element).closest('td')?.classList.toggle('open');
field.oninput = search;
addEventListener('hashchange', run);
search();
run();
