// What the playground can read, and the statement that reads it. A state is
// the page's address after the #:
//   from   a table or a function
//   arg    a function's inputs, one each
//   at     a block number or a date; without it, now
//   last   how many blocks back a history reads, 0 for all
//   where  a column, a comparison and a value; one each
//   order  the column that sorts, "-" before it for the largest first
//   show   the columns, one each; without it, all
//   limit  the most rows
//   sql    a statement written by hand, instead of all of these

export interface Source {
  from: string;
  kind: 'Tables' | 'State' | 'Changes' | 'Events' | 'Calls' | 'Functions';
  pallet: string;
  name: string;
  about: string;
  // A storage entry's keys or a function's inputs, each with its type.
  inputs: [name: string, type: string][];
  columns: string[];
  // One value: a storage entry without keys, or a function that returns no list.
  single: boolean;
}

export const catalogue = `SELECT kind, pallet, name, arguments, type,
  split_part(description, chr(10) || chr(10), 1) AS about
FROM metadata
WHERE last_block = (SELECT max(last_block) FROM metadata)
  AND kind IN ('entry', 'event', 'call', 'api')
ORDER BY pallet, name`;

const table = (from: string, about: string, columns: string[]): Source => ({
  from,
  kind: 'Tables',
  pallet: '',
  name: from,
  about,
  inputs: [],
  columns,
  single: false,
});
const tables = [
  table('blocks', 'Every block.', ['block', 'timestamp', 'hash', 'parent_hash', 'state_root', 'extrinsics_root']),
  table('extrinsics', 'Every extrinsic, with its signer.', ['block', 'timestamp', 'address.Id', 'hash', 'extrinsic', 'size']),
  table('calls', 'Every call in every extrinsic, with its signer.', ['block', 'timestamp', 'address.Id', 'pallet', 'name', 'extrinsic', 'call']),
  table('events', 'Every event, with the extrinsic that caused it.', ['block', 'timestamp', 'pallet', 'name', 'event', 'phase.ApplyExtrinsic']),
];

// "netuid integer, hotkey account" in its parts; a type can hold commas.
const inputs = (text: string): Source['inputs'] => {
  const parts: string[] = [];
  let depth = 0;
  for (const part of text.split(', ')) {
    if (depth) parts[parts.length - 1] += `, ${part}`;
    else parts.push(part);
    depth += part.split('(').length - part.split(')').length;
  }
  return parts.filter(Boolean).map((part) => {
    const space = part.indexOf(' ');
    return [part.slice(0, space), part.slice(space + 1)];
  });
};

type Row = Record<'kind' | 'pallet' | 'name' | 'arguments' | 'type' | 'about', string>;
export const sources = (rows: Row[]): Source[] => [
  ...tables,
  ...rows.flatMap((row): Source[] => {
    const { pallet, name } = row;
    const from = `${pallet}.${name}`;
    const about = row.about.replace(/\s+/g, ' ').trim();
    const args = inputs(row.arguments);
    const keys = args.map(([key]) => key);
    const one = { pallet, name, about, inputs: args, single: false };
    if (row.kind === 'event')
      return [{ ...one, from: `events.${from}`, kind: 'Events', columns: ['block', 'timestamp', 'value'] }];
    if (row.kind === 'call')
      return [{ ...one, from: `calls.${from}`, kind: 'Calls', columns: ['block', 'timestamp', 'extrinsic', 'address.Id', 'value'] }];
    if (row.kind === 'entry')
      return [
        { ...one, from, kind: 'State', columns: [...keys, 'value'], single: !keys.length },
        { ...one, from: `changes.${from}`, kind: 'Changes', columns: ['block', 'timestamp', ...keys, 'value'] },
      ];
    return [{ ...one, from, kind: 'Functions', columns: ['value'], single: !/^(option\()?list/.test(row.type) }];
  }),
];

export const history = ({ kind }: Source) => !['State', 'Functions'].includes(kind);

const quote = (text: string) => `'${text.replaceAll("'", "''")}'`;
const name = (path: string) =>
  path
    .split('.')
    .map((part) => (/^[a-z_]\w*$/i.test(part) ? part : `"${part}"`))
    .join('.');
// A value as it is typed: numbers, true, false, lists and structs stand as they are.
const literal = (text: string) =>
  /^(-?\d+(\.\d+)?|true|false|\[.*\]|\{.*\})$/.test(text)
    ? text
    : /^0x([\da-f]{2})*$/i.test(text)
      ? `X'${text.slice(2)}'`
      : quote(text);

export const condition = (where: string) => {
  const [, path, sign, value] = where.match(/^(\S+) (<>|[<>]=?|!?=) (.*)$/)!;
  return { path, sign, value };
};

// The blocks a history reads. The newest rows, and rows an index finds, come
// from any block; what must read every row starts with the last day.
export const reach = (state: URLSearchParams) => {
  if (state.has('last')) return Number(state.get('last'));
  const paths = state.getAll('where').map((where) => condition(where).path);
  const sorted = state.has('order') && !/^-?block$/.test(state.get('order')!);
  const found = paths.some((path) => /^(block|hash|key_0|address\.Id)$/.test(path));
  return !found && (sorted || paths.length) ? 7200 : 0;
};

export const statement = (state: URLSearchParams, source: Source) => {
  const { kind, columns, single } = source;
  const at = state.get('at');
  const version = !at ? '' : /^\d+$/.test(at) ? ` VERSION AS OF ${at}` : ` TIMESTAMP AS OF ${quote(at)}`;
  const from = name(source.from);

  const shown = state.getAll('show');
  const select = (shown.length ? shown : columns)
    .map((path) => (path.includes('.') ? `${name(path)} AS "${path}"` : name(path)))
    .join(', ');

  let read = from + version;
  if (kind === 'Functions') {
    // An input that is still missing stands by its name.
    const values = source.inputs.map(([input], i) => {
      const value = state.getAll('arg')[i];
      return value ? literal(value) : input;
    });
    if (at) values.push(/^\d+$/.test(at) ? `block => ${at}` : `timestamp => ${quote(at)}`);
    const call = `${from}(${values.join(', ')})`;
    if (single) return `SELECT ${call} AS value`;
    read = `UNNEST(${call}) AS t(value)`;
  }

  const last = history(source) && reach(state);
  const where = [
    ...state.getAll('where').map((text) => {
      const { path, sign, value } = condition(text);
      if (/^null$/i.test(value)) return `${name(path)} IS ${sign === '=' ? '' : 'NOT '}NULL`;
      return `${name(path)} ${sign} ${literal(value)}`;
    }),
    ...(last ? [`block > (SELECT max(block) FROM blocks${version}) - ${last}`] : []),
  ];

  const order = state.get('order') ?? (history(source) ? '-block' : '');
  const by = order.startsWith('-') ? `${name(order.slice(1))} DESC` : name(order);
  return [
    `SELECT ${select}`,
    `FROM ${read}`,
    ...(where.length ? [`WHERE ${where.join('\n  AND ')}`] : []),
    ...(order ? [`ORDER BY ${by}`] : []),
    ...(single ? [] : [`LIMIT ${state.get('limit') ?? 100}`]),
  ].join('\n');
};
