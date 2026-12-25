// Flight SQL over gRPC-Web: one statement out, its rows back as an Arrow table.
import { tableFromIPC, type Table } from '@uwdata/flechette';

// The most a page takes in, in bytes.
const most = 16_000_000;

const join = (...parts: Uint8Array[]) => {
  const whole = new Uint8Array(parts.reduce((size, part) => size + part.length, 0));
  let at = 0;
  for (const part of parts) {
    whole.set(part, at);
    at += part.length;
  }
  return whole;
};

// A gRPC frame: a flag, a length and a message.
const frame = (message: Uint8Array) => {
  const head = new Uint8Array(5);
  new DataView(head.buffer).setUint32(1, message.length);
  return join(head, message);
};

// Protocol Buffers: every field of these messages is text or bytes.
const varint = (n: number): number[] => (n < 128 ? [n] : [(n & 127) | 128, ...varint(n >>> 7)]);
const field = (tag: number, value: Uint8Array | string) => {
  const bytes = typeof value === 'string' ? new TextEncoder().encode(value) : value;
  return join(Uint8Array.from([...varint((tag << 3) | 2), ...varint(bytes.length)]), bytes);
};
const fields = (message: Uint8Array) => {
  const found = new Map<number, Uint8Array>();
  let at = 0;
  const number = () => {
    let n = 0;
    for (let shift = 0; ; shift += 7) {
      const byte = message[at++];
      n |= (byte & 127) << shift;
      if (byte < 128) return n;
    }
  };
  while (at < message.length) {
    const tag = number() >>> 3;
    const size = number();
    found.set(tag, message.subarray(at, (at += size)));
  }
  return found;
};

const ticket = (sql: string) =>
  field(
    1,
    join(
      field(1, 'type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery'),
      field(2, field(1, sql)),
    ),
  );

// A FlightData message as Arrow's stream format holds it: the header behind
// its length, filled up to eight bytes, then the body.
const arrow = (data: Uint8Array) => {
  const message = fields(data);
  const header = message.get(2)!;
  const size = (header.length + 7) & ~7;
  const head = new Uint8Array(8 + size);
  const view = new DataView(head.buffer);
  view.setInt32(0, -1, true);
  view.setInt32(4, size, true);
  head.set(header, 8);
  return join(head, message.get(1000) ?? new Uint8Array());
};

export const query = async (sql: string, signal?: AbortSignal): Promise<Table> => {
  const response = await fetch('/arrow.flight.protocol.FlightService/DoGet', {
    method: 'POST',
    headers: { 'Content-Type': 'application/grpc-web+proto' },
    body: frame(ticket(sql)),
    signal,
  });
  if (!response.ok) throw new Error(`The node answered ${response.status}.`);
  const reader = response.body!.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  for (let next; !(next = await reader.read()).done; ) {
    chunks.push(next.value);
    size += next.value.length;
    if (size > most) {
      // The node stops with it.
      reader.cancel();
      throw new Error('The answer is larger than 16 MB. A LIMIT makes it smaller.');
    }
  }
  const answer = join(...chunks);
  const messages: Uint8Array[] = [];
  let status = response.headers;
  for (let at = 0; at + 5 <= size; ) {
    const start = at + 5;
    const end = start + new DataView(answer.buffer).getUint32(at + 1);
    const message = answer.subarray(start, end);
    // The last frame holds the trailers, a line each.
    if (answer[at] & 128)
      status = new Headers(
        new TextDecoder()
          .decode(message)
          .trim()
          .split('\r\n')
          .map((line) => [line.slice(0, line.indexOf(':')), line.slice(line.indexOf(':') + 1).trim()]),
      );
    else messages.push(message);
    at = end;
  }
  if (status.get('grpc-status') !== '0')
    throw new Error(decodeURIComponent(status.get('grpc-message') ?? 'The answer broke off.'));
  return tableFromIPC(messages.map(arrow), { useBigInt: true, useDecimalInt: true });
};
