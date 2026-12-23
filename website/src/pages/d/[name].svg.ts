// The documentation's drawings, each served on its own for its page's slot.
import type { APIRoute } from 'astro';
import { bareSvg } from '../../lib/drawing-svg.mjs';

const files = import.meta.glob<string>('../../content/docs/drawings/*.svg', { query: '?raw', import: 'default', eager: true });
const byName = new Map(Object.entries(files).map(([path, source]) => [path.slice(path.lastIndexOf('/') + 1, -4), bareSvg(source)]));

export const getStaticPaths = () => [...byName.keys()].map((name) => ({ params: { name } }));

export const GET: APIRoute = ({ params }) => new Response(byName.get(params.name!), { headers: { 'Content-Type': 'image/svg+xml' } });
