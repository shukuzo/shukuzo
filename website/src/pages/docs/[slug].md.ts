// Each documentation page as Markdown, at /docs/<slug>.md; /docs itself is
// /docs/index.md.
import type { APIRoute, GetStaticPaths } from 'astro';
import { documentation, markdownOf, markdownResponse } from '../../lib/docs-text';

export const getStaticPaths: GetStaticPaths = async () =>
  (await documentation()).map(({ slug, entry }) => ({ params: { slug }, props: { entry } }));

export const GET: APIRoute = ({ props }) => markdownResponse(markdownOf(props.entry));
