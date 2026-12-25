// The documentation's navigation: its groups and pages, in reading order.
// A page's slug is its file name in src/content/docs and its address under
// /docs; `index` is /docs itself.

export interface NavPage {
  slug: string;
  title: string;
}
export interface NavGroup {
  name: string;
  pages: NavPage[];
}

export const groups: NavGroup[] = [
  {
    name: 'Start',
    pages: [
      { slug: 'index', title: 'Overview' },
      { slug: 'quick-start', title: 'Quick start' },
      { slug: 'docker', title: 'Docker' },
      { slug: 'build', title: 'Build' },
      { slug: 'from-node-subtensor', title: 'Migration' },
    ],
  },
  {
    name: 'Run a node',
    pages: [
      { slug: 'keeping', title: 'Pruning' },
      { slug: 'service', title: 'Service' },
      { slug: 'ports', title: 'Ports' },
      { slug: 'data', title: 'Backups' },
      { slug: 'monitoring', title: 'Monitoring' },
      { slug: 'upgrading', title: 'Upgrading' },
      { slug: 'troubleshooting', title: 'Troubleshooting' },
    ],
  },
  {
    name: 'Query',
    pages: [
      { slug: 'public-node', title: 'Public node' },
      { slug: 'sql', title: 'SQL' },
      { slug: 'relations', title: 'Relations' },
      { slug: 'storage-entries', title: 'Storage entries' },
      { slug: 'functions', title: 'Functions' },
      { slug: 'recipes', title: 'Storage examples' },
      { slug: 'block-examples', title: 'Block examples' },
      { slug: 'json-rpc', title: 'JSON-RPC' },
      { slug: 'bittensor-tools', title: 'btcli and SDK' },
      { slug: 'proofs', title: 'Proofs' },
    ],
  },
  {
    name: 'Understand',
    pages: [
      { slug: 'how-it-works', title: 'How it works' },
      { slug: 'numbers', title: 'Comparison' },
      { slug: 'glossary', title: 'Glossary' },
    ],
  },
  {
    name: 'Reference',
    pages: [
      { slug: 'cli', title: 'CLI' },
      { slug: 'metrics', title: 'Metrics' },
      { slug: 'log-events', title: 'Logs' },
    ],
  },
];

export const href = (slug: string) => (slug === 'index' ? '/docs' : `/docs/${slug}`);

// Every page in reading order, with its group.
export const pages = groups.flatMap((group) => group.pages.map((page) => ({ ...page, group: group.name })));
