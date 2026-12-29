import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const cargo = readFileSync(resolve('../Cargo.toml'), 'utf8');
export const version = cargo.match(/\[workspace\.package\][\s\S]*?\nversion\s*=\s*"([^"]+)"/)![1];

export const ports = { p2p: 30333, rpc: 9944, flight: 8815, prometheus: 9615 } as const;

// The source repository.
export const repo = 'https://github.com/shukuzo/shukuzo';

export const discord = 'https://discord.gg/EbV428WbZk';

// The masthead's links. `phone` keeps a link in the narrow bar.
export const siteNav = [
  { href: '/docs/how-it-works', label: 'How it works' },
  { href: '/#numbers', label: 'Comparison' },
  { href: '/docs', label: 'Docs', phone: true },
  { href: '/playground', label: 'Playground', phone: true },
  { href: repo, label: 'Source' },
  { href: discord, label: 'Discord' },
];
