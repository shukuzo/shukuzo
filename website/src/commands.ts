// Command lines shown on the site, from Shukuzo's README. The last names the
// built binary by its path, so the three steps run as they stand. A command's
// later lines continue its first; a command without a name belongs to the
// step before it.
import { repo, version } from './site';

export const start = [
  { name: 'Clone', lines: [`git clone ${repo}`] },
  { lines: ['cd shukuzo'] },
  { name: 'Build', lines: ['cargo build --locked --release -p shukuzo'] },
  {
    name: 'Start',
    lines: ['./target/release/shukuzo'],
  },
];

// Selected startup lines without timestamps.
export const running = [
  `   Starting Shukuzo ${version} on Bittensor as a full node`,
  '    Syncing in warp mode',
  '    Running Prometheus server: addr=127.0.0.1:9615',
  '    Running JSON-RPC server: addr=127.0.0.1:9944,[::1]:9944',
  '    Running Flight SQL server: addr=127.0.0.1:8815,[::1]:8815',
  '    Waiting for 3 peers to warp, 0 connected',
];

export const query = [
  { lines: ['shukuzo query "SELECT block, encode(hash, \'hex\') AS hash FROM blocks ORDER BY block DESC LIMIT 5"'] },
];

export const docker = [
  {
    name: 'Start',
    lines: [
      'docker run -d --name shukuzo --restart unless-stopped \\',
      '  --stop-timeout 300 --network host \\',
      '  -v shukuzo:/data ghcr.io/shukuzo/shukuzo',
    ],
  },
  { name: 'Follow logs', lines: ['docker logs -f shukuzo'] },
];
