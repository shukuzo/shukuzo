---
title: Public node
documentTitle: Public Bittensor node for SQL and JSON-RPC | Shukuzo
lede: Query finney.shukuzo.org, a Shukuzo node that keeps every Finney block, without an account or a key.
---

| Interface | Address |
|---|---|
| JSON-RPC | `wss://finney.shukuzo.org` or `https://finney.shukuzo.org` |
| SQL | `grpc+tls://finney.shukuzo.org:443` |
| `shukuzo query` | `http://finney.shukuzo.org:8815` |

The [SQL playground](/playground) queries it from your browser.

JSON-RPC takes 1,200 calls a minute on each connection. The node is a single server, so run [your own](/docs/quick-start) for anything that must stay up.

## btcli

```sh
btcli --network wss://finney.shukuzo.org subnets show 1
```

## Python

```python
import bittensor as bt

sub = bt.Subtensor("wss://finney.shukuzo.org")
sub.subnets.metagraph(1)
```

SQL needs `pip install adbc-driver-flightsql pyarrow`:

```python
from adbc_driver_flightsql import dbapi

node = dbapi.connect("grpc+tls://finney.shukuzo.org:443", autocommit=True)
rows = node.execute("""
    SELECT key_0 AS netuid, value AS tao_rao
    FROM SubtensorModule.SubnetTAO
    ORDER BY tao_rao DESC LIMIT 5
""").fetchall()
```

## JavaScript

```js
const response = await fetch('https://finney.shukuzo.org', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'chain_getHeader', params: [] }),
});
const { result } = await response.json();
```

## Command line

`shukuzo query` runs SQL without a node of your own:

```sh
docker run --rm ghcr.io/shukuzo/shukuzo query --connect http://finney.shukuzo.org:8815 \
  "SELECT key_0 AS netuid, value AS tao_rao FROM SubtensorModule.SubnetTAO ORDER BY tao_rao DESC LIMIT 5"
```

```text
netuid    tao_rao
     0    5795559475959073
    51     185597143600593
    64     181034479753290
     4     128121517087946
     8      95146175372695
```

[Storage examples](/docs/recipes) and [Block examples](/docs/block-examples) have more statements to run.
