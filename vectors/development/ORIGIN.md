# Development genesis

`dev-raw.json.zst` contains the unchanged output of Subtensor's node
`build-spec --dev --raw --disable-default-bootnode` from Subtensor commit `d1718c99c`, built with the
production profile and `metadata-hash` on x86-64 Linux.

The decompressed document is 5,282,781 bytes with SHA-256
`1c9d17764b442979d2b8121732e4576e9e1ea38bed73b2804a93c47fecee4f57`.
Its raw genesis contains 113 top entries and no child entries. The genesis
runtime has BLAKE2-256
`2ac850cd714946f74ae9d57c21eefad35531705b44fc3dc61984a55e1f2632a0`.

The single authority is `//One`; `//Alice` is sudo. The genesis patch in
`development.json` follows that release's `node/src/chain_spec/localnet.rs`, without an additional
funded wallet.
