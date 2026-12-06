# The SDK's node options

`run.txt` lists every long option and alias of `sc_cli::RunCmd` at polkadot-sdk revision
`cacb4310f20c7cac83eb3ccd8ed5a5ad4212608a`, one per line, sorted: its name, then `flag` for none,
`value` for one, `values` for one or more and `optional` for none or one. `help` and `version` are
left out.

It is printed by building `RunCmd::command()` with clap 4.5.48, reading each argument's long name,
its aliases, its action and its value count. Regenerate it when the SDK revision changes.
