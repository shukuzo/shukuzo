---
title: Build
documentTitle: Build a Bittensor node from source | Shukuzo
lede: Install the prerequisites and build the shukuzo binary on Linux or macOS.
---

## Prerequisites

Running a node requires Linux. `query`, `status`, `prove`, `verify` and `check-store` work on Linux and macOS.

- `rustup` for the pinned toolchain
- `protoc` for Substrate's networking crates
- clang with libclang, and a C++ compiler, for bundled native libraries
- git and network access to fetch the pinned Subtensor SDK

### Debian or Ubuntu

```sh
sudo apt update
sudo apt install -y build-essential clang libclang-dev \
  protobuf-compiler git curl
```

### Fedora

```sh
sudo dnf install -y clang clang-devel gcc-c++ protobuf-compiler git curl
```

### Arch Linux

```sh
sudo pacman -S --needed base-devel clang protobuf git curl
```

### macOS

```sh
xcode-select --install
brew install protobuf
```

### rustup

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source ~/.cargo/env
```

## The toolchain

`rust-toolchain.toml` pins Rust 1.100.0, and rustup installs it on the first `cargo` command.

## Build the release binary

```sh
cargo build --locked --release -p shukuzo
```

Produces `target/release/shukuzo`. The `release` profile uses LTO, which is slow and memory-heavy. Ignore Cargo's duplicate `sc-informant` warning. The build uses `vendor/sc-informant`.

## Build a debug binary

```sh
cargo build --locked -p shukuzo
```

Produces `target/debug/shukuzo`, which builds faster and runs much more slowly.

## Put it on your PATH

Copy `target/release/shukuzo` onto your `PATH`, such as `/usr/local/bin` (expected by the [Service](/docs/service) unit).
