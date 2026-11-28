# Development Guide

## Prerequisites
- Rust stable toolchain (`1.89+`) with `rustfmt` and `clippy`
- Python `3.11+`
- Node.js `20+` and `pnpm`

## Build & Test Commands

```bash
# Rust workspace checks
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace --release

# Python SDK tests
PYTHONPATH=clients/python/src python3 -m unittest discover -s clients/python/tests

# TypeScript SDK build & tests
cd clients/typescript && pnpm install && pnpm typecheck && pnpm build && pnpm test

# Cross-language end-to-end acceptance test
python3 tests/acceptance_e2e.py

# Benchmarks
cargo run --release -p minikv-bench
```
