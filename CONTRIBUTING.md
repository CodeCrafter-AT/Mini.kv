# Contributing to Mini KV Store

Contributions are welcome! Before submitting a pull request:

1. Run formatting and Clippy lints:
   ```bash
   cargo fmt --all -- --check
   cargo clippy --workspace --all-targets -- -D warnings
   ```
2. Run Rust, Python, TypeScript, and E2E acceptance tests:
   ```bash
   cargo test --workspace
   PYTHONPATH=clients/python/src python3 -m unittest discover -s clients/python/tests
   (cd clients/typescript && pnpm typecheck && pnpm test)
   python3 tests/acceptance_e2e.py
   ```
3. Never use `unsafe` Rust without explicit justification and documented safety invariants, and never weaken recovery or security checks.
