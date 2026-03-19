# Epoch Cache

Epoch Cache is a Rust cache engine for replaceable, versioned objects. Tenants have independent byte and refresh budgets. Every refresh carries a lease, and a hard purge retires leases before their completions can make a copy visible.

```sh
cargo test --locked
```
