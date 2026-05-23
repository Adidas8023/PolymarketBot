# Runtime Data

This directory is used by PolyBot at runtime.

Local files such as `config.json`, `trades.json`, `stats.json`, `proxy.json`,
and `console.log` are mutable bot state. They can include trading history,
wallet-related settings, Telegram settings, and other local-only information.

Keep real files local. Commit only sanitized `*.example.json` files.
