# pi-durable-rs

Durable agent sessions for the pi coding agent: the harness that runs an agent's turns, tools and tasks, the
scheduler, storage in SQLite or in memory, and the execution environments that tools run in. It reads and writes the
same SQLite databases as the TypeScript pi-durable.

It is one of the crates of [pi-durable-rs](https://github.com/gitbutlerapp/pi-durable-rs), a Rust implementation of
[pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable) and the pi packages it uses.

## Features

The `test-hooks` feature is unstable and only for the tests of this workspace. It has no semver guarantee.

## License

MIT, in [LICENSE](LICENSE). pi-durable-rs is derived from pi (Copyright (c) 2026 Earendil Inc., MIT).
[THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES) has the notices of the other projects it embeds or adapts code from.
