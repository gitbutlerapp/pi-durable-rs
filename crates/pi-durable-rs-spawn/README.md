# pi-durable-rs-spawn

Starts child processes that get only the file descriptors they are given. On macOS a socket or pipe gets
close-on-exec only after it is made, so a child that std or tokio starts on another thread at that moment inherits it.
This crate starts children on macOS with `posix_spawn` and `POSIX_SPAWN_CLOEXEC_DEFAULT`. On other systems it uses
std's and tokio's `Command`. Its `Command` follows tokio's.

It is one of the crates of [pi-durable-rs](https://github.com/gitbutlerapp/pi-durable-rs), a Rust implementation of
[pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable) and the pi packages it uses.

## Example

```rust
#[tokio::main]
async fn main() -> std::io::Result<()> {
    let output = pi_durable_rs_spawn::Command::new("echo").arg("hello").output().await?;
    assert_eq!(output.stdout, b"hello\n");
    Ok(())
}
```

## License

MIT, in [LICENSE](LICENSE). pi-durable-rs is derived from pi (Copyright (c) 2026 Earendil Inc., MIT).
[THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES) has the notices of the other projects it embeds or adapts code from.
