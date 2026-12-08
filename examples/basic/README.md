# basic

A minimal terminal chat on `pi-durable-rs`. You type a message, the model's answer streams in as it arrives, and
then you type the next one. Each message goes to the model with the conversation so far. It has no tools and no
commands. Ctrl-D ends the chat.

![A chat of two questions about Galdhøpiggen](screenshot.png)

## What it shows

[`src/main.rs`](src/main.rs) is one file of about 200 lines. It shows how to:

- open a `Harness` over `MemoryStorage`, with a model registry that holds pi-durable-rs-ai's Anthropic provider
- create the root conversation with the model it answers with
- submit each line as user input with `Conversation::submit`, and wait for the run to answer with
  `Submission::wait`
- stream the answer by watching the conversation with `Conversation::watch`: the Harness commits the answer being
  generated to the conversation's `pi.live` document about every 100 ms, and the program prints the text each commit
  adds

The storage lives in memory, so the chat ends with the process. A SQLite storage would keep it across restarts.

## Running it

It needs an Anthropic API key in `ANTHROPIC_API_KEY`:

```sh
export ANTHROPIC_API_KEY=sk-ant-...
cargo run -p basic
```

The model is `claude-sonnet-4-6` unless you pick another from the Anthropic catalog of pi-durable-rs-ai:

```sh
cargo run -p basic -- --model claude-haiku-4-5
```

The key may also be an Anthropic OAuth token (`sk-ant-oat...`), such as the access token of a pi login with a Claude
Pro or Max subscription. pi-durable-rs-ai sees the prefix and sends it as OAuth. The token expires after a few hours,
and this example doesn't refresh it.
