# Fuzz targets

Run the network parser targets with cargo-fuzz.

```sh
cargo install cargo-fuzz
cargo fuzz run fuzz_binary_protocol
cargo fuzz run fuzz_handshake
cargo fuzz run fuzz_acknowledge
cargo fuzz run fuzz_smux
```

| Target | What it protects |
|---|---|
| `fuzz_smux` | Production smux v1 decoder, including split, concatenated and malformed frames. |
| `fuzz_binary_protocol` | The 120-byte header parser — the first code to touch bytes off the wire. Also checks that a message this crate produced always re-parses. |
| `fuzz_handshake` | The agent's handshake JSON, which is parsed before any session state exists. |
| `fuzz_acknowledge` | Acknowledgement payloads, which drive the retransmission buffer. |

Each parser must accept or reject arbitrary input without panicking.
