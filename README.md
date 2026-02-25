# Raiden Shredstream Proxy

Raiden Shredstream Proxy is a Jito Shredstream proxy style, that receive UDP Raw Shreds, and serves over GRPC server.

### Build from source
```bash
cargo build --release
```
The compiled binary is written to `target/release/raiden-shredstream-proxy`.

## Quick Start

RUST_LOG=info cargo run --release --bin raiden-shredstream-proxy -- shredstream \
    --public-ip 127.0.0.1 \
    --src-bind-addr 127.0.0.1 \
    --src-bind-port 20001 \
    --grpc-service-port 9998 \
    --num-threads 4

## Configuration Arguments
- `public-ip` , Public Ip, must match src-bind-addr argument
- `src-bind-addr` , Ip Address to attach UDP Socket to receive the Raw Shreds
- `src-bind-port` , port to attach UDP Socket to receive the Raw Shreds
- `grpc-service-port` , port to attach GRPC Server
- `num-threads` , number of threads to use in the runtime
