RUST_LOG=info cargo run --release --bin raiden-shredstream-proxy -- shredstream \
    --public-ip 127.0.0.1 \
    --src-bind-addr 127.0.0.1 \
    --src-bind-port 20001 \
    --grpc-service-port 9997 \
    --num-threads 4