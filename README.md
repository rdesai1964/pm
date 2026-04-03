# gRPC Object Server

This is a Rust gRPC server backed by the local filesystem.

`CreateObject` takes three parameters:

- `bucket`
- `object`
- `objectsize`

`objectsize` is a JSON string payload. The server validates that it is valid JSON and writes that JSON into `backend/<bucket>/<object>`.

## RPCs

- `CreateObject(bucket, object, objectsize)`
- `ReadObject(bucket, object)`
- `UpdateObject(bucket, object, objectsize)`
- `DeleteObject(bucket, object)`
- `ListObjects(bucket)`
- `StatObject(bucket, object)`

## Run

```bash
cargo run
```

The server listens on `0.0.0.0:50051` by default.

## Notes

- Rust sources are in `src/main.rs`.
- The protobuf contract is in `object_service.proto`.
- `build.rs` generates Rust gRPC bindings during the Cargo build.
- `ObjectMetadata.objectsize` in responses is the stored file size in bytes.
- Latency is tracked per RPC with per-thread counters.
- A dedicated background thread aggregates once per minute.
- `current_average_ms` covers the last 1-minute window.
- `long_term_average_ms` covers the last 5 one-minute windows.
