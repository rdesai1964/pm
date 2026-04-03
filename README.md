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

## Load Generator

Run the multithreaded gRPC client with:

```bash
cargo run --bin loadgen -- loadgen.json universe.json
```

The load generator:

- starts `threads` worker threads from the JSON config
- keeps a thread-local copy of the parsed config
- picks an API call by weighted `percentage`
- sleeps for `thinktime` milliseconds after each call
- reloads `loadgen.json` after every 1000 operations per thread
- reads `universe.json` once at startup

Example `loadgen.json`:

```json
{
  "endpoint": "http://127.0.0.1:50051",
  "threads": 4,
  "api_calls": [
    {
      "thinktime": 10,
      "percentage": 50,
      "operation": "C",
      "bucket-selector": "universe",
      "keyrange-selector": "One",
      "object-selector": "universe-populated",
      "size-selector": [
        { "id": 1, "name": "alpha" },
        { "id": 2, "name": "beta" }
      ]
    },
    {
      "thinktime": 5,
      "percentage": 50,
      "operation": "R",
      "bucket-selector": "universe",
      "keyrange-selector": "Any",
      "object-selector": "universe-intended",
      "size-selector": {}
    }
  ]
}
```

Example `universe.json`:

```json
{
  "buckets": [
    { "name": "bucket-a", "priority": 70 },
    { "name": "bucket-b", "priority": 30 }
  ],
  "keyranges": {
    "intended": 1000,
    "populated": 250
  },
  "opranges": {
    "get": { "objects_populated": 500 },
    "put": { "objects_populated": 500 },
    "delete": { "objects_populated": 500 },
    "error": { "objects_populated": 100 }
  }
}
```

Selector rules:

- a string literal resolves directly to a string value
- any non-string JSON value in `size-selector` is serialized and sent as the JSON payload
- an array selector chooses one element at random
- `{ "start": 1, "end": 100 }` chooses a random integer in that range
- `{ "pattern": "object-{0}", "values": [...] }` fills placeholders using sampled selector values
- `bucket-selector: "universe"` chooses uniformly at random from the buckets in `universe.json`
- `keyrange-selector: "One"` picks one random keyrange per thread and reuses it on that thread
- `keyrange-selector: "Any"` picks a new random keyrange on every call
- `keyrange-selector: 17` or `"17"` uses that literal keyrange
- `object-selector: "universe-populated"` generates names from populated keyranges
- `object-selector: "universe-intended"` generates names from intended keyranges
- `object-selector: "universe-error"` generates names in the `ERROR` oprange

Universe object naming:

- object names are generated as `kr<keyrange>.<OP>.<object>`
- `<OP>` is `GET`, `PUT`, `DELETE`, or `ERROR`
- `Read` and `Stat` use `GET`
- `Create` and `Update` use `PUT`
- `Delete` uses `DELETE`
- bucket `priority` is accepted from `universe.json` but not used by the client
