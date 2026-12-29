# Configuration pricing authority

`GET /v1/pricing` uses the same authentication boundary and caller model whitelist as `/v1/models`. The existing catalog keeps its `pricing` status string. The snapshot is `model_price_snapshot/v1`, authority `router-config`, valid for 300 seconds, and excludes runtime health, credentials, entitlement details and quota. Responses are private and not cached by shared intermediaries.

Each sorted model contains id, provider, upstream_model, status, unit and nullable input/output/cached input rates in USD per million tokens. Unknown models have null rates; explicit zero rates remain priced. Config input/output rates must be present, finite and nonnegative. Cached zero is distinct from an omitted cached rate.

The SHA256 fingerprint covers compact JSON arrays of `[id,provider,upstream_model,status,unit,input,output,cached]`, sorted by id. Rate positions use lowercase 16-digit IEEE754 binary64 bit strings, or null, making the Go and Clojure encodings identical independently of decimal formatting. Timestamps are excluded; identity and every rate are included. Filtering happens before fingerprinting. Changing a denied model cannot change a caller's fingerprint.

Live OMH cost selection reads this endpoint using its injected HTTP client and clock. Expired, invalid or unavailable snapshots fail closed. `--catalog-file` explicitly selects offline compatibility with the legacy local price file; a local file never overrides a valid live snapshot. Remote decision contexts carry a pricing fingerprint and reject a decision with a different current pricing fingerprint. Existing apply and rollback mechanics are preserved.

The Go and Clojure fixture files contain identical bytes (`internal/pricing/testdata/snapshot.json` and DAG `test/fixtures/pricing/snapshot.json`). Tests validate the same fingerprint and known/unknown distinction. No live OMH state or running router configuration is changed by these tests.
