# Design notes

## File identity and idempotency
The file's SHA-256 is calculated by reading fixed 1 MiB blocks. A successful
watermark stores the digest. Same name + same digest means no-op. Same name +
different digest means integrity error; the prior result is left untouched.
The watermark is inserted in the same transaction as all file effects.

## Transactions
Each file is one transaction. The transaction starts before file parsing.
Rejects, fact inserts/updates, accepted history versions and watermark are all
written before one commit. Exceptions roll back all MySQL effects. The local
SQLite staging file is temporary and removed whether the transaction succeeds
or fails.

## Validation and duplicate policy
Field validation happens before deduplication. Valid rows are streamed into a
temporary disk-backed SQLite table. A composite index supports per-key maximum
timestamp lookups. The implementation then visits distinct keys and queries
their latest timestamp. Older versions and repeated identical latest copies
are counted as duplicates/superseded. If distinct payloads share the latest
timestamp, all rows at that latest timestamp for the key are rejected and the
key is not applied from that file.

## Cross-batch duplicates
Batches are only an input/staging optimization; they do not define the
deduplication boundary. Every valid row from the file is staged in SQLite.
Deduplication runs after the stream finishes, against the complete staged file.
Therefore duplicate keys split across any two input batches are still resolved
globally and deterministically without holding all raw records in Python RAM.

## Existing target rows
A strictly newer timestamp updates the fact and appends a history version.
An older timestamp is stale. An equal timestamp with identical values is a
no-op; an equal timestamp with different values is rejected. A conflicting
candidate never overwrites the fact.

## Reconciliation
`visit_history` stores each version that actually became current. For a
selected visit date, reconciliation ranks versions per key and selects the
latest accepted version. It compares the expected aggregate and row-level
membership against `visit_fact`. A moved visit date is represented correctly:
the previous date no longer includes the visit in its latest expected state.

## Identifier safety
Configuration is read from `pipeline_config`. SQL identifiers cannot be
bound as values, so the configured target and key are checked against explicit
allowlists before any identifier-dependent behavior. All data values use
parameterized statements.

## Performance and memory
The input file is streamed using Python's CSV iterator. The SHA-256 pass uses
1 MiB blocks. Valid rows are staged in small batches in a temporary SQLite
database on disk; Python memory is bounded by the batch size plus the current
key's latest rows. The implementation does not build a 100,000-row list.
