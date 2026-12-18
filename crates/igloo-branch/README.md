# Branch snapshot preview

This crate provides process-local branch metadata and materialized, keyed branch
views. It does not provide cross-process isolation or a cross-source snapshot.
Use one authoritative `BranchManager` and one `ObjectStoreOverlayStore` for a
storage prefix; multiple writers require external coordination.

The supported mutation path starts with owned, immutable Arrow batches. The
caller must establish their source consistency before constructing a snapshot.
The snapshot requires one explicitly named, non-null, unique UTF-8 or Int64 key column.
`commit_first_snapshot` atomically stores both the original and first changed
view. Later inserts, deletes and updates require the current revision; stale
writers fail. `delete_keys` takes type-tagged canonical keys (`s:` for UTF-8,
`i:` for signed Int64); `canonical_keys` produces them from a batch. Data is
written only to the overlay. Historical full snapshots
count against the quota until branch deletion.

An unchanged branch delegates reads to its base provider. Once materialized,
reads use the stored branch snapshot. This is not a cross-source snapshot and
cannot guarantee consistency for an arbitrary changing external provider.
Unsupported keys, unrecognized operations and non-main parents fail closed.
`IcebergRefTableProvider` delegates only to a trusted `IcebergRefProvider`
whose attested snapshot ID matches the branch metadata; no Iceberg catalog
ref is created or promoted. The real Iceberg provider adapter is not yet wired. Metadata is not durable across process restarts; existing overlay data
prevents reusing a branch name with nonempty storage. An out-of-runtime manager
uses lazy expiration unless background cleanup is explicitly started in a Tokio
runtime.

Diff counts are net inserted/deleted keys; updated rows appear among at most 20
samples. Unsupported Arrow row types fail rather than yield incomplete diffs.
