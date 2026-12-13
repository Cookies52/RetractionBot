# Snapshot deployment and recovery

Requires MariaDB 10.6.1 or later with atomic `RENAME TABLE` for Aria.
Stop refresh and wiki editing jobs, and back up the database before migrating.
For an existing installation, execute `migrations/001-snapshot-schema.sql`
against the configured bot database. For a new database, use `schema.sql`.
Inspect `SHOW CREATE TABLE retractions` to verify the engine, columns and
indexes (the migration does not correct an incorrectly defined existing index).
The job checks the required columns and Aria engine before fetching the feed.
The refresh account must have SELECT, CREATE, INSERT, ALTER and DROP privileges
on the relevant tables, including privileges needed for RENAME TABLE. Verify
these using the deployment account in a disposable database before rollout.

Run a full successful `python -m src.RetractionBot.find_retractions` with the
new code before restarting wiki edits. Review the log for the CSV hash, download
UTC time, skipped records and missing dates. Legacy rows do not have source IDs
until the first successful refresh; their total and status counts are still checked.

The loader rejects any decrease in usable row count, disappearance of a previously
usable source record ID, or decrease in any normalized event-type count. These
are deliberately conservative guards, not proof of completeness. A legitimate
source deletion, correction of an identifier, or change of event type can trigger
this guard. Compare the official source revision and verify the changes before
setting `db.allow_large_snapshot_shrink: true` for one refresh. Remove the override
immediately afterwards. Do not automate retries with the override enabled.
The CSV SHA-256 identifies the bytes retrieved, not an authenticated upstream commit.

The prior live snapshot is retained as `retractions_old` after publication. The
next refresh replaces that backup only after staging succeeds. If rollback is
needed, stop all jobs, back up both tables, verify their schemas and data, and
use a single atomic rename (ensure `retractions_failed` does not already exist):

```sql
RENAME TABLE retractions TO retractions_failed,
             retractions_old TO retractions;
```

Reapply the migration if the restored table predates it. Do not resume the bot
until the restored data and schema have been verified. Keep independent backups;
`retractions_old` is not a substitute for them.

Run the offline importer tests and the MariaDB integration workflow before
merging. The integration job uses disposable databases and a synthetic feed;
production privileges and live-feed behavior require separate validation.

## First refresh of a legacy database

The previous importer could store papers with neither a usable DOI nor a
usable PMID. The new importer excludes these rows and retains usable notices
that the old duplicate check skipped. Even the same complete CSV may therefore
produce a smaller table or fewer rows of one status. Expect the normal guard
to stop that first refresh if counts decrease.

Keep scheduled jobs stopped. Compare the downloaded CSV hash and row counts
with the official source. Reconcile losses against the old table, including
missing or placeholder paper identifiers. Investigate any unexplained drop.
Only after verifying the differences, set `allow_large_snapshot_shrink: true`
under the existing `db` section for **one manual importer run**. This also
bypasses the source ID and event count checks. Remove the setting immediately,
including on failure. Verify the published rows, source IDs and the backup
before restarting. A second successful refresh rotates the backup, so retain
an independent copy of the original tables.
