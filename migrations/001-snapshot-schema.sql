-- Run with scheduled refresh and wiki jobs stopped, after a database backup.
-- MariaDB 10.6.1+ (atomic RENAME TABLE for Aria). Safe to run again.
ALTER TABLE retractions
    ADD COLUMN IF NOT EXISTS notice_date DATE NULL,
    ADD COLUMN IF NOT EXISTS source_record_id VARBINARY(64) NULL,
    ADD INDEX IF NOT EXISTS original_doi (original_doi),
    ADD INDEX IF NOT EXISTS original_pmid (original_pmid),
    ADD UNIQUE INDEX IF NOT EXISTS source_record_id (source_record_id);
