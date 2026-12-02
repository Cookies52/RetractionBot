CREATE TABLE `retractions` (
  `timestamp` TIMESTAMP NOT NULL,
  `origin` varbinary(20) NOT NULL,
  `original_doi` varbinary(200) NOT NULL,
  `retraction_doi` varbinary(200) NOT NULL,
  `original_pmid` varbinary(200) NOT NULL,
  `retraction_pmid` varbinary(200) NOT NULL,
  `retraction_nature` varbinary(200) NOT NULL,
  `url` varbinary(5000) NOT NULL,
  `notice_date` DATE NULL,
  `source_record_id` varbinary(64) NULL,
  UNIQUE KEY `source_record_id` (`source_record_id`),
  KEY `original_doi` (`original_doi`),
  KEY `original_pmid` (`original_pmid`)
) ENGINE=Aria;

CREATE TABLE `edit_log` (
  `timestamp` TIMESTAMP NOT NULL,
  `domain` varbinary(20) NOT NULL,
  `page_title` varbinary(255) NOT NULL,
  `original_doi` varbinary(200) NOT NULL,
  `retraction_doi` varbinary(200) NOT NULL,
  `original_pmid` varbinary(200) NOT NULL,
  `retraction_pmid` varbinary(200) NOT NULL
) ENGINE=Aria;

-- Existing installations: stop refresh and bot jobs, back up the database,
-- and apply migrations/001-snapshot-schema.sql before the first refresh.
-- A successful refresh retains the previous live table as retractions_old.
-- See docs/snapshot-refresh.md for deployment and recovery instructions.
