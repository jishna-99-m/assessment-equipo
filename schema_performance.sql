DROP TABLE IF EXISTS file_watermark,pipeline_config,visit_fact,visit_reject;
CREATE DATABASE IF NOT EXISTS visit_ingestion_performance;
USE visit_ingestion_performance;

CREATE TABLE IF NOT EXISTS pipeline_config (
  pipeline_name VARCHAR(50) PRIMARY KEY,
  source_dir VARCHAR(255) NOT NULL,
  file_pattern VARCHAR(100) NOT NULL,
  target_table VARCHAR(64) NOT NULL,
  key_column VARCHAR(64) NOT NULL,
  is_active TINYINT NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS file_watermark (
  pipeline_name VARCHAR(50) NOT NULL,
  file_name VARCHAR(255) NOT NULL,
  status VARCHAR(20) NOT NULL,
  checksum_sha256 CHAR(64) NULL,
  rows_read INT NOT NULL DEFAULT 0,
  valid_rows INT NOT NULL DEFAULT 0,
  accepted_candidates INT NOT NULL DEFAULT 0,
  rows_loaded INT NOT NULL DEFAULT 0,
  rows_rejected INT NOT NULL DEFAULT 0,
  inserted INT NOT NULL DEFAULT 0,
  updated INT NOT NULL DEFAULT 0,
  stale INT NOT NULL DEFAULT 0,
  unchanged INT NOT NULL DEFAULT 0,
  duplicates_superseded INT NOT NULL DEFAULT 0,
  processed_at DATETIME NOT NULL,
  PRIMARY KEY (pipeline_name, file_name),
  CHECK (status IN ('SUCCESS'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS visit_fact (
  visit_id VARCHAR(20) PRIMARY KEY,
  member_id VARCHAR(20) NOT NULL,
  visit_date DATE NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  updated_at DATETIME NOT NULL,
  source_file VARCHAR(255) NOT NULL,
  loaded_at DATETIME NOT NULL,
  INDEX idx_visit_fact_date (visit_date)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS visit_reject (
  reject_id BIGINT PRIMARY KEY AUTO_INCREMENT,
  source_file VARCHAR(255) NOT NULL,
  visit_id VARCHAR(20) NULL,
  raw_line VARCHAR(1000) NOT NULL,
  reject_reason VARCHAR(255) NOT NULL,
  rejected_at DATETIME NOT NULL,
  INDEX idx_reject_source (source_file)
) ENGINE=InnoDB;

-- One row for every fact version that actually became current.
-- The latest version per visit_id is the independent reconciliation source.
CREATE TABLE IF NOT EXISTS visit_history (
  history_id BIGINT PRIMARY KEY AUTO_INCREMENT,
  visit_id VARCHAR(20) NOT NULL,
  member_id VARCHAR(20) NOT NULL,
  visit_date DATE NOT NULL,
  amount DECIMAL(12,2) NOT NULL,
  updated_at DATETIME NOT NULL,
  source_file VARCHAR(255) NOT NULL,
  loaded_at DATETIME NOT NULL,
  INDEX idx_history_visit_updated (visit_id, updated_at, history_id),
  INDEX idx_history_date (visit_date)
) ENGINE=InnoDB;

INSERT INTO pipeline_config
  (pipeline_name, source_dir, file_pattern, target_table, key_column, is_active)
VALUES
  ('visit_ingestion', './inbox', 'visits_*.csv', 'visit_fact', 'visit_id', 1)
ON DUPLICATE KEY UPDATE
  source_dir=VALUES(source_dir),
  file_pattern=VALUES(file_pattern),
  target_table=VALUES(target_table),
  key_column=VALUES(key_column),
  is_active=VALUES(is_active);
