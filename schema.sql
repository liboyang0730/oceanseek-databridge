CREATE TABLE IF NOT EXISTS demo_assets (
  asset_id BIGINT PRIMARY KEY,
  category VARCHAR(32) NOT NULL,
  caption VARCHAR(512) NOT NULL,
  image_bytes MEDIUMBLOB NOT NULL,
  metadata JSON NOT NULL
);
CREATE TABLE IF NOT EXISTS demo_results (
  engine VARCHAR(16) NOT NULL,
  asset_id BIGINT NOT NULL,
  width INT NOT NULL,
  height INT NOT NULL,
  feature VECTOR(3) NOT NULL,
  result JSON NOT NULL,
  PRIMARY KEY (engine, asset_id)
);
