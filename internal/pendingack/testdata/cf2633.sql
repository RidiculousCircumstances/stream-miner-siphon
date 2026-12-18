BEGIN TRANSACTION;
CREATE TABLE pending_ack (
  installation_id TEXT NOT NULL,
  delivery_id INTEGER NOT NULL,
  idempotency_key TEXT NOT NULL,
  feed_alias TEXT NOT NULL,
  destination_alias TEXT NOT NULL,
  dataset_id INTEGER,
  dataset_name TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
  external_ref TEXT,
  claim_token TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_attempt_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
  PRIMARY KEY (installation_id, delivery_id)
);
INSERT INTO "pending_ack" VALUES('11111111-1111-4111-8111-111111111111',1,'fixture-key-1','feed','target',NULL,'fixture.bin','fixture-sha',1000000,NULL,'fixture-token-1','2026-12-18T08:16:28.727414665Z',NULL,0);
CREATE TABLE sink_attempt (
  installation_id TEXT NOT NULL,
  delivery_id INTEGER NOT NULL,
  idempotency_key TEXT NOT NULL,
  feed_alias TEXT NOT NULL,
  destination_alias TEXT NOT NULL,
  dataset_id INTEGER,
  dataset_name TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
  claim_token TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_attempt_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
  PRIMARY KEY (installation_id, delivery_id)
);
INSERT INTO "sink_attempt" VALUES('11111111-1111-4111-8111-111111111111',2,'fixture-key-2','feed','target',NULL,'fixture.bin','fixture-sha',1000000,'fixture-token-2','2026-12-18T08:16:28.727414665Z',NULL,0);
COMMIT;
