-- +goose Up
-- The session that spawned this one through `ao spawn`, set once at spawn
-- and never changed. '' for a top-level session, or when the spawn named a
-- parent that does not exist or belongs to another project.
ALTER TABLE sessions ADD COLUMN parent_session_id TEXT NOT NULL DEFAULT '';
CREATE INDEX idx_sessions_parent ON sessions(parent_session_id) WHERE parent_session_id <> '';

-- +goose Down
DROP INDEX IF EXISTS idx_sessions_parent;
ALTER TABLE sessions DROP COLUMN parent_session_id;
