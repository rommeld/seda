ALTER TABLE runs ADD COLUMN status TEXT NOT NULL DEFAULT 'queued'
    CHECK(status IN ('queued','running','completed','failed','interrupted'));
ALTER TABLE runs ADD COLUMN enqueued_ms INTEGER;
ALTER TABLE runs ADD COLUMN claimed_ms INTEGER;
ALTER TABLE runs ADD COLUMN ended_ms INTEGER;
ALTER TABLE runs ADD COLUMN failure TEXT CHECK(length(failure) BETWEEN 1 AND 32);
UPDATE runs SET status = CASE (SELECT state FROM messages WHERE room=runs.room AND sequence=runs.output)
    WHEN 'Queued' THEN 'queued' WHEN 'Streaming' THEN 'running'
    WHEN 'Complete' THEN 'completed' ELSE 'failed' END;
CREATE INDEX pending ON runs(status,enqueued_ms,room,output);
INSERT OR IGNORE INTO agents(room,id,label,enabled,config)
VALUES(42,8,'Assistant',1,'{"model":"llama3.2:1b","instructions":"Answer the last speaker briefly."}');
