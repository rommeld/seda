UPDATE agents SET label='Planner', config=json_set(config,'$.instructions','Plan the next steps briefly.')
WHERE room=42 AND id=8 AND label='Assistant' AND version=1
AND config='{"model":"llama3.2:1b","instructions":"Answer the last speaker briefly."}'
AND NOT EXISTS (SELECT 1 FROM runs WHERE room=42 AND agent=8);
INSERT OR IGNORE INTO agents(room,id,label,enabled,config)
VALUES (42,9,'Critic',1,'{"model":"llama3.2:1b","instructions":"Review the risks briefly."}');
ALTER TABLE runs ADD COLUMN predecessor INTEGER;
CREATE UNIQUE INDEX successor ON runs(room,predecessor);
ALTER TABLE receipts ADD COLUMN result_output INTEGER;
