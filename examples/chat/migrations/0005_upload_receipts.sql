ALTER TABLE attachments ADD COLUMN submission_key TEXT;
ALTER TABLE attachments ADD COLUMN digest BLOB;
CREATE UNIQUE INDEX upload_receipts ON attachments(room, uploader, submission_key);
