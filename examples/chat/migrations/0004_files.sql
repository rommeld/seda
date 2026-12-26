CREATE TABLE attachments (
    id TEXT PRIMARY KEY,
    room INTEGER NOT NULL REFERENCES rooms,
    uploader INTEGER NOT NULL REFERENCES humans
) STRICT;
CREATE INDEX room_attachments ON attachments(room);
