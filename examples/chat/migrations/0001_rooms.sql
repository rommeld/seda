CREATE TABLE humans (id INTEGER PRIMARY KEY, label TEXT NOT NULL) STRICT;
CREATE TABLE rooms (
    id INTEGER PRIMARY KEY,
    next_sequence INTEGER NOT NULL CHECK(next_sequence > 0),
    revision INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE TABLE members (
    room INTEGER NOT NULL REFERENCES rooms,
    human INTEGER NOT NULL REFERENCES humans,
    PRIMARY KEY (room, human)
) STRICT;
CREATE TABLE agents (
    room INTEGER NOT NULL REFERENCES rooms,
    id INTEGER NOT NULL,
    label TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 0 CHECK(enabled IN (0,1)),
    version INTEGER NOT NULL DEFAULT 1,
    config TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (room, id)
) STRICT;
CREATE TABLE messages (
    room INTEGER NOT NULL REFERENCES rooms,
    sequence INTEGER NOT NULL CHECK(sequence > 0),
    human INTEGER REFERENCES humans,
    agent INTEGER,
    body TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('Queued','Streaming','Failed','Complete')),
    CHECK((human IS NULL) <> (agent IS NULL)),
    CHECK(human IS NULL OR state = 'Complete'),
    FOREIGN KEY (room, agent) REFERENCES agents,
    PRIMARY KEY (room, sequence),
    UNIQUE (room, sequence, human),
    UNIQUE (room, sequence, agent),
    UNIQUE (room, sequence, state)
) STRICT;
CREATE TRIGGER immutable_update BEFORE UPDATE ON messages WHEN OLD.state = 'Complete'
BEGIN SELECT RAISE(ABORT, 'completed message'); END;
CREATE TRIGGER immutable_delete BEFORE DELETE ON messages WHEN OLD.state = 'Complete'
BEGIN SELECT RAISE(ABORT, 'completed message'); END;

CREATE TABLE receipts (
    room INTEGER NOT NULL,
    human INTEGER NOT NULL,
    submission_key TEXT NOT NULL,
    action TEXT NOT NULL,
    digest BLOB NOT NULL CHECK(length(digest) = 32),
    sequence INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY (room, human, submission_key),
    FOREIGN KEY (room, sequence, human) REFERENCES messages(room, sequence, human)
) STRICT;
CREATE TABLE runs (
    room INTEGER NOT NULL,
    output INTEGER NOT NULL,
    agent INTEGER NOT NULL,
    trigger_sequence INTEGER NOT NULL,
    human INTEGER NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1 CHECK(attempt > 0),
    version INTEGER NOT NULL,
    config TEXT NOT NULL,
    PRIMARY KEY (room, output),
    UNIQUE (room, trigger_sequence, agent, attempt),
    FOREIGN KEY (room, trigger_sequence, human) REFERENCES messages(room, sequence, human),
    FOREIGN KEY (room, output, agent) REFERENCES messages(room, sequence, agent)
) STRICT;
CREATE TABLE run_inputs (
    room INTEGER NOT NULL,
    output INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    sequence INTEGER NOT NULL,
    speaker TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'Complete' CHECK(state = 'Complete'),
    PRIMARY KEY (room, output, ordinal),
    FOREIGN KEY (room, output) REFERENCES runs,
    FOREIGN KEY (room, sequence, state) REFERENCES messages(room, sequence, state)
) STRICT;

CREATE VIEW timeline AS
SELECT m.*, coalesce(h.label, a.label) AS author FROM messages m
LEFT JOIN humans h ON h.id = m.human
LEFT JOIN agents a ON a.room = m.room AND a.id = m.agent;

INSERT INTO humans VALUES (1,'Alice'), (2,'Bob'), (3,'Eve');
INSERT INTO rooms (id,next_sequence) VALUES (42,2), (43,5);
INSERT INTO members VALUES (42,1), (42,2), (43,1), (43,2);
INSERT INTO agents (room,id,label) VALUES (42,2,'System'), (43,7,'Fixture agent');
INSERT INTO messages VALUES
    (42,1,NULL,2,'Welcome to room 42!','Complete'),
    (43,1,NULL,7,'Welcome to room 43!','Complete'),
    (43,2,NULL,7,'Example message','Queued'),
    (43,3,NULL,7,'Example message','Streaming'),
    (43,4,NULL,7,'Example message','Failed');
