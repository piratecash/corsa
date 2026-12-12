-- Layered direct messages: two more delivery statuses and the per-contact
-- layer requirement.
--
-- awaiting_key is an outgoing message held until the recipient's layer key
-- is known; undeliverable is the terminal status of an outgoing message, its
-- reason kept in metadata. SQLite cannot widen a CHECK in place, so messages
-- is rebuilt exactly as in 0009: every arrival rowid, column byte and index
-- carries over. A binary whose catalog ends before this version refuses the
-- database afterwards; there is no way back for the installation.
ALTER TABLE messages RENAME TO h1_messages_v9;
CREATE TABLE messages (
 id TEXT NOT NULL,
 topic TEXT NOT NULL DEFAULT 'dm' CHECK(topic IN ('dm','global')),
 sender TEXT NOT NULL,
 recipient TEXT NOT NULL,
 body TEXT NOT NULL,
 flag TEXT NOT NULL DEFAULT '' CHECK(flag IN ('','immutable','sender-delete','any-delete','auto-delete-ttl')),
 delivery_status TEXT NOT NULL DEFAULT 'sent' CHECK(delivery_status IN ('sent','delivered','seen','awaiting_key','undeliverable')),
 ttl_seconds INTEGER NOT NULL DEFAULT 0,
 metadata TEXT NOT NULL DEFAULT '',
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL DEFAULT '',
 PRIMARY KEY (topic,id,sender,recipient)
);
INSERT INTO messages(rowid,id,topic,sender,recipient,body,flag,delivery_status,ttl_seconds,metadata,created_at,updated_at)
 SELECT rowid,id,topic,sender,recipient,body,flag,delivery_status,ttl_seconds,metadata,created_at,updated_at FROM h1_messages_v9;
DROP TABLE h1_messages_v9;
CREATE INDEX idx_messages_peer ON messages(topic,sender,recipient,created_at);
CREATE INDEX idx_messages_status ON messages(recipient,delivery_status);
CREATE INDEX idx_messages_created ON messages(created_at DESC);
CREATE INDEX idx_messages_ttl ON messages(flag,created_at) WHERE flag='auto-delete-ttl';
CREATE INDEX idx_messages_wire_id ON messages(id);

-- What this node has decided about one contact's layer of one kind. The
-- contact's verified record stays in the node's trust store; this row only
-- names record seqs. Optional parts are NULL when absent, never zero.
--
-- A record seq is an unsigned 64-bit counter, which INTEGER cannot hold, so
-- it is stored as twenty zero-padded decimal digits: exact, and ordered the
-- same way as text.
--
-- required_seq: the kind is required since the record of that seq.
-- released_seq: the user released the requirement at that seq; only a record
--   with the kind and a higher seq requires it again. Never both.
-- ek, ek_gen: the cached public encapsulation key and its generation.
-- downgraded_seq: the contact was seen to downgrade at that seq; it does not
--   expire with time.
-- negative_seq, negative_at: the latest live answer without the kind.
-- file_key_required: file transfers with the contact need a file key carried
--   under this kind's layer; like the requirement, it only grows.
CREATE TABLE contact_layer_requirements (
 network TEXT NOT NULL CHECK(network <> ''),
 self TEXT NOT NULL CHECK(length(self) = 40),
 peer TEXT NOT NULL CHECK(length(peer) = 40),
 kind INTEGER NOT NULL CHECK(kind BETWEEN 1 AND 255),
 required_seq TEXT CHECK(required_seq IS NULL OR (length(required_seq) = 20 AND required_seq NOT GLOB '*[^0-9]*' AND required_seq <= '18446744073709551615')),
 released_seq TEXT CHECK(released_seq IS NULL OR (length(released_seq) = 20 AND released_seq NOT GLOB '*[^0-9]*' AND released_seq <= '18446744073709551615')),
 ek BLOB CHECK(ek IS NULL OR (typeof(ek) = 'blob' AND length(ek) > 0)),
 ek_gen INTEGER CHECK(ek_gen IS NULL OR ek_gen BETWEEN 1 AND 4294967296),
 downgraded_seq TEXT CHECK(downgraded_seq IS NULL OR (length(downgraded_seq) = 20 AND downgraded_seq NOT GLOB '*[^0-9]*' AND downgraded_seq <= '18446744073709551615')),
 negative_seq TEXT CHECK(negative_seq IS NULL OR (length(negative_seq) = 20 AND negative_seq NOT GLOB '*[^0-9]*' AND negative_seq <= '18446744073709551615')),
 negative_at TEXT CHECK(negative_at IS NULL OR negative_at <> ''),
 key_conflicts INTEGER NOT NULL DEFAULT 0 CHECK(key_conflicts >= 0),
 checked_at TEXT CHECK(checked_at IS NULL OR checked_at <> ''),
 classic_until_keys INTEGER NOT NULL DEFAULT 0 CHECK(classic_until_keys IN (0,1)),
 file_key_required INTEGER NOT NULL DEFAULT 0 CHECK(file_key_required IN (0,1)),
 CHECK(required_seq IS NULL OR released_seq IS NULL),
 CHECK((ek IS NULL) = (ek_gen IS NULL)),
 CHECK((negative_seq IS NULL) = (negative_at IS NULL)),
 PRIMARY KEY (network,self,peer,kind)
);

-- The key id pinned for one generation of a contact's layer kind. The key of
-- a generation is derived deterministically, so a pin is written once and no
-- action replaces or removes it: a record naming another id is a conflict to
-- count, not a key to take. The triggers hold that for every writer,
-- INSERT OR REPLACE included, whose implicit delete fires no delete trigger.
CREATE TABLE contact_layer_key_pins (
 network TEXT NOT NULL CHECK(network <> ''),
 self TEXT NOT NULL CHECK(length(self) = 40),
 peer TEXT NOT NULL CHECK(length(peer) = 40),
 kind INTEGER NOT NULL CHECK(kind BETWEEN 1 AND 255),
 gen INTEGER NOT NULL CHECK(gen BETWEEN 1 AND 4294967296),
 kid BLOB NOT NULL CHECK(typeof(kid) = 'blob' AND length(kid) = 32),
 PRIMARY KEY (network,self,peer,kind,gen)
);
CREATE TRIGGER contact_layer_key_pins_written_once BEFORE INSERT ON contact_layer_key_pins
 WHEN EXISTS (SELECT 1 FROM contact_layer_key_pins p WHERE p.network = NEW.network AND p.self = NEW.self AND p.peer = NEW.peer AND p.kind = NEW.kind AND p.gen = NEW.gen)
 BEGIN SELECT RAISE(ABORT, 'a layer key pin is written once'); END;
CREATE TRIGGER contact_layer_key_pins_never_updated BEFORE UPDATE ON contact_layer_key_pins
 BEGIN SELECT RAISE(ABORT, 'a layer key pin is never changed'); END;
CREATE TRIGGER contact_layer_key_pins_never_removed BEFORE DELETE ON contact_layer_key_pins
 BEGIN SELECT RAISE(ABORT, 'a layer key pin is never removed'); END;
