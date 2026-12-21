-- A conversation wipe may be retried indefinitely. Retain one opaque
-- fingerprint per inbound request, including wipes of empty conversations.
-- Do not record identities, timestamps, message IDs or ordering metadata.
CREATE TABLE IF NOT EXISTS applied_conversation_deletes (
    token BLOB PRIMARY KEY NOT NULL CHECK (typeof(token) = 'blob' AND length(token) = 32)
) WITHOUT ROWID;
