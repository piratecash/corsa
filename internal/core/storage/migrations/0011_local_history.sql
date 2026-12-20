-- The ledger must advance before a client can write hist1. bodies. Clients
-- through 0010 cannot read them and must refuse this file on downgrade.
-- Ciphertext conversion needs the unlocked owner and runs after Open.
-- Keep the remaining candidates in arrival order without indexing their
-- contents. Converted DMs leave the index in the same UPDATE.
CREATE INDEX IF NOT EXISTS idx_messages_history_import ON messages(topic)
 WHERE topic='dm' AND substr(body,1,6)<>'hist1.';
