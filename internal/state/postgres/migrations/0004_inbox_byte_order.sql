-- 0004: byte-order event IDs (milestone 12). The query API pages a tenant's
-- applied identities by event_id with a keyset cursor, in byte order like
-- every other ordering in StreamForge. Giving the column the "C" collation
-- rebuilds the primary key in that order, so the page query is an index
-- range scan without a second index on the hot inbox. Equality (the only
-- comparison the write path makes) is unchanged.
ALTER TABLE sf_inbox ALTER COLUMN event_id TYPE text COLLATE "C";
