-- 0005: byte-order window keys (milestone 12). The query API's state backend
-- pages a tenant's windows by (aggregation_key, metric, size, start) in byte
-- order with a keyset cursor. In a database whose default collation is not
-- "C" the primary key is in another order, so every page sorted the tenant's
-- windows. Giving the two text key columns the "C" collation rebuilds the
-- primary key in byte order: a page becomes an index range scan. Equality
-- (the only comparison the write path makes) is unchanged; the table itself
-- is not rewritten, only the indexes on these columns are rebuilt.
ALTER TABLE sf_window_state
    ALTER COLUMN aggregation_key TYPE text COLLATE "C",
    ALTER COLUMN metric TYPE text COLLATE "C";
