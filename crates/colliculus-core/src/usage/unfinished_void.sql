-- 1 while recovery still has to end everything that this store holds as
-- unfinished, instead of going on with it. It stands in the row of the feed's id,
-- so that one write can change both.
ALTER TABLE usage_feed_identity ADD COLUMN unfinished_void INTEGER NOT NULL DEFAULT 0;
