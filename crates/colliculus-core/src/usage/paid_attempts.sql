-- How many paid attempts were ever started in this store. Unlike the feed, it
-- goes up before anything is sent, so the mark beside the store can say that a
-- request was under way.
ALTER TABLE usage_feed_identity ADD COLUMN paid_attempts INTEGER NOT NULL DEFAULT 0;
