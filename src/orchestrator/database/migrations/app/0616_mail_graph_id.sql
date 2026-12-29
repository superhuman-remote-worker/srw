-- Keep the immutable Microsoft draft id for reconciliation after a lost response.
ALTER TABLE mail_submissions ADD COLUMN graph_id text;
