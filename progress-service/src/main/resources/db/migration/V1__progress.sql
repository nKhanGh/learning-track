CREATE TABLE consumer_inbox (
  handler text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(handler,event_id)
);
CREATE TABLE progress_view (
  enrollment_id uuid PRIMARY KEY,
  completed_count int NOT NULL,
  total_lessons int NOT NULL,
  applied_version bigint NOT NULL,
  CHECK(completed_count BETWEEN 0 AND total_lessons)
);
INSERT INTO progress_view VALUES
('e0000000-0000-0000-0000-000000000001',0,3,0),
('e0000000-0000-0000-0000-000000000002',0,3,0);
