CREATE TABLE consumer_inbox (
  handler text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(handler,event_id)
);
CREATE TABLE badge (
  enrollment_id uuid NOT NULL,
  badge_type text NOT NULL,
  event_id uuid NOT NULL,
  issued_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(enrollment_id,badge_type)
);
