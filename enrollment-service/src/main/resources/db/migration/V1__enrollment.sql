CREATE TABLE course_lesson (
  course_id uuid NOT NULL,
  lesson_id uuid PRIMARY KEY
);
CREATE TABLE enrollment (
  id uuid PRIMARY KEY,
  course_id uuid NOT NULL,
  total_lessons int NOT NULL CHECK (total_lessons > 0),
  completed_count int NOT NULL DEFAULT 0 CHECK (completed_count BETWEEN 0 AND total_lessons),
  version bigint NOT NULL DEFAULT 0
);
CREATE TABLE lesson_completion (
  enrollment_id uuid NOT NULL REFERENCES enrollment(id),
  lesson_id uuid NOT NULL REFERENCES course_lesson(lesson_id),
  event_id uuid NOT NULL UNIQUE,
  version bigint NOT NULL,
  completed_count int NOT NULL,
  total_lessons int NOT NULL,
  PRIMARY KEY(enrollment_id, lesson_id)
);
CREATE TABLE outbox_event (
  event_id uuid PRIMARY KEY REFERENCES lesson_completion(event_id),
  enrollment_id uuid NOT NULL,
  version bigint NOT NULL,
  payload jsonb NOT NULL,
  trace_id uuid NOT NULL,
  status text NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','PUBLISHED','FAILED')),
  created_at timestamptz NOT NULL DEFAULT now(),
  attempts int NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error text,
  UNIQUE(enrollment_id,version)
);
CREATE INDEX pending_outbox ON outbox_event(next_attempt_at) WHERE status='PENDING';
CREATE INDEX outstanding_outbox ON outbox_event(enrollment_id,version) WHERE status<>'PUBLISHED';

INSERT INTO course_lesson SELECT 'c0000000-0000-0000-0000-000000000001',
  ('10000000-0000-0000-0000-' || lpad(i::text,12,'0'))::uuid FROM generate_series(1,3) i;
INSERT INTO enrollment(id,course_id,total_lessons)
 SELECT ('e0000000-0000-0000-0000-' || lpad(i::text,12,'0'))::uuid,
 'c0000000-0000-0000-0000-000000000001',3 FROM generate_series(1,102) i;
