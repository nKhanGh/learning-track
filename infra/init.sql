CREATE ROLE enrollment LOGIN PASSWORD 'enrollment-local';
CREATE DATABASE enrollment_db OWNER enrollment;
REVOKE CONNECT ON DATABASE enrollment_db FROM PUBLIC;
GRANT CONNECT ON DATABASE enrollment_db TO enrollment;

CREATE ROLE progress LOGIN PASSWORD 'progress-local';
CREATE DATABASE progress_db OWNER progress;
REVOKE CONNECT ON DATABASE progress_db FROM PUBLIC;
GRANT CONNECT ON DATABASE progress_db TO progress;

CREATE ROLE badge LOGIN PASSWORD 'badge-local';
CREATE DATABASE badge_db OWNER badge;
REVOKE CONNECT ON DATABASE badge_db FROM PUBLIC;
GRANT CONNECT ON DATABASE badge_db TO badge;
