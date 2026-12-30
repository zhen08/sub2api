-- Restricted non-streaming assistant requests. No prompts, secrets or responses.
-- Rows are tombstones as well as receipts. Never reclaim one by age.
CREATE TABLE IF NOT EXISTS yms_assistant_sends (
 send_id uuid PRIMARY KEY, gateway_id uuid NOT NULL UNIQUE,
 uid bigint NOT NULL CHECK(uid>0), key_id bigint NOT NULL CHECK(key_id>0),
 account_id bigint NOT NULL CHECK(account_id>0),
 model text NOT NULL, epoch text NOT NULL,
 request_digest text NOT NULL CHECK(request_digest ~ '^[a-f0-9]{64}$'),
 phase text NOT NULL CHECK(phase IN ('pending','sealed_no_send','armed','unknown','settled')),
 reason text NOT NULL,
 attempt_id uuid UNIQUE,
 -- A held limited-mode ticket exists before the unique arm. The FK also fences
 -- delayed release/review after a crash, even if the feature is later disabled.
 ticket uuid UNIQUE REFERENCES yms_budget_entries(id),
 status integer NOT NULL DEFAULT 0 CHECK(status BETWEEN 0 AND 599),
 prompt_tokens integer NOT NULL DEFAULT 0 CHECK(prompt_tokens>=0),
 completion_tokens integer NOT NULL DEFAULT 0 CHECK(completion_tokens>=0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK ((attempt_id IS NULL)=(ticket IS NULL)),
 CHECK ((phase IN ('pending','sealed_no_send'))=(ticket IS NULL)),
 CHECK (phase<>'settled' OR (status=200 AND prompt_tokens>0 AND completion_tokens>0)),
 CHECK (reason NOT IN ('local_capacity','local_unavailable') OR phase='sealed_no_send')
);
-- An ambiguous or in-flight attempt excludes all models for the same owner.
CREATE UNIQUE INDEX IF NOT EXISTS yms_assistant_one_open_per_owner
 ON yms_assistant_sends(uid) WHERE phase IN ('armed','unknown');
