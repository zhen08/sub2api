CREATE TABLE IF NOT EXISTS yms_budget_policy (
 uid bigint PRIMARY KEY CHECK (uid>0), mode text NOT NULL DEFAULT 'unlimited' CHECK (mode IN ('unlimited','limited','paused')),
 cap numeric(18,2), disabled boolean NOT NULL DEFAULT false, version bigint NOT NULL DEFAULT 0,
 CHECK ((mode='limited' AND cap IS NOT NULL AND cap>0) OR (mode<>'limited' AND cap IS NULL))
);
CREATE TABLE IF NOT EXISTS yms_budget_fx (
 version bigserial PRIMARY KEY, effective date NOT NULL, rate numeric(14,6) NOT NULL CHECK(rate>0)
);
CREATE TABLE IF NOT EXISTS yms_budget_day_fx (day date PRIMARY KEY, version bigint NOT NULL REFERENCES yms_budget_fx(version));
CREATE TABLE IF NOT EXISTS yms_budget_operations (
 id text PRIMARY KEY, uid bigint NOT NULL, payload jsonb NOT NULL, result jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS yms_budget_daily (
 uid bigint NOT NULL, day date NOT NULL, spent numeric(32,16) NOT NULL DEFAULT 0, alerts integer NOT NULL DEFAULT 0, PRIMARY KEY(uid,day)
);
CREATE TABLE IF NOT EXISTS yms_budget_entries (
 id uuid PRIMARY KEY,uid bigint NOT NULL, day date NOT NULL, admitted timestamptz NOT NULL, key_id bigint NOT NULL,
 client text NOT NULL, requested text NOT NULL, model text NOT NULL, upstream text NOT NULL DEFAULT '',
 state text NOT NULL CHECK(state IN ('held','unknown','settled','unpriced')),
 reserved numeric(32,16) NOT NULL DEFAULT 0, lease timestamptz,
 fx_version bigint REFERENCES yms_budget_fx(version), usd numeric(20,10), cny numeric(32,16),
 uncached bigint NOT NULL DEFAULT 0, cached bigint NOT NULL DEFAULT 0, written bigint NOT NULL DEFAULT 0, output bigint NOT NULL DEFAULT 0,
 revision bigint NOT NULL DEFAULT 0, changed_at timestamptz NOT NULL DEFAULT now()
);
-- A missing meter (or lost unlimited dispatch) is a known liability, not
-- a zero-cost bill. Keep it distinct from an ordinary lease timeout.
ALTER TABLE yms_budget_entries ADD COLUMN IF NOT EXISTS needs_review boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS meter_missing boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS lease_expired boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS yms_budget_auto_releases(
 id uuid PRIMARY KEY, snapshot jsonb NOT NULL, released_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS yms_budget_missing_fx ON yms_budget_entries(day,uid) WHERE state='unpriced' AND fx_version IS NULL;
CREATE INDEX IF NOT EXISTS yms_entries_review ON yms_budget_entries(uid,day) WHERE state='unknown' AND needs_review;
CREATE INDEX IF NOT EXISTS yms_entries_day ON yms_budget_entries(uid,day,admitted DESC,id DESC);
CREATE INDEX IF NOT EXISTS yms_entries_lease ON yms_budget_entries(lease) WHERE state='held';
CREATE INDEX IF NOT EXISTS yms_entries_changed ON yms_budget_entries(changed_at);
CREATE TABLE IF NOT EXISTS yms_budget_events (
 id bigserial PRIMARY KEY, uid bigint NOT NULL, day date NOT NULL, levels integer NOT NULL,
 spent numeric(32,16) NOT NULL, cap numeric(18,2) NOT NULL, reserved numeric(32,16) NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), acked_at timestamptz, UNIQUE(uid,day,levels)
);
CREATE TABLE IF NOT EXISTS yms_budget_pending (id uuid PRIMARY KEY, command jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS yms_budget_p90 ON yms_budget_entries(uid,requested,client,admitted DESC) WHERE state='settled';
ALTER TABLE yms_budget_events ADD COLUMN IF NOT EXISTS claim_id uuid,
 ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS retry_after timestamptz;
CREATE INDEX IF NOT EXISTS yms_events_due ON yms_budget_events(coalesce(retry_after,created_at),id) WHERE acked_at IS NULL;

-- Write ahead of network I/O. An orphaned admission may have been sent.
-- Rows from an earlier draft lack attribution and require manual review.
CREATE TABLE IF NOT EXISTS yms_budget_inflight(id uuid PRIMARY KEY,uid bigint NOT NULL,lease timestamptz NOT NULL);
ALTER TABLE yms_budget_inflight ADD COLUMN IF NOT EXISTS day date,
 ADD COLUMN IF NOT EXISTS admitted timestamptz, ADD COLUMN IF NOT EXISTS key_id bigint,
 ADD COLUMN IF NOT EXISTS client text, ADD COLUMN IF NOT EXISTS requested text,
 ADD COLUMN IF NOT EXISTS fx_version bigint REFERENCES yms_budget_fx(version);
CREATE INDEX IF NOT EXISTS yms_budget_flight_lease ON yms_budget_inflight(lease);
CREATE INDEX IF NOT EXISTS yms_budget_flight_owner ON yms_budget_inflight(uid,lease);
ALTER TABLE yms_budget_policy ADD COLUMN IF NOT EXISTS draining text,
 ADD COLUMN IF NOT EXISTS drain_change jsonb, ADD COLUMN IF NOT EXISTS drain_until timestamptz;

-- Transactional per-group projection. ACK compares the exact revision, so an
-- older reader cannot discard an update committed while it was importing.
CREATE SEQUENCE IF NOT EXISTS yms_budget_rollup_revision;
CREATE TABLE IF NOT EXISTS yms_budget_rollup(
 uid bigint NOT NULL,day date NOT NULL,client text NOT NULL,model text NOT NULL,
 calls bigint NOT NULL,uncached bigint NOT NULL,cached bigint NOT NULL,written bigint NOT NULL,output bigint NOT NULL,
 cost numeric(32,16) NOT NULL,unresolved bigint NOT NULL,
 revision bigint NOT NULL DEFAULT nextval('yms_budget_rollup_revision'),dirty boolean NOT NULL DEFAULT true,
 PRIMARY KEY(uid,day,client,model)
);
CREATE INDEX IF NOT EXISTS yms_rollup_dirty ON yms_budget_rollup(revision) WHERE dirty;
CREATE INDEX IF NOT EXISTS yms_rollup_window ON yms_budget_rollup(day,uid,client,model);
CREATE OR REPLACE FUNCTION yms_budget_project() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (TG_OP='UPDATE' AND OLD.state<>'held') OR (TG_OP='DELETE' AND OLD.state='unknown') THEN
   UPDATE yms_budget_rollup SET calls=calls-1,uncached=uncached-OLD.uncached,cached=cached-OLD.cached,
    written=written-OLD.written,output=output-OLD.output,cost=cost-coalesce(OLD.cny,0),
    unresolved=unresolved-(OLD.cny IS NULL)::int,dirty=true,revision=nextval('yms_budget_rollup_revision')
   WHERE uid=OLD.uid AND day=OLD.day AND client=OLD.client AND model=OLD.model;
 END IF;
 IF TG_OP<>'DELETE' AND NEW.state<>'held' THEN
   INSERT INTO yms_budget_rollup AS r(uid,day,client,model,calls,uncached,cached,written,output,cost,unresolved)
   VALUES(NEW.uid,NEW.day,NEW.client,NEW.model,1,NEW.uncached,NEW.cached,NEW.written,NEW.output,coalesce(NEW.cny,0),(NEW.cny IS NULL)::int)
   ON CONFLICT(uid,day,client,model) DO UPDATE SET calls=r.calls+1,uncached=r.uncached+excluded.uncached,
   cached=r.cached+excluded.cached,written=r.written+excluded.written,output=r.output+excluded.output,
   cost=r.cost+excluded.cost,unresolved=r.unresolved+excluded.unresolved,dirty=true,revision=excluded.revision;
 END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER yms_budget_projection AFTER DELETE OR INSERT OR UPDATE OF state,cny,client,model,uncached,cached,written,output
 ON yms_budget_entries FOR EACH ROW EXECUTE FUNCTION yms_budget_project();

CREATE TABLE IF NOT EXISTS yms_budget_clients(
 external_id text PRIMARY KEY,uid bigint NOT NULL,client text NOT NULL
 CHECK(client IN ('claude_code','codex','gemini','deepseek'))
);

-- Operators may clear only confirmed no-usage outcomes. Keep the original
-- ticket for audit. A late, deduplicated charge can still post on its own day.
CREATE TABLE IF NOT EXISTS yms_budget_reviews (
 id uuid PRIMARY KEY, actor bigint NOT NULL CHECK(actor>0), reason text NOT NULL,
 snapshot jsonb NOT NULL, reviewed_at timestamptz NOT NULL DEFAULT now()
);
CREATE OR REPLACE FUNCTION yms_budget_resolve_unknown(ticket uuid, actor_id bigint, reason_text text)
 RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE owner_id bigint;
BEGIN
 IF actor_id IS NULL OR actor_id<=0 OR coalesce(length(trim(reason_text)),0) NOT BETWEEN 1 AND 1000 THEN
    RAISE EXCEPTION 'actor and evidence required';
 END IF;
 SELECT uid INTO owner_id FROM yms_budget_entries WHERE id=ticket AND state='unknown';
 IF NOT FOUND THEN RETURN false; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('ym-budget:'||owner_id::text,0));
 WITH cleared AS (
   DELETE FROM yms_budget_entries e WHERE e.id=ticket AND e.uid=owner_id AND e.state='unknown'
   AND NOT EXISTS(SELECT 1 FROM yms_budget_pending p WHERE p.id=ticket) RETURNING e.*
 )
 INSERT INTO yms_budget_reviews(id,actor,reason,snapshot)
 SELECT ticket,actor_id,reason_text,to_jsonb(c) FROM cleared c;
 RETURN FOUND;
END $$;
REVOKE EXECUTE ON FUNCTION yms_budget_resolve_unknown(uuid,bigint,text) FROM PUBLIC;

-- A persisted command remains a liability even after its lease expires.
-- Quarantined commands participate in this check until reviewed.
ALTER TABLE yms_budget_pending
 ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS retry_after timestamptz,
 ADD COLUMN IF NOT EXISTS claim_until timestamptz, ADD COLUMN IF NOT EXISTS claim_id uuid,
 ADD COLUMN IF NOT EXISTS failure text;
CREATE INDEX IF NOT EXISTS yms_pending_claim ON yms_budget_pending(claim_id) WHERE claim_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS yms_pending_due ON yms_budget_pending(greatest(coalesce(retry_after,created_at),claim_until),id) WHERE failure IS DISTINCT FROM 'conflict' AND failure IS DISTINCT FROM 'invalid';
CREATE INDEX IF NOT EXISTS yms_pending_owner ON yms_budget_pending((command#>>'{Daily,UID}'),(command#>>'{Daily,Day}'));
CREATE OR REPLACE FUNCTION yms_budget_unposted(owner_id bigint, billing_day date)
 RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM yms_budget_pending p
 WHERE p.command#>>'{Daily,UID}'=owner_id::text AND p.command#>>'{Daily,Day}'=to_char(billing_day,'YYYY-MM-DD')
 AND NOT EXISTS (SELECT 1 FROM yms_budget_entries e WHERE e.id=p.id AND e.uid=owner_id AND e.day=billing_day AND e.state='settled'))
 OR EXISTS(SELECT 1 FROM yms_budget_entries WHERE uid=owner_id AND day=billing_day AND (state='unpriced' OR (state='unknown' AND needs_review)))
$$;

-- Admission and the dashboard must agree even before the sweeper runs.
CREATE OR REPLACE FUNCTION yms_budget_review_required(owner_id bigint, billing_day date)
 RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM yms_budget_entries WHERE uid=owner_id AND day=billing_day
 AND (state='unknown' OR (state='held' AND lease<=now())) OFFSET 2)
$$;

-- Both automatic settlement and a reviewed correction use identical thresholds.
CREATE OR REPLACE FUNCTION yms_budget_notify(bigint,date) RETURNS void LANGUAGE sql AS $$
WITH crossed AS (
 SELECT d.uid,d.day,d.spent,p.cap,((CASE WHEN d.spent*100>p.cap*80 THEN 3 WHEN d.spent*100>p.cap*50 THEN 1 ELSE 0 END) & ~d.alerts) levels
 FROM yms_budget_daily d JOIN yms_budget_policy p USING(uid) WHERE d.uid=$1 AND d.day=$2 AND p.mode='limited' AND NOT p.disabled
 ), marked AS (UPDATE yms_budget_daily d SET alerts=alerts|c.levels FROM crossed c WHERE d.uid=c.uid AND d.day=c.day AND c.levels>0 RETURNING c.*)
 INSERT INTO yms_budget_events(uid,day,spent,cap,levels,reserved) SELECT uid,day,spent,cap,levels,
 (SELECT coalesce(sum(reserved),0) FROM yms_budget_entries WHERE uid=$1 AND day=$2 AND state='held' AND lease>now()) FROM marked
$$;

-- Quarantine is never a write-off. A reviewer may confirm a duplicate or
-- requeue a distinct bill using the immutable ticket as its new dedup key.
CREATE TABLE IF NOT EXISTS yms_budget_corrections (
 id uuid NOT NULL, action text NOT NULL, actor bigint NOT NULL CHECK(actor>0),
 reason text NOT NULL, snapshot jsonb NOT NULL, reviewed_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(id,action)
);
CREATE OR REPLACE FUNCTION yms_budget_review_conflict(ticket uuid, actor_id bigint, reason_text text, disposition text)
 RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE owner_id bigint; original jsonb;
BEGIN
 IF actor_id IS NULL OR actor_id<=0 OR coalesce(length(trim(reason_text)),0) NOT BETWEEN 1 AND 1000
 OR disposition IS NULL OR disposition NOT IN ('duplicate','replay') THEN
   RAISE EXCEPTION 'actor, evidence and disposition required';
 END IF;
 SELECT (command#>>'{Daily,UID}')::bigint INTO owner_id FROM yms_budget_pending WHERE id=ticket AND failure='conflict';
 IF NOT FOUND THEN RETURN false; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('ym-budget:'||owner_id::text,0));
 SELECT command INTO original FROM yms_budget_pending WHERE id=ticket AND failure='conflict'
  AND command#>>'{Daily,UID}'=owner_id::text AND command#>>'{Daily,ID}'=ticket::text FOR UPDATE;
 IF NOT FOUND OR EXISTS (SELECT 1 FROM yms_budget_entries WHERE id=ticket AND (uid<>owner_id OR state NOT IN ('held','unknown'))) THEN RETURN false; END IF;
 INSERT INTO yms_budget_corrections(id,action,actor,reason,snapshot) VALUES(ticket,disposition,actor_id,reason_text,original);
 IF disposition='duplicate' THEN
   DELETE FROM yms_budget_pending WHERE id=ticket;
   DELETE FROM yms_budget_entries WHERE id=ticket AND uid=owner_id AND state IN ('held','unknown');
   DELETE FROM yms_budget_inflight WHERE id=ticket AND uid=owner_id;
 ELSE
   UPDATE yms_budget_pending SET command=jsonb_set(command,'{RequestID}',to_jsonb('ym-reviewed:'||ticket::text)),
    retry_after=NULL,failure=NULL,attempts=0 WHERE id=ticket;
 END IF;
 RETURN true;
END $$;
REVOKE EXECUTE ON FUNCTION yms_budget_review_conflict(uuid,bigint,text,text) FROM PUBLIC;

-- Only repair a missing model price with the original, frozen FX version.
CREATE OR REPLACE FUNCTION yms_budget_price_review(ticket uuid, actor_id bigint, reason_text text, actual_usd numeric)
 RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE original yms_budget_entries%ROWTYPE; owner_id bigint; amount numeric(32,16);
BEGIN
 IF actor_id IS NULL OR actor_id<=0 OR coalesce(length(trim(reason_text)),0) NOT BETWEEN 1 AND 1000
 OR actual_usd IS NULL OR actual_usd<0 OR actual_usd>=10000000000 OR actual_usd<>round(actual_usd,10) THEN
   RAISE EXCEPTION 'actor, evidence and precise amount required';
 END IF;
 SELECT uid INTO owner_id FROM yms_budget_entries WHERE id=ticket AND state='unpriced';
 IF NOT FOUND THEN RETURN false; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('ym-budget:'||owner_id::text,0));
 SELECT * INTO original FROM yms_budget_entries WHERE id=ticket AND uid=owner_id AND state='unpriced' AND fx_version IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM yms_budget_pending WHERE id=ticket) FOR UPDATE;
 IF NOT FOUND THEN RETURN false; END IF;
 SELECT actual_usd*rate INTO STRICT amount FROM yms_budget_fx WHERE version=original.fx_version;
 INSERT INTO yms_budget_corrections(id,action,actor,reason,snapshot) VALUES(ticket,'price',actor_id,reason_text,to_jsonb(original));
 UPDATE yms_budget_entries SET state='settled',usd=actual_usd,cny=amount,revision=revision+1,changed_at=now() WHERE id=ticket;
 UPDATE yms_budget_daily SET spent=spent+amount WHERE uid=owner_id AND day=original.day;
 IF NOT FOUND THEN RAISE EXCEPTION 'missing daily ledger'; END IF;
 PERFORM yms_budget_notify(owner_id,original.day);
 RETURN true;
END $$;
REVOKE EXECUTE ON FUNCTION yms_budget_price_review(uuid,bigint,text,numeric) FROM PUBLIC;

-- Credit confirmed usage to the original day. Never borrow another day's FX.
CREATE OR REPLACE FUNCTION yms_budget_meter_review(ticket uuid, actor_id bigint, reason_text text,
 actual_usd numeric, input_count bigint, read_count bigint, write_count bigint, output_count bigint)
 RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE original yms_budget_entries%ROWTYPE; owner_id bigint; amount numeric(32,16); frozen bigint;
BEGIN
 IF actor_id IS NULL OR actor_id<=0 OR coalesce(length(trim(reason_text)),0) NOT BETWEEN 1 AND 1000
 OR actual_usd IS NULL OR actual_usd<0 OR actual_usd>=10000000000 OR actual_usd<>round(actual_usd,10)
 OR input_count IS NULL OR read_count IS NULL OR write_count IS NULL OR output_count IS NULL
 OR least(input_count,read_count,write_count,output_count)<0
 OR (actual_usd=0 AND greatest(input_count,read_count,write_count,output_count)=0) THEN
   RAISE EXCEPTION 'actor, evidence, amount and measured usage required';
 END IF;
 SELECT uid INTO owner_id FROM yms_budget_entries WHERE id=ticket AND state='unknown';
 IF NOT FOUND THEN RETURN false; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended('ym-budget:'||owner_id::text,0));
 SELECT * INTO original FROM yms_budget_entries WHERE id=ticket AND uid=owner_id AND state='unknown'
 AND NOT EXISTS(SELECT 1 FROM yms_budget_pending WHERE id=ticket) FOR UPDATE;
 IF NOT FOUND THEN RETURN false; END IF;
 -- A missing meter may be the only entry on the day the first FX was
 -- published. Freeze that day's eligible version even without later traffic.
 IF original.fx_version IS NULL THEN
   INSERT INTO yms_budget_day_fx(day,version)
   SELECT original.day,version FROM yms_budget_fx WHERE effective<=original.day
   ORDER BY effective DESC,version DESC LIMIT 1 ON CONFLICT(day) DO NOTHING;
 END IF;
 frozen := coalesce(original.fx_version,(SELECT version FROM yms_budget_day_fx WHERE day=original.day));
 IF frozen IS NULL THEN RAISE EXCEPTION 'original billing day FX required'; END IF;
 SELECT actual_usd*rate INTO STRICT amount FROM yms_budget_fx WHERE version=frozen;
 INSERT INTO yms_budget_corrections(id,action,actor,reason,snapshot) VALUES(ticket,'meter',actor_id,reason_text,to_jsonb(original));
 UPDATE yms_budget_entries SET state='settled',needs_review=false,meter_missing=false,lease_expired=false,fx_version=frozen,
 usd=actual_usd,cny=amount,uncached=input_count,cached=read_count,written=write_count,output=output_count,
 revision=revision+1,changed_at=now() WHERE id=ticket;
 INSERT INTO yms_budget_daily AS d(uid,day,spent) VALUES(owner_id,original.day,amount)
 ON CONFLICT(uid,day) DO UPDATE SET spent=d.spent+excluded.spent;
 PERFORM yms_budget_notify(owner_id,original.day);
 RETURN true;
END $$;
REVOKE EXECUTE ON FUNCTION yms_budget_meter_review(uuid,bigint,text,numeric,bigint,bigint,bigint,bigint) FROM PUBLIC;
