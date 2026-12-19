# Verification record

The earlier sections below record the original two-hour implementation. The
eight-hour upgrade and retry-diagnostics verification are recorded below.

All commands were run with the working directory `deploy/hourly-policy`.
Only local tests ran; no deployment, production API calls, state changes or
schedule changes were performed.

## Baseline

`python3 -m unittest -q`: **34 tests passed** before changing the copied sources.
An initial repository-root discovery run exposed two pre-existing relative-path
assumptions; using the documented test directory resolved both without changes
to those assertions.

## Observed RED → GREEN slices

1. `test_zero_recovery.ZeroRecoveryTests.test_one_token_resets_zero_streak`
   - RED: one token incorrectly restored both `terra` and `luna` to `full`.
   - Changed the recovery predicate to exactly zero.
   - GREEN: 1 test passed (both levels).
2. `test_legacy_counter_requires_contiguous_positive_zero_evidence` and
   `test_proven_zero_counts_without_trusting_legacy_counter`
   - RED: seven invalid legacy-evidence cases incorrectly restored `full`,
     while valid zero evidence with an untrusted zero counter failed to recover.
   - Replaced count-based carryover and synthesized legacy evidence with
     contiguous canonical zero-window evidence and the recovery-hour guard.
   - GREEN: 4 focused tests passed, including the retained repeat/gap test.
3. `test_pending_recovery_requires_two_zero_windows_before_any_write` and
   `test_invalid_recovery_rejects_entire_write_set`
   - RED: eight unsafe recovery journal scenarios were accepted; the mixed
     write-set test reached policy reads instead of rejecting bad evidence.
   - Added whole-plan recovery-evidence validation before reads/writes or
     journal replacement, including already-applied journal retries.
   - GREEN: all 5 zero-recovery tests at this point passed.
4. Updated retained `test_fixes.FixTests.test_bootstrap_and_two_zero_windows_evidence`
   to the new recovery requirement.
   - RED: transition still reported the former `<10M` reason.
   - Updated reason to `two_consecutive_hours_eq_0`.
   - GREEN: full 39-test suite passed.
5. `python3 -m unittest test_remote_config -v`
   - RED: destination ignored configuration; missing and invalid configuration
     was not rejected. The missing-host test was tightened to assert if a
     process starts, then rerun and observed failing on that assertion.
   - Replaced the installation-specific SSH endpoint with required host and
     validated port environment configuration; missing/invalid configuration
     exits before process creation with a sanitized error.
   - GREEN: all 3 configuration tests passed.
   - Retained wrapper tests now supply a reserved example hostname fixture.

Additional regression coverage exercises valid zero-evidence journal retries
both before and after a lost write response, positive-token ranges, repeat/gap
handling, and migration preserving restricted/already-full users. These required
no further production changes.

## Final local checks

- `python3 -m unittest -v`: **45 tests passed**.
- `python3 -m compileall -q .`: passed.
- Existing compact cron alert tests remain unchanged and pass.
- No backend/frontend application code or workflows were modified.

## Branch-push workflow review

The checked-in workflows were inspected:

- `backend-ci.yml`: branch pushes run tests and lint on GitHub-hosted runners.
- `security-scan.yml`: branch pushes run dependency/security checks.
- `release.yml`: triggered only by `v*` tags or explicit workflow dispatch,
  not an ordinary feature-branch push.
- `cla.yml`: pull-request/comment events, with upstream-repository guards;
  not triggered by an ordinary branch push.

No checked-in feature-branch push deployment job was found. This is a review of
the repository workflow files, not a claim about external webhooks or deployment
systems outside the repository. No push or workflow dispatch was performed.

## Eight-hour upgrade (current)

Source baseline: `cd997787d87624ed71be8447082c3e160eb9d387`; independent branch
`feat/hourly-policy-eight-zero-hours`. Baseline: **45 tests passed**.

Observed narrow RED → GREEN slices:

1. Seven-versus-eight test: RED on both restricted levels because the second
   zero hour recovered early. Carry the canonical contiguous suffix (up to seven
   prior windows) and recover on the eighth. GREEN: 1 focused test.
2. Journal boundary: RED in four old-two-window scenarios (validation reached
   policy reads instead of rejecting evidence), while valid eight-window pending
   recovery raised the old validator's PolicyError. Require exactly eight windows
   before any journal save or policy mutation. GREEN: 3 focused tests.
3. Canonical types: RED for false/float zero totals and float hours being accepted
   as canonical evidence via Python numeric equality. Added strict integer checks
   shared by carryover and commit validation. GREEN: 4 focused tests.
4. Updated bootstrap fixture to eight windows: RED on the obsolete transition
   reason. Updated reason to `eight_consecutive_hours_eq_0`. GREEN: focused test.

Retained recovery fixtures now supply eight real contiguous windows. Added
regression coverage for seven-hour positive resets, gaps, duplicate/older hours,
verified migration suffixes, guard boundaries, malformed evidence at every
position, old-two-window pending rejection before all writes, and valid-eight
pending resume both before/after a lost response. Existing threshold/sticky,
cache-token aggregation, key handling and compact cron output tests still pass.

Final commands (from this directory):

- `python3 -m unittest -v`: **54 tests passed**.
- `python3 -m compileall -q .`: passed.
- `git diff --check`: passed.

No commit, push, deployment, live-state access, remote API call or cron change
was performed. Only local temporary test stores, fake APIs, loopback fixtures
and bounded local subprocesses were exercised. Parent review is still required.

## Retry notification and SSH diagnostics (2026-09-27)

Source baseline: `ea7df8715ec6175d8cede3e49a7840d56921c29b`; clean canonical
checkout, no new worktree. Baseline `python3 -m unittest discover -v`:
**66 tests passed**. The baseline wrapper matches the `4bb6121bc` wrapper bytes.

Observed sequential RED → GREEN slices in `test_retry_diagnostics.py`:

1. Two SSH-255 failures then success: RED in all four direct/cron × empty/transition
   cases, because the earlier errors remained in stdout and broke cron's compact
   JSON transformation. Buffer attempts until terminal failure; GREEN. Existing
   exhaustion and rollover retention assertions remained green.
2. Bounded stderr classification: RED in 12 subprocess cases (missing codes).
   Retain only a 4096-byte in-memory prefix, emit static allowlisted codes and
   discard raw bytes. GREEN including split writes, invalid bytes, fake JSON,
   secret sentinel, and a recognizable message beyond the prefix cap.
3. Recovered local record: RED because successful recovery discarded evidence.
   Add optional private, bounded, replace-only local record; GREEN including
   clean-success retention, repeated exhaustion, rollover, permissions and size.
4. Wrapper exceptions: RED in four cases (missing static timeout/unknown code).
   Add static codes without exception strings; GREEN, including silent recovery.
5. Fixed exclusive temporary slot: RED because a pre-existing slot did not block
   publication. Bound disk use even across interrupted writers; GREEN.
6. Concurrent cleanup: RED because successful replacement could unlink a later
   writer's newly acquired temporary slot. Relinquish ownership after replace;
   GREEN. Additional existing-behavior checks confirm failed log writes remain
   silent, unsafe paths are ignored, target symlinks are not followed, and
   ordinary failed-write cleanup leaves the prior record unchanged.

Final local checks:

- `python3 -W error -m unittest discover -v`: **74 tests passed**.
- `python3 -m compileall -q .`: passed.
- `git diff --check`: passed.
- Existing timeout, concurrent stdin/stdout/stderr, shared output limit, killpg,
  hour/deadline guard, channel-drift allowlist, thresholds and eight-zero-hour
  tests all retained and passing. `controller.py` and `run_cron.py` unchanged.

No commit, push, deployment, live SSH, gateway change, threshold change, or
production state write was performed by this repair. Parent deployment review
must configure the optional local state path explicitly if retention is desired.

## Remote error reporting and lock-contention retry (2026-12-19)

Motivation: the 2026-12-19 03:06-11:05 (+08:00) streak (33 consecutive
`ssh_nonzero` exit-1 runs, hour 499338-499346) could not be root-caused
afterwards because `run_remote.py` discarded the controller's structured
stdout error on every non-zero exit; only `ssh_nonzero`/`unknown` reached cron
output. A deliberately held policy lock reproduces the identical signature
(`BlockingIOError` at `controller.py` `Store.lock()` flock `LOCK_EX|LOCK_NB`
-> exit 1 -> `ssh_nonzero` -> `non_retryable_failure` on attempt 1).

Changes (source of truth `deploy/hourly-policy`, main; no branches/worktrees):

- `run_remote.py`: on remote exit 1, validate the controller's structured
  stdout error against local static definitions - a 42-literal PolicyError
  allowlist, the strict `admin API <method> <path>: HTTP <code>` pattern, or
  bounded ASCII identifier rules for `type(error).__name__` - and report
  `remote_error`/`remote_error_class` per attempt. Exit-1 `BlockingIOError`
  (policy-lock contention) is retried on the existing 0/300/630s offsets
  instead of terminating `non_retryable_failure`; any other remote error still
  terminates immediately. Unvalidated payloads emit nothing; raw remote text
  is never printed or persisted.
- `test_remote_error_reporting.py`: 9 contract tests, including an AST drift
  guard that re-derives the allowlist from `controller.py` and pins the single
  dynamic PolicyError message family.

Observed sequential RED -> GREEN: the 9 new tests first failed with 10
failures + 6 errors (missing allowlist attribute, no lock-busy retry, no
remote_error fields); after implementation all 9 passed. No existing test was
modified.

Final local checks:

- `python3 -W error -m unittest discover`: **122 tests passed**.
- `python3 -m compileall -q .`: passed.
- `git diff --check`: passed.
- Existing transport-retry, stderr classification, local-record, scheduler,
  thresholds and controller tests all retained and passing. `controller.py`
  and `run_cron.py` unchanged.

No commit, push, deployment, gateway change, threshold change, or production
state write was performed by this repair. A read-only `--dry-run` smoke test
against the live host passed (exit 0, `status ok`, 0 targets, empty stderr).
Commit, push to main, and deployment to a new pinned release were separately
authorized by the user on 2026-12-19 and follow this record.
