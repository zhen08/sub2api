"""Remote error reporting contract; all subprocesses are local synthetic fixtures.

controller.py emits one structured JSON line on stdout for every failure:
either a static PolicyError message or, for any other exception, only
type(error).__name__. run_remote.py may report those verbatim only after
validating them against local static definitions (allowlist / strict pattern /
identifier bounds), so cron output can never carry arbitrary remote data.
"""
import ast
import contextlib
import io
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import run_remote as r


def remote_error_json(error_text, status='error'):
    payload = json.dumps({'status': status, 'hour': 100, 'error': error_text}) + '\n'
    return subprocess.CompletedProcess([], 1, payload.encode(), b'')


def lock_busy():
    return remote_error_json('BlockingIOError')


SUCCESS = subprocess.CompletedProcess([], 0, b'', b'')


class RemoteErrorReportingTests(unittest.TestCase):
    def invoke(self, results, durations=None, start=101 * 3600 + 300):
        clock = {'mono': 0.0, 'wall': float(start)}
        calls, sleeps = [], []
        out = io.StringIO()

        def advance(seconds):
            clock['mono'] += seconds
            clock['wall'] += seconds

        def attempt(cmd, source, timeout, limit):
            index = len(calls)
            calls.append((clock['mono'], timeout, cmd))
            advance(durations[index] if durations else 0)
            result = results[index]
            if isinstance(result, Exception):
                raise result
            return result

        def sleep(seconds):
            sleeps.append(seconds)
            advance(seconds)

        with patch.dict(os.environ, {'HOURLY_POLICY_SSH_HOST': 'fixture.test'}, clear=True), \
                patch.object(r, 'bounded_process', side_effect=attempt), \
                patch.object(r.time, 'monotonic', side_effect=lambda: clock['mono']), \
                patch.object(r.time, 'time', side_effect=lambda: clock['wall']), \
                patch.object(r.time, 'sleep', side_effect=sleep), \
                patch.object(sys, 'argv', ['run_remote.py', '--apply']), \
                contextlib.redirect_stdout(out):
            code = r.main()
        return code, out.getvalue(), calls, sleeps

    def test_allowlisted_policy_errors_are_reported_verbatim_without_retry(self):
        for literal in ('stale quarter-hour pending intent: no writes',
                        'user policy drift',
                        'controller deadline exceeded',
                        'read-only SQL query failed (details suppressed)',
                        'processed hour mismatch/rollover; no further writes'):
            with self.subTest(literal=literal):
                code, output, calls, sleeps = self.invoke([remote_error_json(literal)])
                self.assertEqual((code, len(calls), sleeps), (1, 1, []))
                rows = [json.loads(line) for line in output.splitlines()]
                self.assertEqual(rows[-1]['error'], 'non_retryable_failure')
                self.assertEqual(rows[0]['remote_error'], literal)

    def test_lock_busy_retries_on_bounded_offsets_then_exhausts(self):
        code, output, calls, sleeps = self.invoke([lock_busy()] * 3)
        self.assertEqual(code, 1)
        self.assertEqual([c[0] for c in calls], [0, 300, 630])
        self.assertEqual(sleeps, [300, 330])
        rows = [json.loads(line) for line in output.splitlines()]
        self.assertEqual(rows[-1]['error'], 'retries_exhausted')
        self.assertEqual([row['attempt'] for row in rows[:-1]], [1, 2, 3])
        self.assertEqual([row.get('remote_error_class') for row in rows[:-1]],
                         ['BlockingIOError'] * 3)

    def test_lock_busy_recovers_on_a_later_attempt(self):
        code, output, calls, _ = self.invoke([lock_busy(), SUCCESS])
        self.assertEqual((code, output, len(calls)), (0, '', 2))
        code, output, calls, _ = self.invoke([lock_busy(), lock_busy(), SUCCESS])
        self.assertEqual((code, output, len(calls)), (0, '', 3))

    def test_lock_busy_followed_by_policy_error_stops_retrying(self):
        literal = 'quarter-hour mismatch/rollover; no further writes'
        code, output, calls, sleeps = self.invoke([lock_busy(), remote_error_json(literal)])
        self.assertEqual((code, len(calls), sleeps), (1, 2, [300]))
        rows = [json.loads(line) for line in output.splitlines()]
        self.assertEqual(rows[-1]['error'], 'non_retryable_failure')
        self.assertEqual(rows[0].get('remote_error_class'), 'BlockingIOError')
        self.assertEqual(rows[1]['attempt'], 2)
        self.assertEqual(rows[1]['remote_error'], literal)

    def test_generic_exception_names_are_reported_as_class_never_as_message(self):
        for name in ('URLError', 'JSONDecodeError', 'PermissionError', 'SubprocessError'):
            with self.subTest(name=name):
                code, output, calls, _ = self.invoke([remote_error_json(name)])
                self.assertEqual((code, len(calls)), (1, 1))
                rows = [json.loads(line) for line in output.splitlines()]
                self.assertEqual(rows[-1]['error'], 'non_retryable_failure')
                self.assertEqual(rows[0].get('remote_error_class'), name)
                self.assertNotIn('remote_error', rows[0])

    def test_admin_api_http_error_requires_exact_static_pattern(self):
        accepted = ('admin API GET /users/123/openai-model-policy: HTTP 404',
                    'admin API PUT /users/9/openai-model-policy: HTTP 500',
                    'admin API GET /users: HTTP 429')
        for text in accepted:
            with self.subTest(text=text):
                code, output, calls, _ = self.invoke([remote_error_json(text)])
                self.assertEqual((code, len(calls)), (1, 1))
                rows = [json.loads(line) for line in output.splitlines()]
                self.assertEqual(rows[0].get('remote_error'), text)
        rejected = ('admin API GET /users/123?x-api-key=DUMMY-SECRET: HTTP 404',
                    'admin API GET /' + 'a' * 300 + ': HTTP 404',
                    'admin API GET /users/1: HTTP 40',
                    'admin API FETCH /users/1: HTTP 404',
                    'admin API GET /users/1: HTTP 404; secret=DUMMY-SECRET')
        for text in rejected:
            with self.subTest(reject=text[:40]):
                code, output, calls, _ = self.invoke([remote_error_json(text)])
                self.assertEqual((code, len(calls)), (1, 1))
                rows = [json.loads(line) for line in output.splitlines()]
                self.assertNotIn('remote_error', rows[0])
                self.assertNotIn('remote_error_class', rows[0])
                self.assertNotIn('DUMMY-SECRET', output)

    def test_non_string_unparseable_or_unrelated_remote_payloads_never_leak(self):
        cases = (b'DUMMY-SECRET\n',
                 b'not json at all',
                 json.dumps({'status': 'error', 'hour': 100, 'error': None}).encode() + b'\n',
                 json.dumps({'status': 'error', 'hour': 100, 'error': 123}).encode() + b'\n',
                 json.dumps({'status': 'error', 'hour': 100, 'error': 'boom DUMMY-SECRET'}).encode() + b'\n',
                 json.dumps({'status': 'ok', 'hour': 100, 'error': 'DUMMY-SECRET'}).encode() + b'\n',
                 json.dumps({'status': 'error', 'hour': 100}).encode() + b'\n',
                 b'{"status": "error", "hour": 100, "error": {"nested": "DUMMY-SECRET"}}\n')
        for payload in cases:
            with self.subTest(payload=payload[:40]):
                code, output, calls, _ = self.invoke([subprocess.CompletedProcess([], 1, payload, b'')])
                self.assertEqual((code, len(calls)), (1, 1))
                rows = [json.loads(line) for line in output.splitlines()]
                self.assertEqual(rows[-1]['error'], 'non_retryable_failure')
                self.assertNotIn('remote_error', rows[0])
                self.assertNotIn('remote_error_class', rows[0])
                self.assertNotIn('DUMMY-SECRET', output)

    def test_identifier_layer_is_bounded_and_ascii_only(self):
        for name in ('x' * 65, 'ÑoñoException', 'class name', '', ' BlockingIOError'):
            with self.subTest(name=repr(name)):
                code, output, calls, _ = self.invoke([remote_error_json(name)])
                self.assertEqual((code, len(calls)), (1, 1))
                rows = [json.loads(line) for line in output.splitlines()]
                self.assertNotIn('remote_error_class', rows[0])
                self.assertNotIn('remote_error', rows[0])

    def test_allowlist_tracks_controller_policy_error_literals(self):
        tree = ast.parse(Path(__file__).with_name('controller.py').read_text(encoding='utf-8'))
        static, dynamic = set(), []
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                    and node.func.id == 'PolicyError' and node.args):
                argument = node.args[0]
                if isinstance(argument, ast.Constant) and isinstance(argument.value, str):
                    static.add(argument.value)
                else:
                    dynamic.append(argument)
        self.assertGreaterEqual(len(static), 40)
        self.assertEqual(static, set(r.REMOTE_ERROR_ALLOWLIST),
                         'REMOTE_ERROR_ALLOWLIST drifted from controller PolicyError literals')
        self.assertEqual(len(dynamic), 1,
                         'a new dynamic PolicyError message needs a reviewed static pattern')
        constants = [part.value for part in dynamic[0].values if isinstance(part, ast.Constant)]
        self.assertEqual(constants[0], 'admin API ')


if __name__ == '__main__':
    unittest.main()
