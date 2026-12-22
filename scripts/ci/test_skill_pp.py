#!/usr/bin/env python3
"""Offline tests for the proxy-pool-ops project skill CLI (pp).

Runs a local fake HTTP API on 127.0.0.1 and invokes scripts/pp with
subprocess.  No external network access is used.

Run with:
    PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ci/test_skill_pp.py
"""

import sys

sys.dont_write_bytecode = True

import json
import os
import pty
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import unittest
import uuid
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import urllib.parse

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SKILL_DIR = os.path.join(REPO_ROOT, ".dsh", "skills", "proxy-pool-ops")
PP = os.path.join(SKILL_DIR, "scripts", "pp")
INSTALLER = os.path.join(SKILL_DIR, "scripts", "install-quick-commands.sh")
SKILL_MD = os.path.join(SKILL_DIR, "SKILL.md")

TOKEN = "test-token-9f3a7c1e"
QUICK_NAMES = [
    "pp",
    "pp-status",
    "pp-nodes",
    "pp-node",
    "pp-node-probe",
    "pp-node-profile",
    "pp-chains",
    "pp-chain",
    "pp-chain-add",
    "pp-chain-probe",
    "pp-chain-candidates",
    "pp-ports",
    "pp-port",
    "pp-port-add",
    "pp-port-probe",
    "pp-port-candidates",
    "pp-categories",
    "pp-operation",
]


# ---------------------------------------------------------------------------
# fixtures


def problem(status, code, title, detail, revision=None, extra=None):
    obj = {
        "type": "about:blank",
        "title": title,
        "status": status,
        "code": code,
        "detail": detail,
        "instance": "/secret-instance",
        "trace_id": "trace-secret-xyz",
        "errors": [{"field": "secretfield", "message": "secretmsg"}],
    }
    if revision is not None:
        obj["revision"] = revision
    if extra:
        obj.update(extra)
    return obj


def status_payload():
    return {
        "ok": True,
        "version": "test-version",
        "commit": "abc123",
        "uptime_s": 12,
        "engine": {"state": "ready", "generation": 1, "hash": "hash", "outbounds": 2},
        "counts": {"nodes": 2, "entries": 1, "sources": 1, "chains": 0, "zones": 0},
        "health": {"healthy": 2, "degraded": 0, "down": 0, "unknown": 0, "stale": 0, "total": 2},
    }


def node_payload(key="nk_test", name="Node", country="JP", protocol="vmess"):
    return {
        "key": key,
        "name": name,
        "protocol": protocol,
        "server": "203.0.113.10",
        "port": 443,
        "transport": {"type": "tcp", "path": "", "host": "", "service_name": ""},
        "security": {"type": "none", "sni": ""},
        "sources": [{"source_id": 1, "present": True}],
        "country": country,
        "country_source": "manual",
        "disabled": False,
        "tags": ["t1"],
        "note": "",
        "first_seen_at": "2024-01-01T00:00:00Z",
        "last_seen_at": "2024-01-01T00:00:00Z",
        "revision": "1",
        "health": {
            "state": "healthy",
            "latency_ms": 12,
            "checked_at": "2024-01-01T00:00:00Z",
            "success_streak": 1,
            "fail_streak": 0,
            "last_error": "",
            "stale": False,
            "source": "probe",
            "cooldown_until": None,
        },
        "profile": None,
    }


def profile_payload():
    return {
        "exit_ip": "203.0.113.10",
        "country": "JP",
        "city": "Tokyo",
        "asn": 64500,
        "org": "Example ISP",
        "latitude": 35.6,
        "longitude": 139.7,
        "network_type": "datacenter",
        "geo_source": "test",
        "hosting": True,
        "proxy": False,
        "purity": {"score": 80, "label": "clean"},
        "updated_at": "2024-01-01T00:00:00Z",
    }


def entry_payload(entry_id=1, name="p1", port=23001):
    return {
        "id": entry_id,
        "name": name,
        "listen_host": "127.0.0.1",
        "port": port,
        "enabled": True,
        "mode": "random",
        "strategy": "rotate",
        "filter": {"countries": [], "protocols": [], "source_ids": [], "tags": []},
        "chain_id": None,
        "listener": {
            "state": "running",
            "error": "",
            "since": "2024-01-01T00:00:00Z",
            "addr": "127.0.0.1:%d" % port,
        },
        "revision": "1",
        "created_at": "2024-01-01T00:00:00Z",
        "updated_at": "2024-01-01T00:00:00Z",
    }


def category_payload(cat_id=1, name="低延迟", system=True, sort_order=0, revision="1"):
    return {
        "id": cat_id,
        "name": name,
        "system": system,
        "sort_order": sort_order,
        "revision": revision,
        "created_at": "2024-01-01T00:00:00Z",
        "updated_at": "2024-01-01T00:00:00Z",
    }


def entry_candidates_payload(
    entry_id=1, mode="random", engine_checked=True, items=None, missing=None
):
    return {
        "entry_id": entry_id,
        "mode": mode,
        "engine_checked": engine_checked,
        "generated_at": "2024-01-01T00:00:00Z",
        "items": items if items is not None else [],
        "missing_outbound": missing if missing is not None else [],
    }


def candidate_row(key="nk_a", name="A", country="JP", latency=120, state="healthy"):
    return {
        "node_key": key,
        "name": name,
        "protocol": "vmess",
        "country": country,
        "latency_ms": latency,
        "health_state": state,
        "checked_at": "2024-01-01T00:00:00Z",
    }


def chain_health_payload():
    return {
        "state": "healthy",
        "latency_ms": 42,
        "checked_at": "2024-01-01T00:00:00Z",
        "success_streak": 1,
        "fail_streak": 0,
        "last_error": "",
        "stale": False,
        "source": "probe",
        "cooldown_until": None,
    }


def chain_payload(chain_id=1, name="c1", mode="fixed", hops=None):
    if hops is None:
        hops = ["nk_a", "nk_b"] if mode == "fixed" else []
    return {
        "id": chain_id,
        "name": name,
        "enabled": True,
        "hops": hops,
        "mode": mode,
        "filter": {"countries": [], "protocols": [], "source_ids": [], "tags": []},
        "min_hops": 1,
        "max_hops": 2,
        "candidate_limit": 8,
        "probe_url": "",
        "revision": "1",
        "health": chain_health_payload(),
    }


def chain_candidate_payload(chain_id=1, slot=0, hops=None, state="healthy"):
    return {
        "id": slot + 1,
        "chain_id": chain_id,
        "slot": slot,
        "hops": hops if hops is not None else ["nk_a"],
        "path_key": "path-%d" % slot,
        "active": True,
        "health": {
            "state": state,
            "latency_ms": 42 + slot,
            "ewma_ms": 45.5 + slot,
            "p95_ms": 60.0 + slot,
            "jitter_ms": 3.0,
            "success_count": 10,
            "failure_count": 1,
            "consecutive_failures": 0,
            "sample_count": 11,
            "last_error": "",
            "checked_at": "2024-01-01T00:00:00Z",
            "stale": False,
            "source": "probe",
            "cooldown_until": None,
            "updated_at": "2024-01-01T00:00:00Z",
        },
    }


def operation_payload(op_id="op_1", kind="node.probe", state="queued", result=None, error=None, done=0, total=1):
    return {
        "id": op_id,
        "kind": kind,
        "state": state,
        "progress": {"done": done, "total": total},
        "result": result,
        "error": error,
        "created_at": "2024-01-01T00:00:00Z",
        "started_at": None,
        "finished_at": None,
    }


def auth_ok(record, token):
    return record["headers"].get("authorization") == "Bearer " + token


class FakeAPI:
    def __init__(self):
        self.requests = []
        self.handler = None

    def dispatch(self, record):
        if self.handler is None:
            return 404, {}, problem(404, "not_found", "Not Found", "no route")
        return self.handler(record)


class MockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def do_GET(self):
        self._handle()

    def do_POST(self):
        self._handle()

    def do_PATCH(self):
        self._handle()

    def do_DELETE(self):
        self._handle()

    def _handle(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length > 0 else b""
        parts = urllib.parse.urlsplit(self.path)
        query = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
        record = {
            "method": self.command,
            "path": parts.path,
            "raw_path": self.path,
            "query": query,
            "headers": {k.lower(): v for k, v in self.headers.items()},
            "body": body,
        }
        self.server.api.requests.append(record)
        try:
            status, headers, payload = self.server.api.dispatch(record)
        except Exception:
            status, headers, payload = 500, {}, problem(500, "internal", "Internal", "handler error")
        if isinstance(payload, (dict, list)):
            data = json.dumps(payload).encode("utf-8")
            default_type = "application/json"
        elif payload is None:
            data = b""
            default_type = "application/json"
        elif isinstance(payload, bytes):
            data = payload
            default_type = "application/json"
        else:
            data = str(payload).encode("utf-8")
            default_type = "text/plain"
        self.send_response(status)
        self.send_header("Content-Type", headers.get("Content-Type", default_type))
        for key, value in headers.items():
            if key.lower() == "content-type":
                continue
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            try:
                self.wfile.write(data)
            except OSError:
                pass
        self.close_connection = True


class ServerTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pp-test-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.api = FakeAPI()
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), MockHandler)
        self.httpd.daemon_threads = True
        self.httpd.api = self.api
        self.port = self.httpd.server_address[1]
        self.base_url = "http://127.0.0.1:%d" % self.port
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self.thread.start()
        self.addCleanup(self._stop_server)
        self.home = os.path.join(self.tmp, "home")
        os.makedirs(self.home)
        self.xdg = os.path.join(self.home, ".config")
        os.makedirs(self.xdg)
        self.token = TOKEN

    def _stop_server(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)

    def clean_env(self):
        env = {}
        for key in ("PATH", "LANG", "LC_ALL", "TMPDIR"):
            if key in os.environ:
                env[key] = os.environ[key]
        env.setdefault("PATH", "/usr/local/bin:/usr/bin:/bin")
        env["HOME"] = self.home
        env["XDG_CONFIG_HOME"] = self.xdg
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        return env

    def api_env(self, url=None, token=None):
        return {
            "PROXY_POOL_URL": url if url is not None else self.base_url,
            "PROXY_POOL_TOKEN": token if token is not None else self.token,
        }

    def run_pp(self, args, env_extra=None, extra_env=None, timeout=20, executable=None):
        env = self.clean_env()
        if extra_env:
            env.update(extra_env)
        if env_extra:
            env.update(env_extra)
        return subprocess.run(
            [executable or PP] + list(args),
            capture_output=True,
            text=True,
            env=env,
            cwd=self.tmp,
            timeout=timeout,
        )

    def write_config(self, content, path=None, mode=0o600):
        if path is None:
            path = os.path.join(self.xdg, "proxy-pool", "client.env")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.chmod(path, mode)
        return path

    def write_token_file(self, content=None, name="token", mode=0o600):
        path = os.path.join(self.tmp, name)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(content if content is not None else self.token + "\n")
        os.chmod(path, mode)
        return path

    def assert_no_token(self, result, token=None):
        token = token if token is not None else self.token
        self.assertNotIn(token, result.stdout)
        self.assertNotIn(token, result.stderr)
        self.assertNotIn("Authorization", result.stdout)
        self.assertNotIn("Authorization", result.stderr)
        self.assertNotIn("Bearer", result.stdout)
        self.assertNotIn("Bearer", result.stderr)

    def stderr_json(self, result):
        lines = [line for line in result.stderr.splitlines() if line.strip()]
        self.assertEqual(len(lines), 1, "expected one stderr line, got: %r" % result.stderr)
        return json.loads(lines[0])


# ---------------------------------------------------------------------------
# static checks


class StaticSkillTests(unittest.TestCase):
    def test_files_exist_and_are_executable(self):
        self.assertTrue(os.path.isfile(SKILL_MD))
        self.assertTrue(os.path.isfile(PP))
        self.assertTrue(os.path.isfile(INSTALLER))
        self.assertTrue(os.access(PP, os.X_OK), "scripts/pp must be executable")
        self.assertTrue(
            os.access(INSTALLER, os.X_OK), "install-quick-commands.sh must be executable"
        )
        with open(PP, "r", encoding="utf-8") as fh:
            first = fh.readline()
        self.assertTrue(first.startswith("#!"), "pp must have a shebang")
        self.assertIn("python3", first)
        with open(INSTALLER, "r", encoding="utf-8") as fh:
            first = fh.readline()
        self.assertTrue(first.startswith("#!/usr/bin/env bash"))

    def test_skill_md_frontmatter_and_static_safety(self):
        with open(SKILL_MD, "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertTrue(text.startswith("---\n"))
        end = text.find("\n---", 3)
        self.assertGreater(end, 0)
        frontmatter = text[4:end]
        self.assertRegex(frontmatter, r"(?m)^name: proxy-pool-ops\s*$")
        self.assertRegex(frontmatter, r"(?m)^description:\s*\S")
        # The description must say when to use / not use this skill.
        for word in ("节点", "端口", "探测"):
            self.assertIn(word, frontmatter)
        self.assertIn("不用于", frontmatter)
        # No real / dynamic state or credentials in the docs.
        forbidden_dev_token = "-".join(["dev", "admin", "token"])
        self.assertNotIn(forbidden_dev_token, text)
        self.assertNotIn("~/Projects/", text)
        self.assertNotIn("127.0.0.1:8080", text)
        self.assertIsNone(
            re.search(r"\b20\d\d-\d\d-\d\d\b", text),
            "SKILL.md must not contain fixed dates",
        )
        self.assertIsNone(
            re.search(r"\b\d+\s*(?:个)?\s*节点", text),
            "SKILL.md must not contain dynamic node counts",
        )

    def test_pp_source_invariants(self):
        with open(PP, "r", encoding="utf-8") as fh:
            source = fh.read()
        self.assertIn("sys.dont_write_bytecode = True", source)
        self.assertIn("ProxyHandler({})", source)
        self.assertIn("HTTPRedirectHandler", source)
        self.assertNotIn("shell=True", source)
        self.assertNotIn("os.system", source)
        self.assertNotIn("-".join(["dev", "admin", "token"]), source)
        self.assertNotIn("verify=False", source)

    def test_no_pycache_in_skill_dir(self):
        leftovers = []
        for root, dirs, files in os.walk(SKILL_DIR):
            if "__pycache__" in dirs:
                leftovers.append(os.path.join(root, "__pycache__"))
            for name in files:
                if name.endswith(".pyc"):
                    leftovers.append(os.path.join(root, name))
        self.assertEqual(leftovers, [], "unexpected bytecode artifacts: %r" % leftovers)


# ---------------------------------------------------------------------------
# configuration and security


class ConfigTests(ServerTestCase):
    def test_url_priority_cli_env_config(self):
        self.api.handler = lambda rec: (
            (200, {}, status_payload())
            if auth_ok(rec, self.token)
            else (401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token"))
        )
        cfg = self.write_config(
            "PROXY_POOL_URL=%s\nPROXY_POOL_TOKEN=%s\n" % (self.base_url, self.token)
        )
        # CLI wins over an invalid env value and uses the config token.
        result = self.run_pp(
            ["status", "--url", self.base_url + "/", "--json"],
            env_extra={
                "PROXY_POOL_URL": "ftp://invalid.example",
                "PROXY_POOL_CONFIG": cfg,
            },
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_no_token(result)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/status")
        self.assertEqual(self.api.requests[-1]["query"], [])

        # Env URL wins over the config URL.
        self.write_config(
            "PROXY_POOL_URL=http://127.0.0.1:1\nPROXY_POOL_TOKEN=%s\n" % self.token,
            path=cfg,
        )
        before = len(self.api.requests)
        result = self.run_pp(
            ["status", "--json"],
            env_extra={"PROXY_POOL_URL": self.base_url, "PROXY_POOL_CONFIG": cfg},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.api.requests), before + 1)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/status")

        # Config URL is used when no --url / env URL is present (trailing slash trimmed).
        self.write_config(
            "PROXY_POOL_URL=%s/\nPROXY_POOL_TOKEN=%s\n" % (self.base_url, self.token),
            path=cfg,
        )
        before = len(self.api.requests)
        result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_CONFIG": cfg})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.api.requests), before + 1)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/status")

    def test_invalid_urls_are_rejected(self):
        bad_urls = [
            "ftp://example.invalid",
            "http://user:secretpass@127.0.0.1:%d" % self.port,
            self.base_url + "/?x=1",
            self.base_url + "/#frag",
            self.base_url + "?",
        ]
        for bad in bad_urls:
            result = self.run_pp(
                ["status", "--url", bad, "--json"],
                env_extra={"PROXY_POOL_TOKEN": self.token},
            )
            self.assertEqual(result.returncode, 2, (bad, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertNotIn("secretpass", result.stderr)
            self.assertIn("usage_error", result.stderr)

        for bad in bad_urls[:3]:
            result = self.run_pp(
                ["status", "--json"],
                env_extra={"PROXY_POOL_URL": bad, "PROXY_POOL_TOKEN": self.token},
            )
            self.assertEqual(result.returncode, 3, (bad, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertNotIn("secretpass", result.stderr)
            self.assertIn("config_error", result.stderr)

        for bad in ["not-a-url", "ftp://example.invalid", self.base_url + "/?x=1"]:
            cfg = self.write_config(
                "PROXY_POOL_URL=%s\nPROXY_POOL_TOKEN=%s\n" % (bad, self.token)
            )
            result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_CONFIG": cfg})
            self.assertEqual(result.returncode, 3, (bad, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertIn("config_error", result.stderr)

        self.assertEqual(self.api.requests, [], "invalid URLs must not cause requests")

    def test_token_priority_and_token_files(self):
        self.api.handler = lambda rec: (200, {}, status_payload())

        def check(env_extra, expected):
            result = self.run_pp(["status", "--json"], env_extra=env_extra)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                self.api.requests[-1]["headers"].get("authorization"),
                "Bearer " + expected,
            )
            self.assert_no_token(result, expected)

        env_file = self.write_token_file("env-file-token-333\n", name="env-token")
        cfg_file = self.write_token_file("cfg-file-token-111\n", name="cfg-token")
        cfg = self.write_config(
            "PROXY_POOL_URL=%s\nPROXY_POOL_TOKEN=cfg-token-222\nPROXY_POOL_TOKEN_FILE=%s\n"
            % (self.base_url, cfg_file)
        )

        # env token > env token file > config token > config token file
        check(
            {
                "PROXY_POOL_CONFIG": cfg,
                "PROXY_POOL_TOKEN": "env-token-444",
                "PROXY_POOL_TOKEN_FILE": env_file,
            },
            "env-token-444",
        )
        check(
            {"PROXY_POOL_CONFIG": cfg, "PROXY_POOL_TOKEN_FILE": env_file},
            "env-file-token-333",
        )
        check({"PROXY_POOL_CONFIG": cfg}, "cfg-token-222")

        self.write_config(
            "PROXY_POOL_URL=%s\nPROXY_POOL_TOKEN_FILE=%s\n" % (self.base_url, cfg_file),
            path=cfg,
        )
        check({"PROXY_POOL_CONFIG": cfg}, "cfg-file-token-111")

        self.write_config("PROXY_POOL_URL=%s\n" % self.base_url, path=cfg)
        result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_CONFIG": cfg})
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")
        self.assertIn("config_error", result.stderr)
        for secret in (
            "env-token-444",
            "env-file-token-333",
            "cfg-token-222",
            "cfg-file-token-111",
        ):
            self.assertNotIn(secret, result.stderr)

    def test_default_config_path_and_syntax(self):
        self.api.handler = lambda rec: (
            (200, {}, status_payload())
            if auth_ok(rec, "cfg-token-quoted")
            else (401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token"))
        )
        self.write_config(
            "# comment line\n"
            "\n"
            "   # indented comment\n"
            'export PROXY_POOL_URL="%s/"  # base URL comment\n'
            "\n"
            "PROXY_POOL_TOKEN='cfg-token-quoted' # token comment\n"
            "UNUSED_KEY=ignored value # trailing comment\n" % self.base_url
        )
        result = self.run_pp(["status", "--json"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/status")
        self.assert_no_token(result, "cfg-token-quoted")

        # Explicit config path overrides the default location.
        explicit = self.write_config(
            "PROXY_POOL_URL=%s\nPROXY_POOL_TOKEN=explicit-token-555\n" % self.base_url,
            path=os.path.join(self.tmp, "explicit.env"),
        )
        self.api.handler = lambda rec: (
            (200, {}, status_payload())
            if auth_ok(rec, "explicit-token-555")
            else (401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token"))
        )
        result = self.run_pp(
            ["status", "--json"],
            env_extra={"PROXY_POOL_CONFIG": explicit},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_no_token(result, "explicit-token-555")

        # Explicit missing / malformed / directory config => exit 3.
        missing = os.path.join(self.tmp, "missing.env")
        result = self.run_pp(
            ["status", "--json"], env_extra={"PROXY_POOL_CONFIG": missing}
        )
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")
        self.assertIn("not found", result.stderr)

        malformed = self.write_config("THIS IS NOT A VALID LINE\n", path=os.path.join(self.tmp, "bad.env"))
        result = self.run_pp(
            ["status", "--json"], env_extra={"PROXY_POOL_CONFIG": malformed}
        )
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")
        self.assertIn("config_error", result.stderr)

        directory = os.path.join(self.tmp, "configdir")
        os.makedirs(directory)
        result = self.run_pp(
            ["status", "--json"], env_extra={"PROXY_POOL_CONFIG": directory}
        )
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")

    def test_config_command_substitution_is_literal(self):
        marker = os.path.join(self.tmp, "must-not-exist")
        literal_token = "$(touch %s)" % marker
        self.api.handler = lambda rec: (200, {}, status_payload())
        cfg = self.write_config(
            "PROXY_POOL_URL=%s\nPROXY_POOL_TOKEN=%s\n" % (self.base_url, literal_token)
        )
        result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_CONFIG": cfg})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(os.path.exists(marker), "config value must not be executed")
        self.assertEqual(
            self.api.requests[-1]["headers"].get("authorization"),
            "Bearer " + literal_token,
        )
        self.assertNotIn(literal_token, result.stdout)
        self.assertNotIn(literal_token, result.stderr)

    def test_config_permissions_warning_does_not_leak_value(self):
        self.api.handler = lambda rec: (200, {}, status_payload())
        cfg = self.write_config(
            "PROXY_POOL_URL=%s\nPROXY_POOL_TOKEN=%s\n" % (self.base_url, self.token),
            mode=0o644,
        )
        result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_CONFIG": cfg})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("warning", result.stderr)
        self.assertIn("chmod 600", result.stderr)
        self.assert_no_token(result)
        json.loads(result.stdout)

        os.chmod(cfg, 0o600)
        result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_CONFIG": cfg})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assert_no_token(result)

    def test_missing_url_or_token(self):
        result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_TOKEN": self.token})
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")
        self.assertIn("config_error", result.stderr)
        self.assert_no_token(result)

        result = self.run_pp(["status", "--json"], env_extra={"PROXY_POOL_URL": self.base_url})
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")

        result = self.run_pp(["status", "--json"])
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")

        missing_file = os.path.join(self.tmp, "no-such-token-file")
        result = self.run_pp(
            ["status", "--json"],
            env_extra={
                "PROXY_POOL_URL": self.base_url,
                "PROXY_POOL_TOKEN_FILE": missing_file,
            },
        )
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")
        self.assertIn("PROXY_POOL_TOKEN_FILE", result.stderr)

        empty_file = self.write_token_file("\n   \n", name="empty-token")
        result = self.run_pp(
            ["status", "--json"],
            env_extra={
                "PROXY_POOL_URL": self.base_url,
                "PROXY_POOL_TOKEN_FILE": empty_file,
            },
        )
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stdout, "")
        self.assertEqual(self.api.requests, [])

    def test_token_command_line_option_is_rejected(self):
        cases = [
            ["status", "--token", "supersecret-value"],
            ["--token=supersecret-value", "status"],
            ["status", "--token=supersecret-value"],
        ]
        for args in cases:
            result = self.run_pp(args, env_extra=self.api_env())
            self.assertEqual(result.returncode, 2, (args, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertNotIn("supersecret-value", result.stderr)
            self.assertIn("usage_error", result.stderr)
        self.assertEqual(self.api.requests, [])

    def test_environment_proxy_is_ignored(self):
        self.api.handler = lambda rec: (200, {}, status_payload())
        env = self.api_env()
        for name in (
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
        ):
            env[name] = "http://127.0.0.1:1"
        result = self.run_pp(["status", "--json"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(self.api.requests[0]["path"], "/api/v1/status")
        self.assert_no_token(result)


# ---------------------------------------------------------------------------
# nodes


class NodesTests(ServerTestCase):
    def _simple_nodes_handler(self, page_fn=None):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes":
                if page_fn:
                    return page_fn(rec)
                return 200, {}, {"items": [node_payload()], "next_cursor": None}
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes/nk_test/profile":
                return 200, {}, profile_payload()
            if rec["method"] == "GET" and rec["path"].startswith("/api/v1/nodes/"):
                return 200, {}, node_payload()
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_nodes_list_query_mapping_and_only_given(self):
        self._simple_nodes_handler()
        args = [
            "nodes", "list",
            "--q", "hello world",
            "--country", "JP",
            "--protocol", "vmess",
            "--source-id", "2",
            "--health", "healthy",
            "--disabled", "false",
            "--tag", "t1",
            "--limit", "5",
            "--cursor", "c1",
            "--json",
        ]
        result = self.run_pp(args, env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_no_token(result)
        self.assertEqual(
            self.api.requests[0]["query"],
            [
                ("q", "hello world"),
                ("country", "JP"),
                ("protocol", "vmess"),
                ("source_id", "2"),
                ("health", "healthy"),
                ("disabled", "false"),
                ("tag", "t1"),
                ("limit", "5"),
                ("cursor", "c1"),
            ],
        )

        result = self.run_pp(
            ["nodes", "list", "--country", "TR", "--limit", "2", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["query"], [("country", "TR"), ("limit", "2")])

        for args, expected in (
            (["--disabled=false", "--limit", "1"], [("disabled", "false"), ("limit", "1")]),
            (["--disabled", "true", "--limit", "1"], [("disabled", "true"), ("limit", "1")]),
            (["--health", "down", "--limit", "1"], [("health", "down"), ("limit", "1")]),
        ):
            result = self.run_pp(
                ["nodes", "list"] + args + ["--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(self.api.requests[-1]["query"], expected)

    def test_nodes_list_single_page_raw_and_all_merged(self):
        def page_fn(rec):
            cursor = dict(rec["query"]).get("cursor")
            if cursor is None:
                return 200, {}, {
                    "items": [node_payload(key="nk_a")],
                    "next_cursor": "c2",
                    "extra": {"keep": True},
                }
            if cursor == "c2":
                return 200, {}, {"items": [node_payload(key="nk_b")], "next_cursor": None}
            return 200, {}, {"items": [], "next_cursor": None}

        self._simple_nodes_handler(page_fn)

        result = self.run_pp(
            ["nodes", "list", "--limit", "1", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = {
            "items": [node_payload(key="nk_a")],
            "next_cursor": "c2",
            "extra": {"keep": True},
        }
        self.assertEqual(json.loads(result.stdout), expected)

        self.api.requests.clear()
        result = self.run_pp(
            ["nodes", "list", "--country", "JP", "--limit", "1", "--all", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(set(output.keys()), {"items", "next_cursor"})
        self.assertIsNone(output["next_cursor"])
        self.assertEqual([item["key"] for item in output["items"]], ["nk_a", "nk_b"])
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual(
            self.api.requests[0]["query"],
            [("country", "JP"), ("limit", "1")],
        )
        self.assertEqual(
            self.api.requests[1]["query"],
            [("country", "JP"), ("limit", "1"), ("cursor", "c2")],
        )
        self.assert_no_token(result)

    def test_nodes_list_all_repeated_cursor_and_max_pages(self):
        def repeated(rec):
            return 200, {}, {
                "items": [node_payload(key="nk_%d" % len(self.api.requests))],
                "next_cursor": "same",
            }

        self._simple_nodes_handler(repeated)
        result = self.run_pp(["nodes", "list", "--all", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertIsNone(output["next_cursor"])
        self.assertEqual(len(output["items"]), 2)
        self.assertEqual(len(self.api.requests), 2)
        self.assertIn("pagination stopped", result.stderr)
        self.assert_no_token(result)

        def endless(rec):
            cursor = dict(rec["query"]).get("cursor")
            n = 0 if cursor is None else int(cursor[1:]) + 1
            return 200, {}, {
                "items": [node_payload(key="nk_%d" % n)],
                "next_cursor": "c%d" % n,
            }

        self._simple_nodes_handler(endless)
        self.api.requests.clear()
        result = self.run_pp(
            ["nodes", "list", "--all", "--limit", "1", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(len(self.api.requests), 100)
        self.assertEqual(len(output["items"]), 100)
        self.assertIsNone(output["next_cursor"])
        self.assertIn("100 pages", result.stderr)

    def test_nodes_list_validation(self):
        self._simple_nodes_handler()
        cases = [
            ["--limit", "0"],
            ["--limit", "201"],
            ["--limit", "abc"],
            ["--health", "bogus"],
            ["--source-id", "0"],
            ["--source-id", "abc"],
            ["--disabled", "maybe"],
            ["--cursor", "c", "--all"],
            ["--q", ""],
            ["--country", ""],
            ["--cursor", ""],
        ]
        for extra in cases:
            result = self.run_pp(
                ["nodes", "list"] + extra + ["--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, (extra, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertIn("usage_error", result.stderr)
        self.assertEqual(self.api.requests, [])

    def test_nodes_get_profile_and_path_encoding(self):
        self._simple_nodes_handler()
        result = self.run_pp(["nodes", "get", "nk_test", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/nodes/nk_test")
        self.assertEqual(json.loads(result.stdout), node_payload())
        self.assert_no_token(result)

        result = self.run_pp(
            ["nodes", "profile", "nk_test", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/nodes/nk_test/profile")
        self.assertEqual(json.loads(result.stdout), profile_payload())

        result = self.run_pp(["nodes", "get", "nk_test", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("key: nk_test", result.stdout)
        self.assertIn("health.state: healthy", result.stdout)
        self.assertIn("health.latency_ms: 12", result.stdout)
        self.assertEqual(result.stderr, "")

        weird_key = "nk/a b?x#y"
        result = self.run_pp(["nodes", "get", weird_key, "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            self.api.requests[-1]["raw_path"],
            "/api/v1/nodes/" + urllib.parse.quote(weird_key, safe=""),
        )
        self.assertEqual(self.api.requests[-1]["query"], [])

        result = self.run_pp(["nodes", "get", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 2)

    def _node_probe_handler(self, accepted_state="queued", poll_sequence=None, op_id="op_node_1"):
        self.poll_sequence = poll_sequence or []
        self.poll_count = 0

        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "POST" and rec["path"] == "/api/v1/nodes/KEY/probe":
                self.poll_count = 0
                accepted = operation_payload(op_id=op_id, kind="node.probe", state=accepted_state)
                return 202, {"Location": "/api/v1/operations/op_wrong_location"}, accepted
            if rec["method"] == "GET" and rec["path"] == "/api/v1/operations/" + op_id:
                self.poll_count += 1
                idx = min(self.poll_count - 1, len(self.poll_sequence) - 1)
                return 200, {}, self.poll_sequence[idx]
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_nodes_probe_idempotency_and_wait_success(self):
        running = operation_payload(op_id="op_node_1", kind="node.probe", state="running")
        final = operation_payload(
            op_id="op_node_1",
            kind="node.probe",
            state="succeeded",
            done=1,
            result={
                "node_key": "KEY",
                "health": {
                    "state": "healthy",
                    "latency_ms": 37,
                    "last_error": "",
                    "checked_at": "2024-01-01T00:00:00Z",
                },
            },
        )
        self._node_probe_handler(poll_sequence=[running, final])

        result = self.run_pp(
            ["nodes", "probe", "KEY", "--idempotency-key", "my-key-123", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(self.api.requests[0]["method"], "POST")
        self.assertEqual(
            self.api.requests[0]["headers"].get("idempotency-key"), "my-key-123"
        )
        self.assertEqual(json.loads(result.stdout)["id"], "op_node_1")
        self.assert_no_token(result)

        self.api.requests.clear()
        keys = []
        for _ in range(2):
            result = self.run_pp(
                ["nodes", "probe", "KEY", "--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            key = self.api.requests[-1]["headers"].get("idempotency-key")
            self.assertRegex(str(key), r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
            keys.append(key)
        self.assertNotEqual(keys[0], keys[1])

        self.api.requests.clear()
        result = self.run_pp(
            [
                "nodes", "probe", "KEY",
                "--idempotency-key", "wait-key",
                "--wait", "--wait-timeout", "5", "--poll-interval", "0.01",
                "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), final)
        posts = [r for r in self.api.requests if r["method"] == "POST"]
        polls = [r for r in self.api.requests if r["method"] == "GET"]
        self.assertEqual(len(posts), 1)
        self.assertEqual(posts[0]["headers"].get("idempotency-key"), "wait-key")
        self.assertGreaterEqual(len(polls), 2)
        for poll in polls:
            self.assertNotIn("idempotency-key", poll["headers"])
            self.assertEqual(poll["path"], "/api/v1/operations/op_node_1")
        self.assert_no_token(result)

        self.api.requests.clear()
        result = self.run_pp(
            [
                "nodes", "probe", "KEY", "--wait",
                "--wait-timeout", "5", "--poll-interval", "0.01", "--human",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertIn("state: succeeded", result.stdout)
        self.assertIn("result.node_key: KEY", result.stdout)
        self.assertIn("result.health.state: healthy", result.stdout)
        self.assertIn("result.health.latency_ms: 37", result.stdout)
        self.assertIn("result.health.last_error:", result.stdout)
        self.assertNotIn("result.ok", result.stdout)
        self.assert_no_token(result)

    def test_nodes_probe_wait_failure_cancel_timeout(self):
        self._node_probe_handler(
            poll_sequence=[
                operation_payload(
                    op_id="op_fail", kind="node.probe", state="failed",
                    error={"code": "operation_failed", "detail": "probe failed"},
                )
            ],
            op_id="op_fail",
        )
        result = self.run_pp(
            [
                "nodes", "probe", "KEY", "--wait", "--poll-interval", "0.01",
                "--wait-timeout", "5", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9, result.stderr)
        self.assertEqual(json.loads(result.stdout)["state"], "failed")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err["code"], "operation_failed")
        self.assertIn("op_fail", err["detail"])
        self.assert_no_token(result)

        result = self.run_pp(
            [
                "nodes", "probe", "KEY", "--wait", "--poll-interval", "0.01",
                "--wait-timeout", "5", "--human",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9)
        self.assertEqual(result.stdout, "")
        self.assertIn("error:", result.stderr)
        self.assertIn("op_fail", result.stderr)
        self.assertIn("failed", result.stderr)

        self._node_probe_handler(
            poll_sequence=[
                operation_payload(op_id="op_cancel", kind="node.probe", state="canceled")
            ],
            op_id="op_cancel",
        )
        result = self.run_pp(
            [
                "nodes", "probe", "KEY", "--wait", "--poll-interval", "0.01",
                "--wait-timeout", "5", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9)
        self.assertEqual(json.loads(result.stdout)["state"], "canceled")
        self.assertEqual(self.stderr_json(result)["error"]["code"], "operation_canceled")

        self._node_probe_handler(
            poll_sequence=[operation_payload(op_id="op_slow", kind="node.probe", state="running")],
            op_id="op_slow",
        )
        result = self.run_pp(
            [
                "nodes", "probe", "KEY", "--wait", "--poll-interval", "0.01",
                "--wait-timeout", "0.05", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9)
        self.assertEqual(json.loads(result.stdout)["state"], "running")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err["code"], "operation_timeout")
        self.assertIn("op_slow", err["detail"])

        result = self.run_pp(
            [
                "nodes", "probe", "KEY", "--wait", "--poll-interval", "0.01",
                "--wait-timeout", "0.03", "--human",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9)
        self.assertEqual(result.stdout, "")
        self.assertIn("op_slow", result.stderr)
        self.assertIn("did not finish", result.stderr)

    def test_nodes_probe_poll_http_errors(self):
        cases = [(401, 4), (403, 7), (404, 5), (500, 8), (503, 8)]
        for poll_status, expected_exit in cases:
            def handler(rec, poll_status=poll_status):
                if not auth_ok(rec, self.token):
                    return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
                if rec["method"] == "POST" and rec["path"] == "/api/v1/nodes/KEY/probe":
                    return 202, {"Location": "/api/v1/operations/op_err"}, operation_payload(
                        op_id="op_err", kind="node.probe", state="queued"
                    )
                if rec["method"] == "GET" and rec["path"] == "/api/v1/operations/op_err":
                    return poll_status, {}, problem(
                        poll_status, "internal" if poll_status >= 500 else "forbidden",
                        "Error", "poll failure",
                    )
                return 404, {}, problem(404, "not_found", "Not Found", "no route")

            self.api.handler = handler
            result = self.run_pp(
                [
                    "nodes", "probe", "KEY", "--wait", "--poll-interval", "0.01",
                    "--wait-timeout", "5", "--json",
                ],
                env_extra=self.api_env(),
            )
            self.assertEqual(result.returncode, expected_exit, (poll_status, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertEqual(self.stderr_json(result)["error"]["status"], poll_status)

        # Missing operation id (and no usable Location) => protocol error 8.
        def no_id_handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "POST":
                return 202, {}, {"kind": "node.probe", "state": "queued"}
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = no_id_handler
        self.api.requests.clear()
        result = self.run_pp(
            [
                "nodes", "probe", "KEY", "--wait", "--poll-interval", "0.01",
                "--wait-timeout", "5", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 8)
        self.assertEqual(result.stdout, "")
        self.assertEqual(self.stderr_json(result)["error"]["code"], "protocol_error")
        self.assertEqual(len(self.api.requests), 1)

    def test_nodes_probe_invalid_arguments(self):
        self._node_probe_handler(poll_sequence=[operation_payload()])
        cases = [
            ["nodes", "probe", "KEY", "--idempotency-key", "", "--json"],
            ["nodes", "probe", "KEY", "--idempotency-key", "   ", "--json"],
            ["nodes", "probe", "KEY", "--wait-timeout", "0", "--json"],
            ["nodes", "probe", "KEY", "--poll-interval", "0", "--json"],
            ["nodes", "probe", "KEY", "--wait-timeout", "abc", "--json"],
            ["nodes", "probe", "--json"],
        ]
        for args in cases:
            result = self.run_pp(args, env_extra=self.api_env())
            self.assertEqual(result.returncode, 2, (args, result.stderr))
            self.assertEqual(result.stdout, "")
        self.assertEqual(self.api.requests, [])


# ---------------------------------------------------------------------------
# chains


class ChainsTests(ServerTestCase):
    def _handler(self, page_fn=None, candidate_page_fn=None, probe_state="succeeded"):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/chains":
                if page_fn:
                    return page_fn(rec)
                return 200, {}, {
                    "items": [chain_payload(1), chain_payload(2, "auto-1", "auto", [])],
                    "next_cursor": None,
                }
            if rec["method"] == "GET" and rec["path"] == "/api/v1/chains/1":
                return 200, {}, chain_payload(1)
            if rec["method"] == "GET" and rec["path"] == "/api/v1/chains/2":
                return 200, {}, chain_payload(2, "auto-1", "auto", [])
            if rec["method"] == "POST" and rec["path"] == "/api/v1/chains":
                body = json.loads(rec["body"].decode("utf-8"))
                return 201, {}, chain_payload(
                    7, body["name"], body.get("mode", "fixed"), body.get("hops", [])
                )
            if rec["method"] == "GET" and rec["path"] == "/api/v1/chains/1/candidates":
                if candidate_page_fn:
                    return candidate_page_fn(rec)
                return 200, {}, {
                    "items": [chain_candidate_payload(1, 0), chain_candidate_payload(1, 1)],
                    "next_cursor": None,
                }
            if rec["method"] == "POST" and rec["path"] == "/api/v1/chains/1/probe":
                return 202, {"Location": "/api/v1/operations/op_chain"}, operation_payload(
                    op_id="op_chain", kind="chain.probe", state="queued"
                )
            if rec["method"] == "GET" and rec["path"] == "/api/v1/operations/op_chain":
                return 200, {}, operation_payload(
                    op_id="op_chain",
                    kind="chain.probe",
                    state=probe_state,
                    done=1,
                    total=1,
                    result={
                        "chain_id": 1,
                        "health": chain_health_payload(),
                        "candidates": [
                            chain_candidate_payload(1, 0),
                            chain_candidate_payload(1, 1, ["nk_a", "nk_b"], "degraded"),
                        ],
                    },
                )
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_chains_list_pagination_and_validation(self):
        def page_fn(rec):
            cursor = dict(rec["query"]).get("cursor")
            if cursor is None or cursor == "c1":
                return 200, {}, {
                    "items": [chain_payload(1)],
                    "next_cursor": "c2",
                    "extra": True,
                }
            if cursor == "c2":
                return 200, {}, {
                    "items": [chain_payload(2, "auto-1", "auto", [])],
                    "next_cursor": None,
                }
            return 200, {}, {"items": [], "next_cursor": None}

        self._handler(page_fn=page_fn)
        result = self.run_pp(
            ["chains", "list", "--limit", "2", "--cursor", "c1", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[0]["query"], [("limit", "2"), ("cursor", "c1")])
        self.assertEqual(
            json.loads(result.stdout),
            {"items": [chain_payload(1)], "next_cursor": "c2", "extra": True},
        )
        self.assert_no_token(result)

        self.api.requests.clear()
        result = self.run_pp(
            ["chains", "list", "--limit", "1", "--all", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(set(output.keys()), {"items", "next_cursor"})
        self.assertIsNone(output["next_cursor"])
        self.assertEqual([item["id"] for item in output["items"]], [1, 2])
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual(self.api.requests[0]["query"], [("limit", "1")])
        self.assertEqual(self.api.requests[1]["query"], [("limit", "1"), ("cursor", "c2")])
        self.assert_no_token(result)

        result = self.run_pp(
            ["chains", "list", "--country", "JP", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        for extra in (
            ["--limit", "0"],
            ["--limit", "201"],
            ["--limit", "abc"],
            ["--cursor", "c", "--all"],
            ["--cursor", ""],
        ):
            result = self.run_pp(
                ["chains", "list"] + extra + ["--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, (extra, result.stderr))
            self.assertEqual(result.stdout, "")

    def test_chains_get_human_validation_and_404(self):
        self._handler()
        result = self.run_pp(["chains", "get", "1", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/chains/1")
        self.assertEqual(json.loads(result.stdout), chain_payload(1))
        self.assert_no_token(result)

        self.api.requests.clear()
        result = self.run_pp(["chains", "get", "2", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("mode: auto", result.stdout)
        self.assertIn("hops: -", result.stdout)
        self.assertIn("candidate_limit: 8", result.stdout)
        self.assert_no_token(result)

        self.api.requests.clear()
        for bad in ("0", "-1", "abc", "1.5"):
            result = self.run_pp(["chains", "get", bad, "--json"], env_extra=self.api_env())
            self.assertEqual(result.returncode, 2, (bad, result.stderr))
            self.assertEqual(result.stdout, "")
        self.assertEqual(self.api.requests, [])

        result = self.run_pp(["chains", "get", "99", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 5, result.stderr)
        self.assertEqual(result.stdout, "")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err["status"], 404)
        self.assertEqual(err["code"], "not_found")
        self.assert_no_token(result)

    def test_chains_add_request_bodies_and_dry_run(self):
        self._handler()

        def add(extra):
            self.api.requests.clear()
            return self.run_pp(
                ["chains", "add"] + extra + ["--json"], env_extra=self.api_env()
            )

        result = add(
            [
                "--name", "fixed-1",
                "--mode", "fixed",
                "--hops", "nk_a,nk_b",
                "--enabled", "false",
            ]
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.api.requests), 1)
        rec = self.api.requests[0]
        self.assertEqual(
            json.loads(rec["body"]),
            {
                "name": "fixed-1",
                "mode": "fixed",
                "enabled": False,
                "hops": ["nk_a", "nk_b"],
            },
        )
        self.assertEqual(rec["headers"].get("content-type"), "application/json")
        self.assertNotIn("idempotency-key", rec["headers"])
        self.assert_no_token(result)

        result = add(
            [
                "--name", "auto-1",
                "--mode", "auto",
                "--filter-countries", "JP",
                "--filter-countries", "US",
                "--filter-protocols", "vmess",
                "--filter-protocols", "vless",
                "--filter-source-ids", "1",
                "--filter-source-ids", "2",
                "--filter-tags", "edge",
                "--filter-tags", "fast",
                "--min-hops", "1",
                "--max-hops", "3",
                "--candidate-limit", "12",
                "--probe-url", "https://probe.example/204",
            ]
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(self.api.requests[0]["body"])
        self.assertEqual(
            body,
            {
                "name": "auto-1",
                "mode": "auto",
                "filter": {
                    "countries": ["JP", "US"],
                    "protocols": ["vmess", "vless"],
                    "source_ids": [1, 2],
                    "tags": ["edge", "fast"],
                },
                "min_hops": 1,
                "max_hops": 3,
                "candidate_limit": 12,
                "probe_url": "https://probe.example/204",
            },
        )

        result = add(["--name", "auto-defaults", "--mode", "auto"])
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(self.api.requests[0]["body"])
        self.assertEqual(body, {"name": "auto-defaults", "mode": "auto"})

        # --dry-run must validate and print the body without URL/token or requests.
        self.api.requests.clear()
        result = self.run_pp(
            [
                "chains", "add", "--name", "dry", "--mode", "auto",
                "--filter-tags", "edge", "--max-hops", "4", "--dry-run", "--json",
            ],
            env_extra={"PROXY_POOL_CONFIG": os.path.join(self.tmp, "missing.env")},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [])
        out = json.loads(result.stdout)
        self.assertEqual(out["method"], "POST")
        self.assertEqual(out["path"], "/api/v1/chains")
        self.assertEqual(
            out["body"],
            {
                "name": "dry",
                "mode": "auto",
                "filter": {"countries": [], "protocols": [], "source_ids": [], "tags": ["edge"]},
                "max_hops": 4,
            },
        )
        self.assert_no_token(result)

    def test_chains_add_validation_and_http_errors(self):
        self._handler()
        bad_cases = [
            ["--name", "", "--mode", "fixed", "--hops", "nk_a"],
            ["--name", "f", "--mode", "fixed"],
            ["--name", "f", "--mode", "fixed", "--hops", "nk_a,nk_a"],
            ["--name", "f", "--mode", "fixed", "--hops", "a,b,c,d,e"],
            ["--name", "f", "--mode", "fixed", "--hops", "nk_a,"],
            ["--name", "f", "--mode", "fixed", "--hops", "nk_a", "--max-hops", "2"],
            ["--name", "a", "--mode", "auto", "--hops", "nk_a"],
            ["--name", "a", "--mode", "auto", "--min-hops", "0"],
            ["--name", "a", "--mode", "auto", "--min-hops", "3", "--max-hops", "2"],
            ["--name", "a", "--mode", "auto", "--min-hops", "3"],
            ["--name", "a", "--mode", "auto", "--candidate-limit", "1"],
            ["--name", "a", "--mode", "auto", "--candidate-limit", "33"],
            ["--name", "a", "--mode", "auto", "--probe-url", "ftp://example.com/x"],
            ["--name", "a", "--mode", "auto", "--probe-url", "https://"],
            ["--name", "a", "--mode", "auto", "--filter-countries", ""],
            ["--name", "a", "--mode", "auto", "--filter-source-ids", "0"],
            ["--name", "a", "--mode", "bogus"],
        ]
        for extra in bad_cases:
            self.api.requests.clear()
            result = self.run_pp(
                ["chains", "add"] + extra + ["--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, (extra, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertEqual(self.api.requests, [], extra)

        # Auth failure maps to exit 4 and never prints the token.
        self._handler()
        result = self.run_pp(
            ["chains", "list", "--json"],
            env_extra=self.api_env(token="wrong-token"),
        )
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assert_no_token(result)

    def test_chains_probe_wait_and_result_summary(self):
        self._handler()
        self.api.requests.clear()
        result = self.run_pp(
            ["chains", "probe", "1", "--idempotency-key", "chain-probe-1", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        rec = self.api.requests[-1]
        self.assertEqual(rec["method"], "POST")
        self.assertEqual(rec["path"], "/api/v1/chains/1/probe")
        self.assertEqual(rec["headers"].get("idempotency-key"), "chain-probe-1")
        self.assertEqual(json.loads(result.stdout)["kind"], "chain.probe")
        self.assert_no_token(result)

        self.api.requests.clear()
        result = self.run_pp(
            [
                "chains", "probe", "1", "--wait", "--wait-timeout", "5",
                "--poll-interval", "0.01", "--human",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("result.chain_id: 1", result.stdout)
        self.assertIn("result.health.state: healthy", result.stdout)
        self.assertIn("result.candidates: 2", result.stdout)
        self.assertEqual(
            [r["path"] for r in self.api.requests],
            ["/api/v1/chains/1/probe", "/api/v1/operations/op_chain"],
        )
        self.assert_no_token(result)

        for bad in ("0", "-1", "abc"):
            result = self.run_pp(
                ["chains", "probe", bad, "--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, (bad, result.stderr))

    def test_chains_probe_failure_exit_9(self):
        self._handler(probe_state="failed")
        result = self.run_pp(
            [
                "chains", "probe", "1", "--wait", "--wait-timeout", "5",
                "--poll-interval", "0.01", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9, result.stderr)
        self.assertEqual(json.loads(result.stdout)["state"], "failed")
        self.assert_no_token(result)

    def test_chains_candidates_pagination_and_human(self):
        def candidate_page_fn(rec):
            cursor = dict(rec["query"]).get("cursor")
            if cursor is None or cursor == "c1":
                return 200, {}, {
                    "items": [chain_candidate_payload(1, 0)],
                    "next_cursor": "c2",
                }
            if cursor == "c2":
                return 200, {}, {
                    "items": [chain_candidate_payload(1, 1, ["nk_a", "nk_b"])],
                    "next_cursor": None,
                }
            return 200, {}, {"items": [], "next_cursor": None}

        self._handler(candidate_page_fn=candidate_page_fn)
        result = self.run_pp(
            ["chains", "candidates", "1", "--limit", "1", "--cursor", "c1", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            self.api.requests[-1]["path"], "/api/v1/chains/1/candidates"
        )
        self.assertEqual(
            self.api.requests[-1]["query"], [("limit", "1"), ("cursor", "c1")]
        )
        self.assertEqual(json.loads(result.stdout)["next_cursor"], "c2")
        self.assert_no_token(result)

        self.api.requests.clear()
        result = self.run_pp(
            ["chains", "candidates", "1", "--limit", "1", "--all", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual([item["slot"] for item in output["items"]], [0, 1])
        self.assertIsNone(output["next_cursor"])

        result = self.run_pp(
            ["chains", "candidates", "1", "--human"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("SLOT", result.stdout)
        self.assertIn("HOPS", result.stdout)
        self.assertIn("nk_a", result.stdout)
        self.assert_no_token(result)

        result = self.run_pp(
            ["chains", "candidates", "99", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 5, result.stderr)
        self.assert_no_token(result)
        result = self.run_pp(
            ["chains", "candidates", "0", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 2)


# ---------------------------------------------------------------------------
# ports


class PortsTests(ServerTestCase):
    def _entries_handler(self, page_fn=None):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entries":
                if page_fn:
                    return page_fn(rec)
                return 200, {}, {"items": [entry_payload(1)], "next_cursor": None}
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entries/1":
                return 200, {}, entry_payload(1)
            return 404, {}, problem(404, "not_found", "Not Found", "entry not found")

        self.api.handler = handler

    def test_ports_list_only_limit_cursor_and_all(self):
        def page_fn(rec):
            cursor = dict(rec["query"]).get("cursor")
            if cursor is None or cursor == "c1":
                return 200, {}, {
                    "items": [entry_payload(1)],
                    "next_cursor": "c2",
                    "extra": True,
                }
            if cursor == "c2":
                return 200, {}, {"items": [entry_payload(2)], "next_cursor": None}
            return 200, {}, {"items": [], "next_cursor": None}

        self._entries_handler(page_fn)
        result = self.run_pp(
            ["ports", "list", "--limit", "2", "--cursor", "c1", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            self.api.requests[0]["query"], [("limit", "2"), ("cursor", "c1")]
        )
        self.assertEqual(
            json.loads(result.stdout),
            {"items": [entry_payload(1)], "next_cursor": "c2", "extra": True},
        )

        self.api.requests.clear()
        result = self.run_pp(
            ["ports", "list", "--limit", "1", "--all", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(set(output.keys()), {"items", "next_cursor"})
        self.assertIsNone(output["next_cursor"])
        self.assertEqual([item["id"] for item in output["items"]], [1, 2])
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual(self.api.requests[0]["query"], [("limit", "1")])
        self.assertEqual(self.api.requests[1]["query"], [("limit", "1"), ("cursor", "c2")])
        self.assert_no_token(result)

        # The entries API has no filter parameters; reject made-up filters.
        result = self.run_pp(
            ["ports", "list", "--country", "JP", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")

        for extra in (
            ["--limit", "0"],
            ["--limit", "201"],
            ["--limit", "abc"],
            ["--cursor", "c", "--all"],
            ["--cursor", ""],
        ):
            result = self.run_pp(
                ["ports", "list"] + extra + ["--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, (extra, result.stderr))
            self.assertEqual(result.stdout, "")

    def test_ports_get_validation_and_404(self):
        self._entries_handler()
        result = self.run_pp(["ports", "get", "1", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/entries/1")
        self.assertEqual(json.loads(result.stdout), entry_payload(1))
        self.assert_no_token(result)

        self.api.requests.clear()
        for bad in ("0", "-1", "abc", "1.5"):
            result = self.run_pp(["ports", "get", bad, "--json"], env_extra=self.api_env())
            self.assertEqual(result.returncode, 2, (bad, result.stderr))
            self.assertEqual(result.stdout, "")
        self.assertEqual(self.api.requests, [])

        result = self.run_pp(["ports", "get", "2", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 5, result.stderr)
        self.assertEqual(result.stdout, "")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err["status"], 404)
        self.assertEqual(err["code"], "not_found")
        self.assertLessEqual(set(err.keys()), {"status", "code", "title", "detail", "revision"})
        self.assert_no_token(result)

    def _posts_handler(self, response_factory=None):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "POST" and rec["path"] == "/api/v1/entries":
                if response_factory:
                    return response_factory(rec)
                return 201, {}, entry_payload(7)
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_ports_add_request_bodies(self):
        self._posts_handler()

        def add(extra):
            self.api.requests.clear()
            result = self.run_pp(
                ["ports", "add"] + extra + ["--json"], env_extra=self.api_env()
            )
            return result

        result = add(["--name", "n", "--port", "8080", "--mode", "random"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.api.requests), 1)
        rec = self.api.requests[0]
        self.assertEqual(json.loads(rec["body"]), {"name": "n", "port": 8080, "mode": "random"})
        self.assertEqual(rec["headers"].get("content-type"), "application/json")
        self.assertNotIn("idempotency-key", rec["headers"])
        self.assertEqual(json.loads(result.stdout), entry_payload(7))
        self.assert_no_token(result)

        result = add(
            [
                "--name", "my-port",
                "--port", "24000",
                "--mode", "chain",
                "--listen-host", "0.0.0.0",
                "--enabled", "false",
                "--strategy", "least_conn",
                "--chain-id", "3",
                "--country", "JP",
                "--country", "US",
                "--protocol", "vmess",
                "--protocol", "vless",
                "--source-id", "1",
                "--source-id", "2",
                "--tag", "a",
                "--tag", "b",
            ]
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(self.api.requests[0]["body"])
        self.assertEqual(
            body,
            {
                "name": "my-port",
                "listen_host": "0.0.0.0",
                "port": 24000,
                "enabled": False,
                "mode": "chain",
                "strategy": "least_conn",
                "filter": {
                    "countries": ["JP", "US"],
                    "protocols": ["vmess", "vless"],
                    "source_ids": [1, 2],
                    "tags": ["a", "b"],
                },
                "chain_id": 3,
            },
        )
        self.assertNotIn("warning", result.stderr)

        result = add(["--name", "p", "--port", "24001", "--mode", "random", "--tag", "foo"])
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(self.api.requests[0]["body"])
        self.assertEqual(
            body["filter"],
            {"countries": [], "protocols": [], "source_ids": [], "tags": ["foo"]},
        )
        self.assertEqual(set(body.keys()), {"name", "port", "mode", "filter"})

        result = add(
            ["--name", "p", "--port", "24002", "--mode", "random", "--enabled=false"]
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(self.api.requests[0]["body"])
        self.assertIs(body["enabled"], False)
        self.assertNotIn("filter", body)
        self.assertNotIn("listen_host", body)
        self.assertNotIn("strategy", body)
        self.assertNotIn("chain_id", body)

        result = add(
            ["--name", "p", "--port", "24003", "--mode", "random", "--country", "JP,US"]
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        body = json.loads(self.api.requests[0]["body"])
        self.assertEqual(body["filter"]["countries"], ["JP,US"])

        # mode=chain without chain_id only warns; the server decides.
        self.api.requests.clear()
        result = self.run_pp(
            [
                "ports", "add", "--name", "c", "--port", "24004", "--mode", "chain",
                "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("warning", result.stderr)
        self.assertIn("chain-id", result.stderr)
        self.assertEqual(len(self.api.requests), 1)
        self.assertNotIn("chain_id", json.loads(self.api.requests[0]["body"]))

    def test_ports_add_dry_run(self):
        self._posts_handler()
        no_config = {"PROXY_POOL_CONFIG": os.path.join(self.tmp, "missing.env")}
        result = self.run_pp(
            [
                "ports", "add", "--name", "dry", "--port", "24000", "--mode", "chain",
                "--chain-id", "3", "--enabled", "false", "--tag", "foo", "--dry-run",
                "--json",
            ],
            env_extra=no_config,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [], "dry-run must not send requests")
        out = json.loads(result.stdout)
        self.assertEqual(out["method"], "POST")
        self.assertEqual(out["path"], "/api/v1/entries")
        self.assertEqual(
            out["body"],
            {
                "name": "dry",
                "port": 24000,
                "enabled": False,
                "mode": "chain",
                "filter": {
                    "countries": [],
                    "protocols": [],
                    "source_ids": [],
                    "tags": ["foo"],
                },
                "chain_id": 3,
            },
        )
        self.assert_no_token(result)

        result = self.run_pp(
            [
                "ports", "add", "--name", "dry", "--port", "24000", "--mode", "random",
                "--dry-run", "--human",
            ]
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("method: POST", result.stdout)
        self.assertIn("path: /api/v1/entries", result.stdout)
        self.assertIn('"name": "dry"', result.stdout)
        self.assertEqual(self.api.requests, [])

        # Dry-run skips config/token/URL; env URL still must not be contacted.
        result = self.run_pp(
            [
                "ports", "add", "--name", "dry", "--port", "24000", "--mode", "random",
                "--dry-run", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [])

        # Validation still applies.
        result = self.run_pp(
            [
                "ports", "add", "--name", "dry", "--port", "70000", "--mode", "random",
                "--dry-run", "--json",
            ]
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")

        # mode=chain without chain_id warns but dry-run still succeeds.
        result = self.run_pp(
            [
                "ports", "add", "--name", "dry", "--port", "24000", "--mode", "chain",
                "--dry-run", "--json",
            ]
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("warning", result.stderr)

    def test_ports_add_no_retry_on_500(self):
        self._posts_handler(
            lambda rec: (
                500,
                {},
                problem(500, "internal", "Internal", "boom", extra={"trace_id": "trace-secret-xyz"}),
            )
        )
        result = self.run_pp(
            ["ports", "add", "--name", "n", "--port", "8080", "--mode", "random", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 8, result.stderr)
        self.assertEqual(len(self.api.requests), 1, "ports add must not retry")
        self.assertEqual(result.stdout, "")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err["status"], 500)
        self.assertEqual(err["code"], "internal")
        self.assertNotIn("trace-secret-xyz", result.stderr)
        self.assert_no_token(result)

    def test_ports_add_invalid_arguments(self):
        self._posts_handler()
        cases = [
            ["--port", "80", "--mode", "random"],
            ["--name", "n", "--mode", "random"],
            ["--name", "n", "--port", "80"],
            ["--name", "n", "--port", "0", "--mode", "random"],
            ["--name", "n", "--port", "65536", "--mode", "random"],
            ["--name", "n", "--port", "abc", "--mode", "random"],
            ["--name", "n", "--port", "80", "--mode", "bogus"],
            ["--name", "n", "--port", "80", "--mode", "random", "--strategy", "bogus"],
            ["--name", "n", "--port", "80", "--mode", "random", "--enabled", "maybe"],
            ["--name", "n", "--port", "80", "--mode", "random", "--chain-id", "0"],
            ["--name", "n", "--port", "80", "--mode", "random", "--chain-id", "abc"],
            ["--name", "", "--port", "80", "--mode", "random"],
            ["--name", "n", "--port", "80", "--mode", "random", "--listen-host", ""],
            ["--name", "n", "--port", "80", "--mode", "random", "--country", ""],
            ["--name", "n", "--port", "80", "--mode", "random", "--tag", ""],
            ["--name", "n", "--port", "80", "--mode", "random", "--protocol", ""],
            ["--name", "n", "--port", "80", "--mode", "random", "--source-id", "0"],
        ]
        for extra in cases:
            result = self.run_pp(
                ["ports", "add"] + extra + ["--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, (extra, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertIn("usage_error", result.stderr)
        self.assertEqual(self.api.requests, [])

    def _entry_probe_handler(self, op_id="op_entry_1", poll_sequence=None):
        self.poll_sequence = poll_sequence or []
        self.poll_count = 0

        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "POST" and rec["path"] == "/api/v1/entries/5/probe":
                self.poll_count = 0
                return 202, {"Location": "/api/v1/operations/" + op_id}, operation_payload(
                    op_id=op_id, kind="entry.probe", state="queued"
                )
            if rec["method"] == "GET" and rec["path"] == "/api/v1/operations/" + op_id:
                self.poll_count += 1
                idx = min(self.poll_count - 1, len(self.poll_sequence) - 1)
                return 200, {}, self.poll_sequence[idx]
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_ports_probe_wait_success_with_result_ok_false(self):
        running = operation_payload(op_id="op_entry_1", kind="entry.probe", state="running")
        final = operation_payload(
            op_id="op_entry_1",
            kind="entry.probe",
            state="succeeded",
            done=1,
            result={
                "entry_id": 5,
                "ok": False,
                "latency_ms": 7,
                "error": "target unreachable",
                "at": "2024-01-01T00:00:00Z",
            },
        )
        self._entry_probe_handler(poll_sequence=[running, final])

        result = self.run_pp(
            [
                "ports", "probe", "5", "--idempotency-key", "entry-key",
                "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(self.api.requests[0]["method"], "POST")
        self.assertEqual(
            self.api.requests[0]["headers"].get("idempotency-key"), "entry-key"
        )
        self.assertEqual(json.loads(result.stdout)["id"], "op_entry_1")
        self.assert_no_token(result)

        self.api.requests.clear()
        result = self.run_pp(
            [
                "ports", "probe", "5", "--idempotency-key", "wait-entry",
                "--wait", "--wait-timeout", "5", "--poll-interval", "0.01", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(output, final)
        self.assertIs(output["result"]["ok"], False)
        posts = [r for r in self.api.requests if r["method"] == "POST"]
        polls = [r for r in self.api.requests if r["method"] == "GET"]
        self.assertEqual(len(posts), 1)
        self.assertGreaterEqual(len(polls), 2)
        for poll in polls:
            self.assertNotIn("idempotency-key", poll["headers"])
        self.assert_no_token(result)

        self.api.requests.clear()
        result = self.run_pp(
            [
                "ports", "probe", "5", "--wait", "--wait-timeout", "5",
                "--poll-interval", "0.01", "--human",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertIn("state: succeeded", result.stdout)
        self.assertIn("result.entry_id: 5", result.stdout)
        self.assertIn("result.ok: false", result.stdout)
        self.assertIn("result.latency_ms: 7", result.stdout)
        self.assertIn("result.error: target unreachable", result.stdout)
        self.assertNotIn("result.health", result.stdout)

    def test_ports_probe_failure_cancel_timeout(self):
        for state, err_code in (("failed", "operation_failed"), ("canceled", "operation_canceled")):
            op = operation_payload(
                op_id="op_e_" + state,
                kind="entry.probe",
                state=state,
                error={"code": "operation_failed", "detail": "entry probe failed"},
            )
            self._entry_probe_handler(op_id="op_e_" + state, poll_sequence=[op])
            result = self.run_pp(
                [
                    "ports", "probe", "5", "--wait", "--wait-timeout", "5",
                    "--poll-interval", "0.01", "--json",
                ],
                env_extra=self.api_env(),
            )
            self.assertEqual(result.returncode, 9, (state, result.stderr))
            self.assertEqual(json.loads(result.stdout)["state"], state)
            err = self.stderr_json(result)["error"]
            self.assertEqual(err["code"], err_code)
            self.assertIn("op_e_" + state, err["detail"])

        op = operation_payload(op_id="op_e_slow", kind="entry.probe", state="running")
        self._entry_probe_handler(op_id="op_e_slow", poll_sequence=[op])
        result = self.run_pp(
            [
                "ports", "probe", "5", "--wait", "--wait-timeout", "0.05",
                "--poll-interval", "0.01", "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9, result.stderr)
        self.assertEqual(json.loads(result.stdout)["state"], "running")
        self.assertEqual(self.stderr_json(result)["error"]["code"], "operation_timeout")

        result = self.run_pp(
            [
                "ports", "probe", "5", "--wait", "--wait-timeout", "0.03",
                "--poll-interval", "0.01", "--human",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 9)
        self.assertEqual(result.stdout, "")
        self.assertIn("op_e_slow", result.stderr)

    def test_ports_probe_invalid_arguments(self):
        self._entry_probe_handler(poll_sequence=[operation_payload()])
        cases = [
            ["ports", "probe", "0", "--json"],
            ["ports", "probe", "abc", "--json"],
            ["ports", "probe", "5", "--idempotency-key", "", "--json"],
            ["ports", "probe", "5", "--idempotency-key", "   ", "--json"],
            ["ports", "probe", "5", "--poll-interval", "0", "--json"],
            ["ports", "probe", "5", "--wait-timeout", "0", "--json"],
        ]
        for args in cases:
            result = self.run_pp(args, env_extra=self.api_env())
            self.assertEqual(result.returncode, 2, (args, result.stderr))
            self.assertEqual(result.stdout, "")
        self.assertEqual(self.api.requests, [])

    def test_operations_get_and_human_summary(self):
        final = operation_payload(
            op_id="op_1",
            kind="node.probe",
            state="succeeded",
            done=1,
            result={
                "node_key": "KEY",
                "health": {"state": "healthy", "latency_ms": 37, "last_error": ""},
            },
        )

        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"].startswith("/api/v1/operations/"):
                return 200, {}, final
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler
        result = self.run_pp(["operations", "get", "op_1", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/operations/op_1")
        self.assertEqual(json.loads(result.stdout), final)

        result = self.run_pp(["operations", "get", "op_1", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("id: op_1", result.stdout)
        self.assertIn("kind: node.probe", result.stdout)
        self.assertIn("state: succeeded", result.stdout)
        self.assertIn("result.node_key: KEY", result.stdout)
        self.assertIn("result.health.state: healthy", result.stdout)
        self.assertIn("result.health.latency_ms: 37", result.stdout)

        weird = "op/1 x"
        result = self.run_pp(["operations", "get", weird, "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            self.api.requests[-1]["raw_path"],
            "/api/v1/operations/" + urllib.parse.quote(weird, safe=""),
        )

        result = self.run_pp(["operations", "get", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 2)


# ---------------------------------------------------------------------------
# HTTP errors and network behavior


class PortsCandidatesTests(ServerTestCase):
    def _handler(self, payload=None, status=200, fail=None):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if fail is not None:
                return fail
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entries/1/candidates":
                if payload is not None:
                    return status, {}, payload
                return 200, {}, entry_candidates_payload(
                    items=[
                        candidate_row("nk_a", "A", "JP", 120),
                        candidate_row("nk_b", "B", "HK", 430),
                    ],
                    missing=["nk_c"],
                )
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_candidates_json_passthrough(self):
        self._handler()
        result = self.run_pp(
            ["ports", "candidates", "1", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            self.api.requests[-1]["path"], "/api/v1/entries/1/candidates"
        )
        self.assertEqual(
            json.loads(result.stdout),
            entry_candidates_payload(
                items=[
                    candidate_row("nk_a", "A", "JP", 120),
                    candidate_row("nk_b", "B", "HK", 430),
                ],
                missing=["nk_c"],
            ),
        )
        self.assert_no_token(result)

    def test_candidates_human_summary_and_shortcut(self):
        self._handler()
        link = os.path.join(self.tmp, "pp-port-candidates")
        os.symlink(PP, link)
        result = self.run_pp(
            ["1", "--human"], env_extra=self.api_env(), executable=link
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("candidates: 2", result.stdout)
        self.assertIn("missing_outbound: 1", result.stdout)
        self.assertIn("nk_a", result.stdout)
        self.assertIn("nk_c", result.stdout)

    def test_candidates_empty_specify_entry(self):
        self._handler(
            payload=entry_candidates_payload(mode="specify", engine_checked=False)
        )
        result = self.run_pp(
            ["ports", "candidates", "1", "--human"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("candidates: 0", result.stdout)
        self.assertIn("no candidates", result.stdout)
        self.assertIn("engine_checked: false", result.stdout)

    def test_candidates_errors(self):
        self._handler(
            fail=(404, {}, problem(404, "not_found", "Not Found", "entry not found"))
        )
        result = self.run_pp(
            ["ports", "candidates", "9", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 5, result.stderr)
        self.assertEqual(result.stdout, "")

        for bad in ("0", "-1", "abc"):
            result = self.run_pp(
                ["ports", "candidates", bad, "--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, (bad, result.stderr))
            self.assertEqual(result.stdout, "")

    def test_ports_add_sends_category_and_latency_gate(self):
        self._handler()
        result = self.run_pp(
            [
                "ports",
                "add",
                "--name",
                "low-latency",
                "--port",
                "24002",
                "--mode",
                "random",
                "--strategy",
                "least_conn",
                "--category-id",
                "1",
                "--max-latency-ms",
                "500",
                "--dry-run",
                "--json",
            ],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [], "dry-run must not hit the API")
        body = json.loads(result.stdout)["body"]
        self.assertEqual(body["category_id"], 1)
        self.assertEqual(
            body["filter"],
            {
                "countries": [],
                "protocols": [],
                "source_ids": [],
                "tags": [],
                "max_latency_ms": 500,
            },
        )

        for flag, value in (
            ("--max-latency-ms", "0"),
            ("--max-latency-ms", "600001"),
            ("--category-id", "0"),
        ):
            result = self.run_pp(
                [
                    "ports",
                    "add",
                    "--name",
                    "x",
                    "--port",
                    "24002",
                    "--mode",
                    "random",
                    flag,
                    value,
                    "--dry-run",
                    "--json",
                ],
                env_extra=self.api_env(),
            )
            self.assertEqual(result.returncode, 2, (flag, value, result.stderr))


class CategoriesTests(ServerTestCase):
    def _handler(self, list_payload=None, on_write=None):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entry-categories":
                if callable(list_payload):
                    return list_payload(rec)
                payload = (
                    list_payload
                    if list_payload is not None
                    else {
                        "items": [
                            category_payload(1, "低延迟", True, 0, "1"),
                            category_payload(2, "日本线", False, 1, "7"),
                        ],
                        "next_cursor": None,
                    }
                )
                return 200, {}, payload
            if on_write is not None:
                return on_write(rec)
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_list_pagination_and_human(self):
        def page_fn(rec):
            cursor = dict(rec["query"]).get("cursor")
            if cursor is None:
                return 200, {}, {
                    "items": [category_payload(1, "低延迟", True, 0, "1")],
                    "next_cursor": "c2",
                }
            return 200, {}, {
                "items": [category_payload(2, "日本线", False, 1, "7")],
                "next_cursor": None,
            }

        self._handler(list_payload=page_fn)
        result = self.run_pp(
            ["categories", "list", "--limit", "1", "--all", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            [r["query"] for r in self.api.requests],
            [[("limit", "1")], [("limit", "1"), ("cursor", "c2")]],
        )
        names = [item["name"] for item in json.loads(result.stdout)["items"]]
        self.assertEqual(names, ["低延迟", "日本线"])

        self.api.requests.clear()
        link = os.path.join(self.tmp, "pp-categories")
        os.symlink(PP, link)
        result = self.run_pp(["--human"], env_extra=self.api_env(), executable=link)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("低延迟", result.stdout)
        self.assertIn("SYSTEM", result.stdout)

    def test_add_dry_run_then_create(self):
        def on_write(rec):
            self.assertEqual(rec["method"], "POST")
            self.assertEqual(rec["path"], "/api/v1/entry-categories")
            return 201, {}, category_payload(3, "日本线", False, 2, "1")

        self._handler(on_write=on_write)
        result = self.run_pp(
            ["categories", "add", "--name", "日本线", "--dry-run", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [])
        self.assertEqual(
            json.loads(result.stdout),
            {
                "method": "POST",
                "path": "/api/v1/entry-categories",
                "body": {"name": "日本线"},
            },
        )

        result = self.run_pp(
            ["categories", "add", "--name", "日本线", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["id"], 3)
        self.assertEqual(
            json.loads(self.api.requests[-1]["body"]), {"name": "日本线"}
        )

        for args in (["--name", ""], ["--name", "  "]):
            result = self.run_pp(
                ["categories", "add"] + args + ["--json"], env_extra=self.api_env()
            )
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertEqual(result.stdout, "")

    def test_add_conflict_maps_to_exit_6(self):
        self._handler(
            on_write=lambda rec: (
                409,
                {},
                problem(409, "conflict", "Conflict", "category name already exists"),
            )
        )
        result = self.run_pp(
            ["categories", "add", "--name", "低延迟", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 6, result.stderr)
        payload = self.stderr_json(result)
        self.assertEqual(payload["error"]["code"], "conflict")

    def test_rename_reads_revision_and_sends_if_match(self):
        def on_write(rec):
            self.assertEqual(rec["method"], "PATCH")
            self.assertEqual(rec["path"], "/api/v1/entry-categories/2")
            self.assertEqual(rec["headers"].get("if-match"), '"7"')
            self.assertEqual(json.loads(rec["body"]), {"name": "JP"})
            return 200, {}, category_payload(2, "JP", False, 1, "8")

        self._handler(on_write=on_write)
        result = self.run_pp(
            ["categories", "rename", "2", "--name", "JP", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["revision"], "8")
        self.assertEqual([r["method"] for r in self.api.requests], ["GET", "PATCH"])

        self.api.requests.clear()
        result = self.run_pp(
            ["categories", "rename", "2", "--name", "JP", "--dry-run", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([r["method"] for r in self.api.requests], ["GET"])
        dry = json.loads(result.stdout)
        self.assertEqual(dry["method"], "PATCH")
        self.assertEqual(dry["path"], "/api/v1/entry-categories/2")
        self.assertEqual(dry["headers"], {"If-Match": '"7"'})

    def test_rename_unknown_id_and_missing_name(self):
        self._handler()
        result = self.run_pp(
            ["categories", "rename", "9", "--name", "x", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 5, result.stderr)
        self.assertEqual([r["method"] for r in self.api.requests], ["GET"])

        self.api.requests.clear()
        result = self.run_pp(
            ["categories", "rename", "2", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(self.api.requests, [])

    def test_delete_guards_then_delete(self):
        def on_write(rec):
            self.assertEqual(rec["method"], "DELETE")
            return 204, {}, None

        self._handler(on_write=on_write)
        # System category: refused locally, no DELETE at all.
        result = self.run_pp(
            ["categories", "delete", "1", "--yes", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 6, result.stderr)
        self.assertEqual(self.stderr_json(result)["error"]["code"], "conflict")
        self.assertEqual([r["method"] for r in self.api.requests], ["GET"])

        # Without --yes: refused before any DELETE.
        self.api.requests.clear()
        result = self.run_pp(
            ["categories", "delete", "2", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual([r["method"] for r in self.api.requests], ["GET"])

        # With --yes: DELETE goes out and the CLI reports it.
        self.api.requests.clear()
        result = self.run_pp(
            ["categories", "delete", "2", "--yes", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([r["method"] for r in self.api.requests], ["GET", "DELETE"])
        self.assertEqual(json.loads(result.stdout), {"deleted": 2, "status": 204})
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/entry-categories/2")

    def test_delete_unknown_and_dry_run(self):
        self._handler()
        result = self.run_pp(
            ["categories", "delete", "9", "--yes", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 5, result.stderr)

        self.api.requests.clear()
        result = self.run_pp(
            ["categories", "delete", "2", "--dry-run", "--json"],
            env_extra=self.api_env(),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([r["method"] for r in self.api.requests], ["GET"])
        self.assertEqual(
            json.loads(result.stdout),
            {
                "method": "DELETE",
                "path": "/api/v1/entry-categories/2",
                "body": None,
            },
        )


class HttpErrorTests(ServerTestCase):
    def test_status_code_mapping_and_error_shape(self):
        cases = [
            (401, 4, "unauthenticated"),
            (403, 7, "forbidden"),
            (404, 5, "not_found"),
            (409, 6, "conflict"),
            (412, 6, "precondition_failed"),
            (400, 7, "validation_failed"),
            (422, 7, "conversion_empty"),
            (429, 7, "forbidden"),
            (500, 8, "internal"),
            (503, 8, "internal"),
        ]
        for status, expected_exit, code in cases:
            revision = "rev-current" if status in (409, 412) else None

            def handler(rec, status=status, code=code, revision=revision):
                return status, {}, problem(
                    status, code, "Title %d" % status, "detail for %d" % status,
                    revision=revision,
                )

            self.api.handler = handler
            result = self.run_pp(["status", "--json"], env_extra=self.api_env())
            self.assertEqual(result.returncode, expected_exit, (status, result.stderr))
            self.assertEqual(result.stdout, "")
            obj = self.stderr_json(result)
            self.assertEqual(set(obj.keys()), {"error"})
            err = obj["error"]
            self.assertEqual(err["status"], status)
            self.assertEqual(err["code"], code)
            self.assertEqual(err["title"], "Title %d" % status)
            self.assertEqual(err["detail"], "detail for %d" % status)
            if revision is not None:
                self.assertEqual(err.get("revision"), revision)
            else:
                self.assertNotIn("revision", err)
            self.assertLessEqual(
                set(err.keys()), {"status", "code", "title", "detail", "revision"}
            )
            for secret in ("trace-secret-xyz", "secretfield", "secretmsg", "/secret-instance"):
                self.assertNotIn(secret, result.stderr)
            self.assert_no_token(result)

        # Human-mode errors.
        self.api.handler = lambda rec: (
            401,
            {},
            problem(401, "unauthenticated", "Unauthorized", "bad token"),
        )
        result = self.run_pp(["status", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 4)
        self.assertEqual(result.stdout, "")
        self.assertIn("error: 401", result.stderr)
        self.assertIn("unauthenticated", result.stderr)
        self.assertNotIn("trace-secret-xyz", result.stderr)
        self.assert_no_token(result)

        self.api.handler = lambda rec: (
            412,
            {},
            problem(412, "precondition_failed", "Precondition Failed", "stale", revision="rev-xyz"),
        )
        result = self.run_pp(["status", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 6)
        self.assertEqual(result.stdout, "")
        self.assertIn("revision: rev-xyz", result.stderr)

    def test_error_truncation_and_non_json_body(self):
        long_detail = "x" * 2000
        long_title = "t" * 500
        self.api.handler = lambda rec: (
            400,
            {},
            problem(400, "validation_failed", long_title, long_detail),
        )
        result = self.run_pp(["status", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 7)
        err = self.stderr_json(result)["error"]
        self.assertLessEqual(len(err["detail"]), 503)
        self.assertTrue(err["detail"].endswith("..."))
        self.assertLessEqual(len(err["title"]), 203)

        # Non-JSON error body: show only the status, never the raw body.
        self.api.handler = lambda rec: (
            500,
            {"Content-Type": "text/html"},
            b"<html>trace-secret-xyz raw body</html>",
        )
        result = self.run_pp(["status", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 8)
        self.assertEqual(result.stdout, "")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err, {"status": 500})
        self.assertNotIn("trace-secret-xyz", result.stderr)

    def test_redirects_not_followed(self):
        for code in (301, 302, 303, 307, 308):
            def handler(rec, code=code):
                if rec["path"] == "/api/v1/redirect-target":
                    return 200, {}, status_payload()
                return code, {"Location": "/api/v1/redirect-target"}, b"{}"

            self.api.handler = handler
            self.api.requests.clear()
            result = self.run_pp(["status", "--json"], env_extra=self.api_env())
            self.assertEqual(result.returncode, 8, (code, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertEqual(len(self.api.requests), 1, "redirect must not be followed")
            self.assertNotEqual(self.api.requests[0]["path"], "/api/v1/redirect-target")
            err = self.stderr_json(result)["error"]
            self.assertEqual(err["code"], "protocol_error")
            self.assertNotIn("redirect-target", result.stderr)
            self.assert_no_token(result)

    def test_invalid_json_and_network_failure(self):
        self.api.handler = lambda rec: (200, {"Content-Type": "application/json"}, b"{not-json")
        result = self.run_pp(["status", "--json"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 8, result.stderr)
        self.assertEqual(result.stdout, "")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err["code"], "protocol_error")
        self.assertNotIn("{not-json", result.stderr)

        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        closed_port = sock.getsockname()[1]
        sock.close()
        result = self.run_pp(
            ["status", "--json"],
            env_extra={
                "PROXY_POOL_URL": "http://127.0.0.1:%d" % closed_port,
                "PROXY_POOL_TOKEN": self.token,
            },
        )
        self.assertEqual(result.returncode, 8, result.stderr)
        self.assertEqual(result.stdout, "")
        err = self.stderr_json(result)["error"]
        self.assertEqual(err["code"], "network_error")
        self.assert_no_token(result)


# ---------------------------------------------------------------------------
# output modes


class OutputTests(ServerTestCase):
    def _routes(self):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/status":
                return 200, {}, status_payload()
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes":
                return 200, {}, {"items": [node_payload()], "next_cursor": None}
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entries":
                return 200, {}, {"items": [entry_payload(1)], "next_cursor": None}
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entries/1":
                return 200, {}, entry_payload(1)
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def test_global_options_anywhere_and_auto_mode(self):
        self._routes()

        # Auto mode with piped stdout defaults to JSON.
        result = self.run_pp(["status"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["version"], "test-version")
        self.assertEqual(result.stderr, "")

        for args in (
            ["--json", "nodes", "list", "--limit", "1"],
            ["nodes", "list", "--limit", "1", "--json"],
            ["nodes", "--json", "list", "--limit", "1"],
            ["nodes", "list", "--limit", "1", "--url", self.base_url + "/", "--json"],
            ["nodes", "list", "--limit", "1", "--json", "--timeout", "5"],
        ):
            result = self.run_pp(args, env_extra=self.api_env())
            self.assertEqual(result.returncode, 0, (args, result.stderr))
            self.assertEqual(json.loads(result.stdout)["items"][0]["key"], "nk_test")
            self.assertEqual(result.stderr, "")

        for args in (["--human", "status"], ["status", "--human"]):
            result = self.run_pp(args, env_extra=self.api_env())
            self.assertEqual(result.returncode, 0, (args, result.stderr))
            self.assertIn("ok: true", result.stdout)
            self.assertIn("engine.state: ready", result.stdout)
            self.assertIn("health.healthy: 2", result.stdout)
            self.assertEqual(result.stderr, "")

        bad_cases = [
            ["--json", "--human", "status"],
            ["--timeout", "0", "status"],
            ["--timeout", "abc", "status"],
            ["--url"],
            ["--timeout"],
            ["status", "--url"],
        ]
        self.api.requests.clear()
        for args in bad_cases:
            result = self.run_pp(args, env_extra=self.api_env())
            self.assertEqual(result.returncode, 2, (args, result.stderr))
            self.assertEqual(result.stdout, "")
            self.assertIn("usage_error", result.stderr)
        self.assertEqual(self.api.requests, [])

    def test_auto_mode_uses_human_on_tty(self):
        self._routes()
        env = self.clean_env()
        env.update(self.api_env())
        master, slave = pty.openpty()
        proc = subprocess.Popen(
            [PP, "status"],
            stdin=subprocess.DEVNULL,
            stdout=slave,
            stderr=subprocess.PIPE,
            env=env,
            cwd=self.tmp,
            close_fds=True,
        )
        os.close(slave)
        chunks = []
        try:
            while True:
                try:
                    data = os.read(master, 4096)
                except OSError:
                    break
                if not data:
                    break
                chunks.append(data)
        finally:
            os.close(master)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            self.fail("pp status on a PTY did not finish")
        out = b"".join(chunks).decode("utf-8", "replace")
        err = proc.stderr.read().decode("utf-8", "replace")
        proc.stderr.close()
        self.assertEqual(proc.returncode, 0, err)
        self.assertIn("ok: true", out)
        self.assertIn("engine.state: ready", out)
        self.assertEqual(err, "")

    def test_human_control_character_escaping_and_json_passthrough(self):
        evil_name = "evil\x1b[31mred\nnext\tcol\u202eBIDI"
        evil_country = "JP\x07"

        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes":
                return 200, {}, {
                    "items": [
                        node_payload(key="nk_evil", name=evil_name, country=evil_country)
                    ],
                    "next_cursor": None,
                }
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes/nk_evil":
                return 200, {}, node_payload(key="nk_evil", name=evil_name, country=evil_country)
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler
        result = self.run_pp(
            ["nodes", "list", "--limit", "1", "--human"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertNotIn("\x1b", result.stdout)
        self.assertNotIn("\x07", result.stdout)
        self.assertNotIn("\u202e", result.stdout)
        self.assertIn("\\x1b", result.stdout)
        self.assertIn("\\n", result.stdout)
        self.assertIn("\\t", result.stdout)
        self.assertIn("\\u202e", result.stdout)
        self.assertIn("nk_evil", result.stdout)

        result = self.run_pp(
            ["nodes", "list", "--limit", "1", "--json"], env_extra=self.api_env()
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertNotIn("\x1b", result.stdout)
        data = json.loads(result.stdout)
        self.assertEqual(data["items"][0]["name"], evil_name)
        self.assertEqual(data["items"][0]["country"], evil_country)

        result = self.run_pp(["nodes", "get", "nk_evil", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("\x1b", result.stdout)
        self.assertIn("\\x1b", result.stdout)
        self.assertEqual(result.stderr, "")

    def test_human_ports_list_and_detail(self):
        self._routes()
        result = self.run_pp(["ports", "list", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        for header in ("ID", "NAME", "LISTEN_HOST", "PORT", "MODE", "STRATEGY", "ENABLED", "LISTENER"):
            self.assertIn(header, result.stdout)
        self.assertIn("p1", result.stdout)
        self.assertIn("running", result.stdout)

        result = self.run_pp(["ports", "get", "1", "--human"], env_extra=self.api_env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertIn("id: 1", result.stdout)
        self.assertIn("listen_host: 127.0.0.1", result.stdout)
        self.assertIn("port: 23001", result.stdout)
        self.assertIn("listener.state: running", result.stdout)
        self.assertIn("filter.countries: []", result.stdout)


# ---------------------------------------------------------------------------
# shortcuts and installer


class ShortcutTests(ServerTestCase):
    def _routes(self):
        def handler(rec):
            if not auth_ok(rec, self.token):
                return 401, {}, problem(401, "unauthenticated", "Unauthorized", "bad token")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/status":
                return 200, {}, status_payload()
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes":
                return 200, {}, {"items": [node_payload()], "next_cursor": None}
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes/KEY":
                return 200, {}, node_payload(key="KEY")
            if rec["method"] == "GET" and rec["path"] == "/api/v1/nodes/KEY/profile":
                return 200, {}, profile_payload()
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entries":
                return 200, {}, {"items": [entry_payload(1)], "next_cursor": None}
            if rec["method"] == "GET" and rec["path"] == "/api/v1/entries/1":
                return 200, {}, entry_payload(1)
            if rec["method"] == "GET" and rec["path"] == "/api/v1/chains":
                return 200, {}, {"items": [chain_payload(1)], "next_cursor": None}
            if rec["method"] == "GET" and rec["path"] == "/api/v1/chains/1":
                return 200, {}, chain_payload(1)
            if rec["method"] == "GET" and rec["path"] == "/api/v1/chains/1/candidates":
                return 200, {}, {
                    "items": [chain_candidate_payload(1, 0)],
                    "next_cursor": None,
                }
            if rec["method"] == "POST" and rec["path"] == "/api/v1/nodes/KEY/probe":
                return 202, {"Location": "/api/v1/operations/op_np"}, operation_payload(
                    op_id="op_np", kind="node.probe", state="queued"
                )
            if rec["method"] == "POST" and rec["path"] == "/api/v1/entries/1/probe":
                return 202, {"Location": "/api/v1/operations/op_probe"}, operation_payload(
                    op_id="op_probe", kind="entry.probe", state="queued"
                )
            if rec["method"] == "POST" and rec["path"] == "/api/v1/chains/1/probe":
                return 202, {"Location": "/api/v1/operations/op_chain"}, operation_payload(
                    op_id="op_chain", kind="chain.probe", state="queued"
                )
            if rec["method"] == "GET" and rec["path"] == "/api/v1/operations/op_1":
                return 200, {}, operation_payload(
                    op_id="op_1", kind="node.probe", state="succeeded", done=1,
                    result={"node_key": "KEY", "health": {"state": "healthy", "latency_ms": 37, "last_error": ""}},
                )
            return 404, {}, problem(404, "not_found", "Not Found", "no route")

        self.api.handler = handler

    def _make_links(self):
        bindir = os.path.join(self.tmp, "bin")
        os.makedirs(bindir, exist_ok=True)
        links = {}
        for name in QUICK_NAMES:
            link = os.path.join(bindir, name)
            if not os.path.lexists(link):
                os.symlink(PP, link)
            links[name] = link
        return links

    def test_singular_command_aliases(self):
        self._routes()
        env = self.api_env()

        self.api.requests.clear()
        result = self.run_pp(["port", "1", "--json"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/entries/1")

        self.api.requests.clear()
        result = self.run_pp(["port", "list", "--limit", "1", "--json"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/entries")

        self.api.requests.clear()
        result = self.run_pp(["port", "add", "--name", "n", "--port", "23999", "--mode", "random", "--dry-run", "--json"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [])
        self.assertEqual(json.loads(result.stdout)["path"], "/api/v1/entries")

        self.api.requests.clear()
        result = self.run_pp(["node", "KEY", "--json"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/nodes/KEY")

        self.api.requests.clear()
        result = self.run_pp(["chain", "1", "--json"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/chains/1")

        self.api.requests.clear()
        result = self.run_pp(
            ["chain", "candidates", "1", "--json"], env_extra=env
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/chains/1/candidates")

        self.api.requests.clear()
        result = self.run_pp(
            [
                "chain", "add", "--name", "auto", "--mode", "auto",
                "--dry-run", "--json",
            ],
            env_extra=env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [])
        self.assertEqual(json.loads(result.stdout)["path"], "/api/v1/chains")

        result = self.run_pp(["port", "--help"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ports", result.stdout)

        result = self.run_pp(["chain", "--help"], env_extra=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("chains", result.stdout)

    def test_shortcuts_dispatch_and_global_flags(self):
        self._routes()
        links = self._make_links()
        env = self.api_env()

        checks = [
            ("pp-status", ["--json"], "/api/v1/status"),
            ("pp-nodes", ["--country", "TR", "--limit", "2", "--json"], "/api/v1/nodes"),
            ("pp-node", ["KEY", "--json"], "/api/v1/nodes/KEY"),
            ("pp-node-profile", ["KEY", "--json"], "/api/v1/nodes/KEY/profile"),
            ("pp-chains", ["--limit", "1", "--json"], "/api/v1/chains"),
            ("pp-chain", ["1", "--json"], "/api/v1/chains/1"),
            ("pp-chain-candidates", ["1", "--json"], "/api/v1/chains/1/candidates"),
            ("pp-ports", ["--limit", "1", "--json"], "/api/v1/entries"),
            ("pp-port", ["1", "--json"], "/api/v1/entries/1"),
            ("pp-node-probe", ["KEY", "--idempotency-key", "nk1", "--json"], "/api/v1/nodes/KEY/probe"),
            ("pp-chain-probe", ["1", "--idempotency-key", "c1", "--json"], "/api/v1/chains/1/probe"),
            ("pp-port-probe", ["1", "--idempotency-key", "k1", "--json"], "/api/v1/entries/1/probe"),
            ("pp-operation", ["op_1", "--json"], "/api/v1/operations/op_1"),
        ]
        for name, args, expected_path in checks:
            self.api.requests.clear()
            result = self.run_pp(args, env_extra=env, executable=links[name])
            self.assertEqual(result.returncode, 0, (name, result.stderr))
            self.assert_no_token(result)
            self.assertTrue(
                any(r["path"] == expected_path for r in self.api.requests),
                (name, [r["path"] for r in self.api.requests]),
            )

        # Filtered query through shortcut.
        self.api.requests.clear()
        result = self.run_pp(
            ["--country", "TR", "--limit", "2", "--json"],
            env_extra=env,
            executable=links["pp-nodes"],
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["query"], [("country", "TR"), ("limit", "2")])

        # Global options after shortcut args.
        self.api.requests.clear()
        result = self.run_pp(
            ["KEY", "--url", self.base_url + "/", "--json"],
            env_extra=env,
            executable=links["pp-node"],
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/nodes/KEY")

        # Shortcut dry-run (pp-port-add) must not contact the server.
        self.api.requests.clear()
        result = self.run_pp(
            ["--name", "n", "--port", "23999", "--mode", "random", "--dry-run", "--json"],
            env_extra={},
            executable=links["pp-port-add"],
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [])
        out = json.loads(result.stdout)
        self.assertEqual(out["method"], "POST")
        self.assertEqual(out["path"], "/api/v1/entries")

        # Shortcut dry-run for auto chains must not contact the server.
        self.api.requests.clear()
        result = self.run_pp(
            [
                "--name", "auto", "--mode", "auto", "--filter-tags", "edge",
                "--dry-run", "--json",
            ],
            env_extra={},
            executable=links["pp-chain-add"],
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests, [])
        out = json.loads(result.stdout)
        self.assertEqual(out["method"], "POST")
        self.assertEqual(out["path"], "/api/v1/chains")

        # Full pp name still works natively.
        self.api.requests.clear()
        result = self.run_pp(["status", "--json"], env_extra=env, executable=links["pp"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.api.requests[-1]["path"], "/api/v1/status")


class InstallerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pp-install-test-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.home = os.path.join(self.tmp, "home")
        os.makedirs(self.home)
        self.bindir = os.path.join(self.tmp, "bin")

    def env(self):
        env = {}
        for key in ("PATH", "LANG", "LC_ALL"):
            if key in os.environ:
                env[key] = os.environ[key]
        env.setdefault("PATH", "/usr/local/bin:/usr/bin:/bin")
        env["HOME"] = self.home
        return env

    def run_installer(self, args):
        return subprocess.run(
            ["bash", INSTALLER] + list(args),
            capture_output=True,
            text=True,
            env=self.env(),
            cwd=self.tmp,
            timeout=20,
        )

    def test_install_is_idempotent_and_links_only(self):
        result = self.run_installer(["--dir", self.bindir])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PATH", result.stdout)
        real_pp = os.path.realpath(PP)
        for name in QUICK_NAMES:
            dest = os.path.join(self.bindir, name)
            self.assertTrue(os.path.islink(dest), dest)
            self.assertEqual(os.path.realpath(dest), real_pp)
        self.assertEqual(os.listdir(self.home), [], "installer must not touch home rc files")

        result = self.run_installer(["--dir", self.bindir])
        self.assertEqual(result.returncode, 0, result.stderr)
        for name in QUICK_NAMES:
            dest = os.path.join(self.bindir, name)
            self.assertTrue(os.path.islink(dest), dest)
            self.assertEqual(os.path.realpath(dest), real_pp)

    def test_install_refuses_to_overwrite(self):
        os.makedirs(self.bindir)
        regular = os.path.join(self.bindir, "pp-status")
        with open(regular, "w", encoding="utf-8") as fh:
            fh.write("keep-me")
        result = self.run_installer(["--dir", self.bindir])
        self.assertNotEqual(result.returncode, 0)
        with open(regular, "r", encoding="utf-8") as fh:
            self.assertEqual(fh.read(), "keep-me")
        self.assertFalse(os.path.lexists(os.path.join(self.bindir, "pp")))
        os.remove(regular)

        foreign = os.path.join(self.bindir, "pp-node")
        os.symlink("/bin/true", foreign)
        result = self.run_installer(["--dir", self.bindir])
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(os.readlink(foreign), "/bin/true")
        self.assertFalse(os.path.lexists(os.path.join(self.bindir, "pp-status")))
        self.assertIn("pp-node", result.stderr)
        os.remove(foreign)

        result = self.run_installer(["--dir", self.bindir])
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_uninstall_removes_only_own_symlinks(self):
        result = self.run_installer(["--dir", self.bindir])
        self.assertEqual(result.returncode, 0, result.stderr)
        real_pp = os.path.realpath(PP)

        # Replace two managed entries with foreign objects.
        os.remove(os.path.join(self.bindir, "pp-port"))
        with open(os.path.join(self.bindir, "pp-port"), "w", encoding="utf-8") as fh:
            fh.write("manual")
        os.remove(os.path.join(self.bindir, "pp-ports"))
        os.symlink("/bin/true", os.path.join(self.bindir, "pp-ports"))
        with open(os.path.join(self.bindir, "notes.txt"), "w", encoding="utf-8") as fh:
            fh.write("keep")
        os.symlink("/bin/true", os.path.join(self.bindir, "pp-custom"))

        result = self.run_installer(["--dir", self.bindir, "--uninstall"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("skip", result.stderr)
        for name in QUICK_NAMES:
            if name in ("pp-port", "pp-ports"):
                continue
            self.assertFalse(os.path.lexists(os.path.join(self.bindir, name)), name)
        self.assertFalse(os.path.islink(os.path.join(self.bindir, "pp-port")))
        with open(os.path.join(self.bindir, "pp-port"), "r", encoding="utf-8") as fh:
            self.assertEqual(fh.read(), "manual")
        self.assertTrue(os.path.islink(os.path.join(self.bindir, "pp-ports")))
        self.assertEqual(os.readlink(os.path.join(self.bindir, "pp-ports")), "/bin/true")
        self.assertTrue(os.path.isfile(os.path.join(self.bindir, "notes.txt")))
        self.assertEqual(os.readlink(os.path.join(self.bindir, "pp-custom")), "/bin/true")

        result = self.run_installer(["--dir", self.bindir, "--uninstall"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("removed 0", result.stdout)

    def test_help_and_bad_arguments(self):
        result = self.run_installer(["--help"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Usage:", result.stdout)
        self.assertIn("--dir", result.stdout)
        self.assertIn("--uninstall", result.stdout)

        result = self.run_installer(["--dir"])
        self.assertNotEqual(result.returncode, 0)
        result = self.run_installer(["--bogus"])
        self.assertEqual(result.returncode, 2)
        result = self.run_installer(["--dir="])
        self.assertNotEqual(result.returncode, 0)


def tearDownModule():
    leftovers = []
    for root, dirs, files in os.walk(SKILL_DIR):
        if "__pycache__" in dirs:
            leftovers.append(os.path.join(root, "__pycache__"))
        for name in files:
            if name.endswith(".pyc"):
                leftovers.append(os.path.join(root, name))
    if leftovers:
        raise AssertionError("bytecode artifacts left in skill dir: %r" % leftovers)


if __name__ == "__main__":
    unittest.main(verbosity=2)
