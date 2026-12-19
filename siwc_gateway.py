#!/usr/bin/env python3
"""SIWC Gateway — SIWC and Codex OAuth accounts -> OpenAI-compatible API.

HTTP/SSE uses the Python stdlib. Optional WebSocket transport: see requirements-ws.txt.
Binds to loopback by default. Codex-first account selection (prompt cache),
session affinity + failover + auto token refresh.

HTTP endpoints (all require "Authorization: Bearer <api_key>" or ?key=<api_key>,
except /health and the / admin page HTML itself):
  GET  /                      web admin UI (single page, key entered in browser)
  GET  /admin/status          rich status for admin UI (accounts/quota/models)
  POST /accounts/toggle       {"id": "acct1", "enabled": true|false}
  POST /admin/quota           {"id": "acct1"} best-effort upstream quota probe
  GET  /v1/models             aggregated per-account model catalog
  GET  /v1/capabilities       cached per-route model metadata (not entitlements)
  POST /v1/responses/compact  upstream JSON compaction
  POST /v1/chat/completions   OpenAI chat -> upstream Responses SSE
  POST /v1/responses          passthrough (forces store:false, stream:true upstream)
  GET  /login/new[?type=...]  start headless login (siwc default, or codex)
  POST /login/submit          {"callback_url": "..."} -> exchange code using stored state/type
  POST /accounts/import       import existing token JSON with optional type (siwc default)
  POST /accounts/refresh      {"id": "acct1"} force token refresh
  POST /accounts/remove       {"id": "acct1"}
  GET  /status                account health / cooldowns (no secrets)
  GET  /health                liveness probe (no auth)

CLI (on the server):
  python3 siwc_gateway.py serve            run gateway (default)
  python3 siwc_gateway.py key              print API key
  python3 siwc_gateway.py status           account status
  python3 siwc_gateway.py login-new [--type siwc|codex]  print authorize URL
  python3 siwc_gateway.py login-submit URL             finish pasted callback
  python3 siwc_gateway.py import FILE [--id ID] [--type siwc|codex]
  python3 siwc_gateway.py refresh ID       force refresh
  python3 siwc_gateway.py remove ID        remove account
"""

import argparse
import base64
import hashlib
import ipaddress
import json
import logging
import os
import queue
import re
import secrets
import shlex
import subprocess
import sys
import threading
import time
import uuid
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, OrderedDict, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from email.utils import parsedate_to_datetime
from http.client import IncompleteRead
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from logging.handlers import RotatingFileHandler

BASE_DIR = os.path.expanduser(os.getenv("SIWC_DATA_DIR") or "~/.siwc-gateway")
CRED_PATH = os.path.join(BASE_DIR, "credentials.json")
LOG_PATH = os.path.join(BASE_DIR, "gateway.log")
BIND_HOST = os.getenv("SIWC_HOST") or "127.0.0.1"
PORT = int(os.getenv("SIWC_PORT") or "8318")
MAX_REQUEST_MIB = int(os.getenv("SIWC_MAX_REQUEST_MIB") or 128)  # 0: no local inference cap
PROXY_HOST = os.getenv("SIWC_PROXY_HOST") or "127.0.0.1"
PROXY_PORT = int(os.getenv("SIWC_PROXY_PORT") or "8319")
AUTH_BASE = "https://auth.openai.com"
API_BASE = "https://api.openai.com/v1"
TOKEN_URL = AUTH_BASE + "/api/accounts/oauth/token"
AUTHORIZE_URL = AUTH_BASE + "/api/accounts/authorize"
REDIRECT_URI = "http://127.0.0.1:1455/auth/callback"
RESOURCE = "https://api.openai.com/v1"
SCOPE = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
CODEX_CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
CODEX_TOKEN_URL = AUTH_BASE + "/oauth/token"
CODEX_AUTHORIZE_URL = AUTH_BASE + "/oauth/authorize"
CODEX_REDIRECT_URI = "http://localhost:1455/auth/callback"
CODEX_VERSION = "0.50.0"  # Inference user agent, independent of catalog negotiation.
CODEX_CATALOG_VERSION = os.getenv("SIWC_CODEX_CATALOG_VERSION") or "0.177.4"
if not re.fullmatch(r"(?:0|[1-9][0-9]{0,8})(?:[.](?:0|[1-9][0-9]{0,8})){2}", CODEX_CATALOG_VERSION):
    sys.exit("SIWC_CODEX_CATALOG_VERSION must be a numeric version (major.minor.patch)")
CHATGPT_API = "https://chatgpt.com/backend-api"
CODEX_API = CHATGPT_API + "/codex"
CODEX_FALLBACK_MODELS = ({"slug": "gpt-6.2-sol"},)
ACCOUNT_TYPES = ("siwc", "codex")
TOKEN_FIELDS = ("access_token", "refresh_token", "id_token", "scope", "expires_in",
                "token_type", "earliest_refresh_at")
REFRESH_MARGIN = 300              # refresh access_token 5 min before expiry
REFRESH_CHECK_EVERY = 60          # background sweep interval (s)
MODEL_CACHE_TTL = 600             # re-fetch model catalog after 10 min
# upstream catalog entries carry huge blobs (model_messages/base_instructions);
# keep only what the gateway needs to serve /v1/models and reports
MODEL_FLAGS = ("supports_reasoning_summaries", "supports_verbosity", "supports_parallel_tool_calls",
               "supports_image_detail_original", "supports_search_tool", "supports_web_search",
               "supports_tool_search", "supports_audio_input", "supports_input_audio",
               "supports_remote_compaction", "supports_compaction", "supports_service_tier",
               "supports_reasoning_effort", "supports_structured_outputs", "prefer_websockets",
               "support_verbosity", "supports_reasoning_effort_updates", "supports_reasoning_summary_parameter",
               "supports_experimental_context", "use_responses_lite", "supported_in_api")
MODEL_LABELS = ("display_name", "default_reasoning_level", "multi_agent_reasoning_effort",
                "minimal_client_version", "default_verbosity", "verbosity", "web_search_tool_type",
                "default_reasoning_summary", "default_speed_tier", "default_service_tier", "tool_mode",
                "apply_patch_tool_type", "multi_agent_version")
MODEL_LISTS = ("input_modalities", "output_modalities", "available_in_plans", "supported_speed_tiers",
               "additional_speed_tiers", "speed_tiers", "service_tiers", "supported_reasoning_levels",
               "supported_verbosity_levels", "experimental_supported_tools")
LOGIN_TTL = 900                   # pending PKCE login lifetime (s)
RELOGIN_PHRASES = ("session has ended", "please log in again")
RELOGIN_IMAGE = os.getenv("SIWC_RELOGIN_IMAGE") or "mcr.microsoft.com/playwright/python:v1.66.0-jammy"
RELOGIN_FILES = os.getenv("SIWC_RELOGIN_FILES") or "~/siwc-automation/accounts.txt:~/siwc-automation/codex_accounts.txt"
RELOGIN_WORKDIR = os.getenv("SIWC_RELOGIN_WORKDIR") or "~/siwc-automation"
QUOTA_EVERY = int(os.getenv("SIWC_QUOTA_INTERVAL") or 600)
RELOGIN_QUEUE = queue.Queue()
UPSTREAM_TIMEOUT = 300            # per-socket-read timeout for inference

# Keep existing HTTP-only installations dependency-free and fail closed on explicit opt-in.
WS = None
if os.getenv("SIWC_WEBSOCKET", "0") == "1":
    try:
        import siwc_ws as WS
    except ImportError:
        sys.exit("SIWC_WEBSOCKET=1 requires siwc_ws.py and requirements-ws.txt")

log = logging.getLogger("siwc")
LOCK = threading.RLock()
REFRESH_LOCKS = {}
STATE = None


def now():
    return time.time()


def b64url(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


# ---------------------------------------------------------------- state

def load_state():
    if os.path.exists(CRED_PATH):
        with open(CRED_PATH) as f:
            st = json.load(f)
    else:
        st = {}
    st.setdefault("api_key", "sk-siwc-" + secrets.token_urlsafe(32))
    st.setdefault("rr_index", 0)  # Legacy key; now the preferred starting account.
    st.setdefault("accounts", [])
    st.setdefault("pending_logins", {})
    st.setdefault("events", [])
    for a in st["accounts"]:
        a.setdefault("type", "siwc")
        a.setdefault("successes", max(0, a.get("requests", 0) - a.get("failures", 0)))
        refresh_identity(a)
    return st


def save_state():
    """Atomic write; caller holds LOCK."""
    tmp = CRED_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(STATE, f, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, CRED_PATH)


def setup_logging():
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fh = RotatingFileHandler(LOG_PATH, maxBytes=5_000_000, backupCount=3)
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    log.addHandler(fh)
    log.addHandler(sh)


# ---------------------------------------------------------------- http helpers

class NoRedirect(urllib.request.HTTPRedirectHandler):
    # A provider redirect must never forward a bearer token or replay a request.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def upstream_open(req, timeout):
    return urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout)


def http_req(method, url, headers=None, form=None, json_body=None, timeout=60):
    """Return (status, headers, body_bytes). HTTP errors returned, network errors raised."""
    hdrs = dict(headers or {})
    data = None
    if form is not None:
        data = urllib.parse.urlencode(form).encode()
        hdrs["Content-Type"] = "application/x-www-form-urlencoded"
    elif json_body is not None:
        data = json.dumps(json_body).encode()
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with upstream_open(req, timeout=timeout) as r:
            return r.status, r.headers, r.read()
    except urllib.error.HTTPError as e:
        with e:
            return e.code, e.headers, e.read()


def err_message(text):
    try:
        d = json.loads(text)
    except (ValueError, TypeError):
        return None
    if not isinstance(d, dict):
        return None
    e = d.get("error", d)
    if isinstance(e, dict):
        return str(e.get("message") or e.get("code") or json.dumps(e)[:300])
    if isinstance(e, str):
        return e
    msg = d.get("message")
    return msg if isinstance(msg, str) else None


def extract_err(ev):
    if not ev:
        return "upstream error"
    e = ev.get("error") or (ev.get("response") or {}).get("error") or ev
    if isinstance(e, dict):
        return str(e.get("message") or json.dumps(e)[:300])
    return str(e)[:300]


def jwt_claims(tok):
    # Only used for account metadata and expiry, not to authenticate callers.
    try:
        p = tok.split(".")[1]
        p += "=" * (-len(p) % 4)
        claims = json.loads(base64.urlsafe_b64decode(p))
        return claims if isinstance(claims, dict) else {}
    except (AttributeError, IndexError, ValueError):
        return {}


def refresh_identity(a):
    c = jwt_claims(a["tokens"].get("id_token", ""))
    auth = c.get("https://api.openai.com/auth")
    if not isinstance(auth, dict):
        auth = {}
    for k, val in (("email", c.get("email") or auth.get("email")),
                   ("account_id", auth.get("chatgpt_account_id")),
                   ("plan", auth.get("chatgpt_plan_type") or c.get("chatgpt_plan_type"))):
        if isinstance(val, str) and val:
            a[k] = val


def token_expiry(t):
    exp = jwt_claims(t["access_token"]).get("exp")
    if isinstance(exp, (int, float)) and 0 < exp < 10**12:
        return exp
    try:
        return now() + int(t.get("expires_in") or 3600)
    except (ValueError, TypeError, OverflowError):
        return now() + 3600


class ApiError(Exception):
    def __init__(self, code, message, etype="invalid_request_error"):
        super().__init__(message)
        self.code = code
        self.message = message
        self.etype = etype


# ---------------------------------------------------------------- accounts / tokens

def validate_type(account_type):
    if account_type not in ACCOUNT_TYPES:
        raise ApiError(400, "type must be siwc or codex")
    return account_type


@dataclass
class SessionRoute:
    # A new reservation for each request; only the latest may change the binding.
    key: bytes | None
    account_id: str | None = None
    last_used: float = 0
    upstream: str | None = None
    single_attempt: bool = False

    @property
    def digest(self):
        # Strip the auto/explicit routing prefix when counting physical account load.
        return self.key[-32:] if self.key else None


def session_route(body, headers=None):
    headers = headers or {}
    choices = [v.strip().lower() for k, v in headers.items() if k.lower() == "x-siwc-upstream"]
    if len(choices) > 1 or (choices and choices[0] not in ACCOUNT_TYPES):
        raise ApiError(400, "X-SIWC-Upstream must be codex or siwc")
    upstream = choices[0] if choices else None
    single = [v.strip() for k, v in headers.items() if k.lower() == "x-siwc-single-attempt"]
    if single:
        if not upstream or single != ["1"]:
            raise ApiError(400, "X-SIWC-Single-Attempt requires value 1 and an explicit upstream")
        # Probe requests never reserve or disturb a conversation's account affinity.
        return SessionRoute(None, upstream=upstream, single_attempt=True)
    key = body.get("prompt_cache_key")
    for header in ("session-id", "session_id", "x-session-id"):
        value = headers.get(header)
        if isinstance(value, str) and value.strip():
            # Pi truncates prompt_cache_key at 64 characters, but not the session header.
            if not isinstance(key, str) or not key.strip() or (len(key) == 64 and value.startswith(key)):
                key = value
            break
    if isinstance(key, str) and key.strip():
        digest = hashlib.sha256(key.strip().encode("utf-8", "surrogatepass")).digest()
        return SessionRoute((upstream or "").encode() + digest, upstream=upstream)
    # A strict request without a session must neither pin nor move the legacy cursor.
    return SessionRoute(None, upstream=upstream) if upstream else None


def reset_time(value):
    """Usage windows use Unix seconds; model availability uses ISO 8601."""
    if isinstance(value, str):
        try:
            when = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return when.timestamp() if when.tzinfo else 0
        except (ValueError, OverflowError, OSError):
            return 0
    return value if type(value) in (int, float) and 0 < value < 10**11 else 0


def window_limit_until(summary, fallback=0):
    # Do not wait for the weekly reset when only the five-hour window is full.
    if summary.get("allowed") is True and summary.get("limit_reached") is not True:
        return 0
    resets = []
    for name in ("primary", "secondary"):
        window = summary.get(name) or {}
        used = window.get("used_percent") if isinstance(window, dict) else None
        if type(used) in (int, float) and used >= 100:
            resets.append(reset_time(window.get("reset_at") or window.get("resets_at")) or fallback)
    if resets:
        return max(resets)
    return fallback if summary.get("limit_reached") is True or summary.get("allowed") is False else 0


def quota_until(a, model=None):
    """Read cached upstream evidence only. Never infer usage from local counters."""
    quota = a.get("quota")
    if a.get("type") != "codex" or not isinstance(quota, dict):
        return 0
    summary = quota.get("summary")
    if not isinstance(summary, dict):
        return 0
    # Missing reset times may block for one probe interval, never indefinitely.
    checked = reset_time(quota.get("checked_at"))
    fallback = checked + QUOTA_EVERY if checked else 0
    until = window_limit_until(summary, fallback)
    if model and isinstance(summary.get("models"), list):
        for item in summary["models"]:
            if isinstance(item, dict) and item.get("id") == model and item.get("available") is False:
                until = max(until, reset_time(item.get("available_at")) or until or fallback)
    return until


def available(a, stamp, model=None):
    return (a.get("status") not in ("disabled", "relogin") and a.get("cooldown_until", 0) <= stamp
            and quota_until(a, model) <= stamp)


def quota_pressure(a, stamp):
    """Prefer headroom in the tighter window, then in the short window. Unknown isn't zero."""
    quota = a.get("quota") if a["type"] == "codex" else None
    summary = quota.get("summary") if isinstance(quota, dict) else None
    unknown = (100, 100, 100)
    if not isinstance(summary, dict):
        return unknown
    checked = reset_time(quota.get("checked_at"))
    if checked and checked + 2 * QUOTA_EVERY < stamp:
        return unknown
    used = {}
    for name in ("primary", "secondary"):
        window = summary.get(name)
        if not isinstance(window, dict):
            continue
        reset = reset_time(window.get("reset_at") or window.get("resets_at"))
        pct = window.get("used_percent")
        if (not reset or reset > stamp) and type(pct) in (int, float) and 0 <= pct <= 100:
            used[name] = pct
    peak = max(used.values(), default=100)
    return (peak, used.get("primary", peak), used.get("secondary", peak))


@dataclass
class AccountLoad:
    bound: set = field(default_factory=set)
    active: set = field(default_factory=set)
    in_flight: int = 0
    last_used: float = -1


class SessionRoutes:
    """Process-local, bounded affinity. Call under LOCK; never keep account objects or prompts."""

    def __init__(self, capacity=4096, ttl=24 * 3600, active_window=300):
        self.capacity = capacity
        self.ttl = ttl
        self.active_window = active_window
        self.bindings = OrderedDict()
        self.in_flight = Counter()

    def owns(self, route):
        return self.bindings.get(route.key) is route

    def forget_account(self, acct_id):
        for key in [k for k, r in self.bindings.items() if r.account_id == acct_id]:
            del self.bindings[key]

    def bind(self, route, acct_id):
        route.account_id = acct_id
        route.last_used = time.monotonic()
        self.bindings[route.key] = route
        self.bindings.move_to_end(route.key)
        if len(self.bindings) > self.capacity:
            self.bindings.popitem(last=False)

    def track(self, route, acct_id, delta):
        # Each request owns its count even if another request replaces its reservation.
        key = (acct_id, route.digest if route else None)
        self.in_flight[key] += delta
        if not self.in_flight[key]:
            del self.in_flight[key]
        if route and self.owns(route) and route.account_id == acct_id:
            self.bind(route, acct_id)

    def loads(self):
        tick = time.monotonic()
        while self.bindings and next(iter(self.bindings.values())).last_used <= tick - self.ttl:
            self.bindings.popitem(last=False)
        loads = defaultdict(AccountLoad)
        # Pins are per route, but all routes consume the same physical account's quota.
        for r in self.bindings.values():
            load = loads[r.account_id]
            digest = r.digest
            load.bound.add(digest)
            load.last_used = max(load.last_used, r.last_used)
            if r.last_used > tick - self.active_window:
                load.active.add(digest)
        for (acct_id, digest), count in self.in_flight.items():
            load = loads[acct_id]
            load.in_flight += count
            if digest is not None:
                load.active.add(digest)
        return loads

    def order(self, route, accounts, model=None):
        stamp = now()
        pool = [a for a in accounts if (not route.upstream or a["type"] == route.upstream)
                and available(a, stamp, model)]
        if not pool or route.key is None:
            return pool
        loads = self.loads()
        previous = self.bindings.get(route.key)
        pinned = previous.account_id if previous else None
        # A first explicit selection may reuse a healthy auto binding of that type.
        # Keep distinct reservations so a forced route cannot hijack the auto session.
        if previous is None:
            digest = route.digest
            candidate = self.bindings.get(digest if route.upstream else b"codex" + digest)
            if candidate and any(a["id"] == candidate.account_id for a in pool):
                pinned = candidate.account_id

        def rank(a):
            # Keep a healthy pin (even SIWC). Only new placements compete for idle accounts.
            load = loads[a["id"]]
            return (a["id"] != pinned, a["type"] != "codex", load.in_flight, len(load.active),
                    quota_pressure(a, stamp), load.last_used)

        pool.sort(key=rank)
        # Reserve before I/O so simultaneous first turns agree, even for different models.
        self.bind(route, pool[0]["id"])
        return pool


ROUTES = SessionRoutes()


def upstream_headers(a):
    with LOCK:
        headers = {"Authorization": "Bearer " + a["tokens"]["access_token"],
                   # Both channels key prompt cache by this header, not by the body
                   # prompt_cache_key; a stable per-account session lets repeated
                   # prefixes hit cache across requests (measured on both Codex and
                   # SIWC: cached_tokens 0 without it, ~99% with it on a 1.6k prefix).
                   "session_id": str(uuid.uuid5(uuid.NAMESPACE_URL,
                                                "siwc-gateway:" + a["id"]))}
        if a["type"] == "codex":
            headers.update({"chatgpt-account-id": a["account_id"], "originator": "codex_cli_rs",
                            "User-Agent": "codex_cli_rs/" + CODEX_VERSION})
        return headers


def find_account(acct_id):
    with LOCK:
        for a in STATE["accounts"]:
            if a["id"] == acct_id:
                return a
    raise ApiError(404, f"account not found: {acct_id}")


def remove_account(acct_id):
    with LOCK:
        accts = STATE["accounts"]
        for i, a in enumerate(accts):
            if a["id"] == acct_id:
                preferred = STATE.get("rr_index", 0) % len(accts)
                accts.pop(i)
                ROUTES.forget_account(acct_id)
                if i < preferred:
                    preferred -= 1
                STATE["rr_index"] = preferred % len(accts) if accts else 0
                save_state()
                break


def acct_summary(a, loads=None):
    with LOCK:
        load = (ROUTES.loads() if loads is None else loads)[a["id"]]
        models, source = account_catalog(a, STATE["accounts"])
        return {
            "id": a["id"],
            "type": a["type"],
            "email": a.get("email"),
            "plan": a.get("plan"),
            "account_id": a.get("account_id"),
            "status": a.get("status", "ok"),
            "cooldown_until": max(a.get("cooldown_until", 0), quota_until(a)),
            "expires_at": a.get("expires_at", 0),
            "expires_in_sec": int(a.get("expires_at", 0) - now()),
            "last_refresh": a.get("last_refresh"),
            "last_error": a.get("last_error", ""),
            "models_count": len(models),
            "models_source": source,
            "models": [m.get("slug") or m.get("id") for m in models],
            "active_sessions": len(load.active),
            "bound_sessions": len(load.bound),
            "in_flight": load.in_flight,
            "requests": a.get("requests", 0),
            "successes": a.get("successes", 0),
            "failures": a.get("failures", 0),
            "quota_summary": (a.get("quota") or {}).get("summary"),
        }


def set_cooldown(a, secs, err):
    with LOCK:
        a["cooldown_until"] = max(a.get("cooldown_until", 0), now() + secs)
        a["last_error"] = err[:500]
        a["failures"] = a.get("failures", 0) + 1
        save_state()
    log.warning("account %s cooldown %ss: %s", a["id"], secs, err[:200])


def record_event(kind, acct=None, email=None, msg=""):
    """Persisted audit ring (last 200) + log line; shown in the admin UI."""
    with LOCK:
        ev = STATE.setdefault("events", [])
        ev.append({"ts": now(), "kind": kind, "acct": acct, "email": email, "msg": msg[:300]})
        del ev[:-200]
        save_state()
    log.info("event %s %s %s", kind, acct or "", msg[:200])


def enqueue_relogin(a, reason, force=False):
    with LOCK:
        already = a.get("status") == "relogin"
        if already and not force:
            return
        a["status"] = "relogin"
        a["relogin_next_at"] = 0
        if not already:
            a["relogin_attempts"] = 0
        save_state()
    if not already or force:
        record_event("relogin_queued", a["id"], a.get("email"), reason)
        RELOGIN_QUEUE.put(a["id"])


def note_success(a):
    with LOCK:
        a["successes"] = a.get("successes", 0) + 1
        save_state()


def note_failure(a, cooldown_secs=0, err="", session=None):
    """Late failures affect the next request, never replay a partially sent response."""
    with LOCK:
        a["failures"] = a.get("failures", 0) + 1
        if cooldown_secs:
            a["cooldown_until"] = max(a.get("cooldown_until", 0), now() + cooldown_secs)
            a["last_error"] = err[:500]
        accts = STATE["accounts"]
        if session is not None:
            if ROUTES.owns(session) and session.account_id == a["id"]:
                ROUTES.order(session, [x for x in accts if x is not a])
        elif accts:
            i = STATE.get("rr_index", 0) % len(accts)
            # A late failure must not undo another request's failover.
            if accts[i] is a:
                STATE["rr_index"] = (i + 1) % len(accts)
        save_state()
    if cooldown_secs:
        log.warning("account %s cooldown %ss: %s", a["id"], cooldown_secs, err[:200])


def quota_cooldown(message):
    # Invalid fields such as billing_details and credit_card are not quota signals.
    text = message.lower().replace("_", " ")
    return 600 if re.search(r"\b(?:usage limit (?:reached|exceeded)|quota (?:exceeded|exhausted)|"
                            r"insufficient (?:quota|credits?)|billing hard limit reached|"
                            r"exceeded (?:your |the )?(?:current )?quota|out of credits)\b", text) else 0


def limit_delay(retry_after=None, error=None):
    """Shared HTTP/WS cooldown. Keep only the delay, never the upstream error or headers."""
    error = error if isinstance(error, dict) else {}
    stamp = now()
    delay = reset_time(error.get("resets_at") or error.get("reset_at")) - stamp
    seconds = error.get("resets_in_seconds")
    if type(seconds) in (int, float) and 0 < seconds < 10**9:
        delay = max(delay, seconds)
    if isinstance(retry_after, str):
        value = retry_after.strip()
        if re.fullmatch(r"[0-9]{1,9}", value):
            delay = max(delay, int(value))
        else:
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo:
                    delay = max(delay, date.timestamp() - stamp)
            except (TypeError, ValueError, OverflowError, OSError):
                pass
    if delay > 0:
        return delay
    kind = f"{error.get('type', '')} {error.get('code', '')}"
    return quota_cooldown(kind) or (600 if error.get("type") == "usage_limit" else 60)


LIMIT_PREFIXES = ("x-ratelimit", "x-quota", "x-credits", "x-usage", "x-oai-quota")


def capture_limits(a, headers):
    """Passively record any real rate-limit/quota headers upstream sends."""
    try:
        h = {k.lower(): v for k, v in headers.items()
             if k.lower().startswith(LIMIT_PREFIXES) or k.lower() == "retry-after"}
    except Exception:
        return
    if h:
        with LOCK:
            a["rate_limits"] = {"headers": h, "at": now()}
            save_state()


def refresh_account(a, force=False, stale_token=None):
    """Serialize refreshes per account; don't reuse a rotated refresh_token."""
    with LOCK:
        refresh_lock = REFRESH_LOCKS.setdefault(a["id"], threading.Lock())
        last_refresh = a.get("last_refresh")
    with refresh_lock:
        with LOCK:
            if a.get("status") in ("disabled", "relogin"):
                return False
            ttl = a.get("expires_at", 0) - now()
            if ttl > 0 and (last_refresh != a.get("last_refresh") or
                            (stale_token is not None and stale_token != a["tokens"]["access_token"]) or
                            (not force and ttl > REFRESH_MARGIN)):
                return True
        return exchange_refresh(a)


def exchange_refresh(a):
    with LOCK:
        rt = a["tokens"].get("refresh_token")
        codex = a["type"] == "codex"
        cid = CODEX_CLIENT_ID if codex else a.get("client_id")
        if not rt or not cid:
            a["status"] = "disabled"
            a["last_error"] = "missing refresh_token/client_id"
            save_state()
            return False
    form = {"grant_type": "refresh_token", "client_id": cid, "refresh_token": rt}
    if codex:
        url = CODEX_TOKEN_URL
        form["scope"] = "openid profile email"
    else:
        url = TOKEN_URL
        form["resource"] = RESOURCE
    try:
        status, _, body = http_req("POST", url, form=form)
    except Exception as e:
        with LOCK:
            a["last_error"] = f"refresh network: {e}"
            save_state()
        log.warning("refresh %s network error: %s", a["id"], e)
        return False
    text = body.decode("utf-8", "replace")
    if status == 200:
        try:
            t = json.loads(text)
        except ValueError:
            t = {}
        if not isinstance(t, dict) or not isinstance(t.get("access_token"), str) or not t["access_token"]:
            with LOCK:
                a["last_error"] = "refresh 200 but no access_token"
                save_state()
            return False
        expires_at = token_expiry(t)
        with LOCK:
            a["tokens"].update({k: t[k] for k in TOKEN_FIELDS if t.get(k)})
            a["expires_at"] = expires_at
            a["last_refresh"] = now()
            a["last_error"] = ""
            refresh_identity(a)
            save_state()
        rotated = bool(t.get("refresh_token")) and t.get("refresh_token") != rt
        log.info("refreshed %s (%s, expires_in=%ss, refresh_token=%s)",
                 a["id"], a["type"], t.get("expires_in"), "rotated" if rotated else "kept")
        return True
    msg = err_message(text) or text[:200]
    with LOCK:
        a["last_error"] = f"refresh {status}: {msg}"[:500]
        if "invalid_grant" in text:
            a["status"] = "disabled"
        save_state()
    log.warning("refresh %s failed: %s %s", a["id"], status, msg[:200])
    if status == 401 and any(p in text.lower() for p in RELOGIN_PHRASES):
        enqueue_relogin(a, f"refresh {status}: {msg[:120]}")
    return False


def ensure_fresh(a):
    """True if account currently has a usable access_token (refreshing if near expiry)."""
    if a.get("status") in ("disabled", "relogin"):
        return False
    if a.get("expires_at", 0) - now() > REFRESH_MARGIN:
        return True
    refresh_account(a)
    return a.get("status") != "disabled" and a.get("expires_at", 0) > now()


def model_metadata(model):
    """Use the same bounded projection on upstream and legacy cached entries."""
    out = {k: model[k] for k in MODEL_FLAGS if isinstance(model.get(k), bool)}
    for key in (*MODEL_LABELS, "description"):
        value = model.get(key)
        if isinstance(value, str) and len(value) <= (1024 if key == "description" else 128):
            out[key] = value
    for key in ("context_window", "max_context_window", "auto_compact_token_limit",
                "effective_context_window_percent", "max_output_tokens"):
        value = model.get(key)
        if type(value) is int and 0 <= value <= 2**53 - 1:
            out[key] = value
    version = model.get("minimal_client_version")
    if isinstance(version, list) and len(version) == 3 and all(type(n) is int and 0 <= n < 10**9 for n in version):
        out["minimal_client_version"] = version
    for key in MODEL_LISTS:
        values = model.get(key)
        if not isinstance(values, list):
            continue
        items = []
        for item in values[:64]:
            if isinstance(item, str) and len(item) <= 128:
                items.append(item)
            elif isinstance(item, dict):
                if key == "supported_reasoning_levels":
                    fields = ("effort", "description")
                elif key in ("supported_speed_tiers", "additional_speed_tiers", "speed_tiers", "service_tiers"):
                    fields = ("id", "name", "tier", "display_name", "description")
                else:
                    continue
                clean = {k: item[k] for k in fields if isinstance(item.get(k), str) and len(item[k]) <= 512}
                if clean:
                    items.append(clean)
        out[key] = items
    messages = model.get("model_messages")
    budget = (messages if isinstance(messages, dict) else model).get("persistent_turn_budget")
    if isinstance(budget, dict):
        clean = {k: budget[k] for k in ("budget_seconds", "seconds", "refresh_interval_seconds")
                 if type(budget.get(k)) in (int, float) and 0 <= budget[k] <= 2**53 - 1}
        if clean:
            out["persistent_turn_budget"] = clean
    return out


def model_slug(model):
    if isinstance(model, dict):
        slug = model.get("slug") or model.get("id")
        if isinstance(slug, str) and 0 < len(slug) <= 256 and slug.isprintable():
            return slug
    return None


def fetch_models(a, force=False):
    """Fetch + cache a nonempty upstream catalog. Throttle Codex fallback retries."""
    if a["type"] == "codex":
        url = CODEX_API + "/models?client_version=" + CODEX_CATALOG_VERSION
        with LOCK:
            if not force and now() - a.get("models_checked_at", 0) < MODEL_CACHE_TTL:
                return a.get("models")
            a["models_checked_at"] = now()
            save_state()
    else:
        url = API_BASE + "/models"
    for attempt in (1, 2):
        if not ensure_fresh(a):
            return a.get("models")
        headers = upstream_headers(a)
        try:
            status, hdrs, body = http_req("GET", url, headers=headers, timeout=15)
        except Exception as e:
            log.warning("models fetch %s error: %s", a["id"], e)
            return a.get("models")
        if status == 200:
            try:
                d = json.loads(body)
            except ValueError:
                return a.get("models")
            raw = (d.get("models") or d.get("data") or []) if isinstance(d, dict) else []
            models = []
            if isinstance(raw, list):
                for m in raw[:1024]:
                    if slug := model_slug(m):
                        key = "slug" if m.get("slug") else "id"
                        models.append({key: slug, **model_metadata(m)})
            capture_limits(a, hdrs)
            if models:
                with LOCK:
                    a["models"] = models
                    a["models_fetched_at"] = now()
                    save_state()
                log.info("models %s: %d entries", a["id"], len(models))
                return models
            log.info("models %s: empty upstream catalog; retaining cache/fallback", a["id"])
            return a.get("models")
        if status == 401 and attempt == 1:
            if refresh_account(a, force=True, stale_token=headers["Authorization"][7:]):
                continue
        with LOCK:
            a["last_error"] = f"models {status}: {err_message(body.decode('utf-8', 'replace')) or ''}"[:500]
            save_state()
        log.warning("models fetch %s: %s", a["id"], status)
        return a.get("models")
    return a.get("models")


QUOTA_PROBES = (API_BASE + "/me", CHATGPT_API + "/accounts")


def probe_quota(a):
    """Best-effort usage probe; never infer a quota from local counters."""
    if not ensure_fresh(a):
        raise ApiError(503, f"{a['id']}: token unusable ({a.get('last_error', '')})")
    codex = a["type"] == "codex"
    urls = (CHATGPT_API + "/wham/usage", CHATGPT_API + "/me") if codex else QUOTA_PROBES
    out = {"checked_at": now(), "available": False, "sources": {}}
    for u in urls:
        try:
            st, _, body = http_req("GET", u, timeout=15, headers=upstream_headers(a))
        except Exception as e:
            out["sources"][u] = {"error": str(e)[:150]}
            continue
        if st == 200:
            try:
                data = json.loads(body)
            except ValueError:
                data = None
            out["sources"][u] = {"status": st, "data": data}
            out["available"] |= bool(data)
        else:
            text = body[:2000].decode("utf-8", "replace")
            out["sources"][u] = {"status": st, "error": err_message(text) or text[:150]}
    if codex:
        out["summary"] = codex_quota_summary(out["sources"])
    with LOCK:
        a["quota"] = out
        save_state()
    log.info("quota probe %s: available=%s", a["id"], out["available"])
    return out


def codex_quota_summary(sources):
    """Compact display fields from wham/usage (rate limits, credits, models) + /me."""
    rl = full = prof = None
    for s in sources.values():
        d = s.get("data")
        if s.get("status") != 200 or not isinstance(d, dict):
            continue
        if isinstance(d.get("rate_limit"), dict):
            full, rl = d, d["rate_limit"]
        elif d.get("object") == "user":
            prof = d
    if not rl:
        return None

    def win(w):
        w = w or {}
        return {"used_percent": w.get("used_percent"), "reset_at": w.get("reset_at"),
                "window_seconds": w.get("limit_window_seconds")}

    out = {"plan": full.get("plan_type"), "limit_reached": rl.get("limit_reached"),
           "allowed": rl.get("allowed"),
           "primary": win(rl.get("primary_window")), "secondary": win(rl.get("secondary_window")),
           "credits_balance": (full.get("credits") or {}).get("balance"),
           "models_unavailable": sorted(m for m, v in (full.get("model_usage") or {}).items()
                                        if isinstance(v, dict) and v.get("available") is False),
           "models": [{"id": m, "available": v["available"], "available_at": v.get("available_at")}
                      for m, v in sorted((full.get("model_usage") or {}).items())
                      if isinstance(v, dict) and isinstance(v.get("available"), bool)],
           "spend_reached": bool((full.get("spend_control") or {}).get("reached")),
           "reset_credits": (full.get("rate_limit_reset_credits") or {}).get("available_count") or 0}
    if prof:
        phone = prof.get("phone_number") or ""
        out["profile"] = {"name": prof.get("name"), "country": prof.get("country"),
                          "region": prof.get("region"), "created": prof.get("created"),
                          "email_domain_type": prof.get("email_domain_type"),
                          "phone": phone[:3] + "****" + phone[-4:] if len(phone) > 7 else phone}
    return out


def new_account(t, client_id, device=None, acct_id=None, *, account_type="siwc"):
    if not isinstance(t, dict) or any(not isinstance(t.get(k), str) or not t[k]
                                      for k in ("access_token", "refresh_token")):
        raise ApiError(400, "tokens.access_token and tokens.refresh_token required")
    if not isinstance(client_id, str) or not client_id:
        raise ApiError(400, "client_id (oaiapp_...) required for SIWC")
    if acct_id is not None and (not isinstance(acct_id, str) or not acct_id.strip()):
        raise ApiError(400, "id must be a non-empty string")
    a = {
        "type": account_type,
        "client_id": client_id,
        "tokens": {k: t[k] for k in TOKEN_FIELDS if k in t},
        "expires_at": token_expiry(t),
        "status": "ok",
        "cooldown_until": 0,
        "last_error": "",
        "last_refresh": now(),
        "models": [],
        "models_fetched_at": 0,
        "requests": 0,
        "successes": 0,
        "failures": 0,
    }
    refresh_identity(a)
    if account_type == "codex":
        if not a.get("account_id"):
            raise ApiError(400, "Codex id_token missing chatgpt_account_id")
        unique_key = "account_id"  # Codex accounts share the same OAuth client ID.
    else:
        a["device"] = device or str(uuid.uuid4())
        unique_key = "client_id"
    with LOCK:
        ids = {x["id"] for x in STATE["accounts"]}
        if acct_id in ids:
            raise ApiError(409, f"account ID already exists: {acct_id}")
        for x in STATE["accounts"]:
            if x["type"] == account_type and x.get(unique_key) == a[unique_key]:
                raise ApiError(409, f"account already added: {x['id']}")
        if acct_id is None:
            n = 1
            while f"acct{n}" in ids:
                n += 1
            acct_id = f"acct{n}"
        a["id"] = acct_id
        STATE["accounts"].append(a)
        save_state()
    log.info("account added: %s (%s)", acct_id, account_type)
    return a


def import_account(body):
    t = body.get("tokens") if isinstance(body.get("tokens"), dict) else body
    account_type = validate_type(body.get("type", t.get("type", "siwc")))
    cid = CODEX_CLIENT_ID if account_type == "codex" else body.get("client_id") or t.get("client_id")
    a = new_account(t, cid, body.get("device"), body.get("id"), account_type=account_type)
    fetch_models(a)
    return {"ok": True, "account": acct_summary(a)}


# ---------------------------------------------------------------- headless login

def login_new(account_type="siwc"):
    validate_type(account_type)
    verifier = b64url(secrets.token_bytes(32))
    challenge = b64url(hashlib.sha256(verifier.encode()).digest())
    state = b64url(secrets.token_bytes(16))
    params = {"response_type": "code", "state": state, "code_challenge": challenge,
              "code_challenge_method": "S256"}
    device = None
    if account_type == "codex":
        authorize, redirect = CODEX_AUTHORIZE_URL, CODEX_REDIRECT_URI
        params.update(client_id=CODEX_CLIENT_ID, scope="openid email profile offline_access",
                      prompt="login", id_token_add_organizations="true", codex_cli_simplified_flow="true")
    else:
        authorize, redirect = AUTHORIZE_URL, REDIRECT_URI
        device = str(uuid.uuid4())
        params.update(client_id="dynamic_agent_client", agent_name_hint="pi",
                      ext_agent_host_id="urn:uuid:" + device, resource=RESOURCE,
                      scope=SCOPE, nonce=b64url(secrets.token_bytes(16)))
    params["redirect_uri"] = redirect
    url = authorize + "?" + urllib.parse.urlencode(params)
    with LOCK:
        pend = STATE["pending_logins"]
        for s in [s for s, v in pend.items() if now() - v.get("created_at", 0) > LOGIN_TTL]:
            pend.pop(s, None)
        pend[state] = {"type": account_type, "verifier": verifier, "device": device, "created_at": now()}
        save_state()
    return {
        "authorize_url": url, "type": account_type, "redirect_uri": redirect,
        "state": state, "device": device,
        "instructions": (f"Open authorize_url in a browser on your machine. After consent the browser "
                         f"jumps to {redirect}?... — it need not load. Copy the full address-bar URL "
                         'and POST it as {"callback_url": "..."} to /login/submit (within 15 min).'),
    }


def login_submit(callback_url, replace_id=None):
    if not isinstance(callback_url, str) or not callback_url.strip():
        raise ApiError(400, "callback_url required")
    try:
        q = urllib.parse.parse_qs(urllib.parse.urlparse(callback_url.strip()).query)
    except ValueError:
        raise ApiError(400, "invalid callback_url") from None
    code = (q.get("code") or [None])[0]
    state = (q.get("state") or [None])[0]
    if not code or not state:
        raise ApiError(400, "callback_url must contain code and state query params")
    with LOCK:
        pend = STATE["pending_logins"]
        pending = pend.get(state)
        if not pending or now() - pending.get("created_at", 0) > LOGIN_TTL:
            raise ApiError(400, "unknown or expired state; start again with /login/new")
        # The stored PKCE state binds the callback to its flow, not a caller-supplied type.
        account_type = pending.get("type", "siwc")
        codex = account_type == "codex"
        cid = CODEX_CLIENT_ID if codex else (q.get("client_id") or [None])[0]
        if not cid:
            raise ApiError(400, "callback_url missing issued client_id (oaiapp_...)")
        pend.pop(state)
        save_state()
    form = {"grant_type": "authorization_code", "client_id": cid, "code": code,
            "code_verifier": pending["verifier"], "redirect_uri": CODEX_REDIRECT_URI if codex else REDIRECT_URI}
    if not codex:
        form["resource"] = RESOURCE
    try:
        status, _, body = http_req("POST", CODEX_TOKEN_URL if codex else TOKEN_URL, form=form)
    except (OSError, urllib.error.URLError) as e:
        raise ApiError(502, f"token endpoint unreachable: {e}") from None
    if status != 200:
        raise ApiError(502, f"token exchange failed ({status}); start again with /login/new")
    try:
        t = json.loads(body)
    except ValueError:
        raise ApiError(502, "invalid token endpoint response") from None
    a = (replace_account_tokens(replace_id, t, cid, pending.get("device"), account_type)
         if replace_id else new_account(t, cid, pending.get("device"), account_type=account_type))
    fetch_models(a)
    return {"ok": True, "account": acct_summary(a)}


def replace_account_tokens(acct_id, t, client_id, device, account_type):
    """In-place token swap for automated relogin; keeps id, counters and quota."""
    tmp = {"tokens": {k: t[k] for k in TOKEN_FIELDS if k in t}}
    refresh_identity(tmp)
    with LOCK:
        a = next((x for x in STATE["accounts"] if x["id"] == acct_id), None)
        if a is None:
            raise ApiError(404, f"account not found: {acct_id}")
        if a["type"] != account_type:
            raise ApiError(409, "relogin type mismatch")
        same = (tmp.get("account_id") and tmp.get("account_id") == a.get("account_id")) or \
               (tmp.get("email") and tmp.get("email") == a.get("email"))
        if not same:
            raise ApiError(409, "relogin identity does not match account")
        a["tokens"] = tmp["tokens"]
        a["client_id"] = client_id
        if account_type != "codex":
            a["device"] = device or a.get("device") or str(uuid.uuid4())
        a["expires_at"] = token_expiry(t)
        a["status"] = "ok"
        a["cooldown_until"] = 0
        a["last_error"] = ""
        a["last_refresh"] = now()
        a.pop("relogin_next_at", None)
        a.pop("relogin_attempts", None)
        refresh_identity(a)
        save_state()
    log.info("account relogin: %s (%s)", acct_id, account_type)
    return a


# ---------------------------------------------------------------- upstream inference

def sse_events(resp, forward=None):
    done = False
    lines = iter(resp)
    while True:
        # Catch read errors only. A downstream disconnect isn't an upstream failure.
        try:
            raw = next(lines, None)
        except (OSError, IncompleteRead) as e:
            log.warning("upstream stream read error: %s", e)
            # Internal signal only; never add synthetic events to the Responses wire stream.
            yield {"type": "error", "error": {"message": "upstream stream interrupted"}}
            return
        if raw is None:
            return
        if raw.startswith(b"data:"):
            data = raw[5:].strip()
            if data == b"[DONE]":
                if forward is None:
                    return
                done = True
            else:
                try:
                    event = json.loads(data)
                except ValueError:
                    event = None
                if isinstance(event, dict):
                    # Account for a terminal error before the client can retry it.
                    yield event
        if forward is not None:
            forward.write(raw)  # Preserve comments, event names, payloads and line endings.
            if raw in (b"\n", b"\r\n"):
                forward.flush()
                if done:
                    return


def account_order(session, model=None):
    with LOCK:
        full = STATE["accounts"]
        if not full:
            raise ApiError(503, "no accounts configured; use /login/new or /accounts/import",
                           "no_accounts")
        if session is not None:
            return ROUTES.order(session, full, model)
        # No session hint: retain the legacy Codex-first, sticky-within-type policy.
        anchor = full[STATE.get("rr_index", 0) % len(full)]
        order = []
        for kind in ("codex", "siwc"):
            group = [a for a in full if a["type"] == kind]
            j = next((k for k, a in enumerate(group) if a is anchor), 0)
            order.extend(group[j:] + group[:j])
        return order


class TrackedResponse:
    """Transfer the HTTP request's load to the reader until SSE/JSON consumption ends."""

    def __init__(self, resp, routes, session, acct_id):
        self.resp = resp
        self.routes = routes
        self.session = session
        self.acct_id = acct_id

    def __iter__(self):
        return iter(self.resp)

    def __getattr__(self, name):
        return getattr(self.resp, name)

    def close(self):
        with LOCK:
            routes, self.routes = self.routes, None
        if routes is not None:
            try:
                self.resp.close()
            finally:
                with LOCK:
                    routes.track(self.session, self.acct_id, -1)


def open_upstream(payload, session=None, *, compact=False):
    if session is None:
        session = session_route(payload)
    order = account_order(session, payload.get("model"))
    single = session is not None and session.single_attempt
    if not compact and "reasoning_effort" in payload:
        payload = dict(payload)
        effort = payload.pop("reasoning_effort")
        if effort:
            reasoning = payload.get("reasoning")
            payload["reasoning"] = dict(reasoning if isinstance(reasoning, dict) else {}, effort=effort)
    # Keep large multimodal bodies compact and reuse the same bytes for retries.
    data = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    last_err = "no usable accounts (all disabled or cooling down)"
    tried = 0
    while order:
        with LOCK:
            # A failed attempt can outlast a concurrent reservation. Re-rank only untried accounts.
            if session and ROUTES.owns(session) and session.account_id != order[0]["id"]:
                current_ids = {id(a) for a in STATE["accounts"]}
                remaining = [a for a in order if id(a) in current_ids]
                order = ROUTES.order(session, remaining, payload.get("model"))
                if not order:
                    break
            a = order.pop(0)
            if not available(a, now(), payload.get("model")) or not any(x is a for x in STATE["accounts"]):
                continue
        if not (a.get("tokens") or {}).get("access_token") and not (a.get("tokens") or {}).get("refresh_token"):
            continue
        if single and (not a["tokens"].get("access_token") or a.get("expires_at", 0) <= now() + REFRESH_MARGIN):
            continue
        for attempt in (1, 2):
            if not ensure_fresh(a) or not a["tokens"].get("access_token"):
                if not compact and not (session and session.upstream):
                    last_err = f"{a['id']}: token unusable"
                break
            tried += 1
            headers = upstream_headers(a)
            headers.update({"Content-Type": "application/json",
                            "Accept": "application/json" if compact else "text/event-stream"})
            base = CODEX_API if a["type"] == "codex" else API_BASE
            resp = None
            with LOCK:
                routes = ROUTES
                routes.track(session, a["id"], 1)
            try:
                req = urllib.request.Request(base + ("/responses/compact" if compact else "/responses"), data=data,
                                             headers=headers, method="POST")
                resp = upstream_open(req, timeout=UPSTREAM_TIMEOUT)
            except urllib.error.HTTPError as e:
                with e:
                    if 300 <= e.code < 400:
                        raise ApiError(502, "upstream redirect refused", "upstream_error") from None
                    if single:
                        raise ApiError(e.code if 400 <= e.code <= 599 else 502,
                                       "single upstream attempt rejected", "upstream_error") from None
                    try:
                        body = e.read().decode("utf-8", "replace")
                    except (OSError, IncompleteRead):
                        body = "upstream error body truncated"
                code = e.code
                # Compact errors can echo opaque inputs. Never log or return their bodies.
                msg = f"upstream compact HTTP {code}" if compact else err_message(body) or body[:300]
                if compact and code not in (401, 403, 429):
                    if code >= 500:
                        note_failure(a, session=session)
                    raise ApiError(code if 400 <= code <= 599 else 502, msg, "upstream_error")
                log.warning("upstream %s on %s (model=%s): %s",
                            code, a["id"], payload.get("model"), msg[:300])
                if code == 413:
                    # Request size is not an account failure. Don't resend or break affinity.
                    raise ApiError(413, msg or "upstream body too large", "upstream_error")
                if code == 401 and attempt == 1:
                    if refresh_account(a, force=True, stale_token=headers["Authorization"][7:]):
                        continue
                    last_err = f"{a['id']}: 401, refresh failed"
                    break
                if code == 429:
                    try:
                        info = json.loads(body)
                    except (ValueError, RecursionError):
                        info = {}
                    secs = limit_delay(e.headers.get("Retry-After"), info.get("error") if isinstance(info, dict) else None)
                    set_cooldown(a, secs, f"429: {msg}")
                elif code == 403:
                    set_cooldown(a, 120, f"403: {msg}")
                elif code == 400 and (secs := quota_cooldown(body)):
                    set_cooldown(a, secs, f"400 quota: {msg}")
                elif code == 400:
                    with LOCK:
                        a["last_error"] = f"400: {msg}"[:500]
                        a["failures"] = a.get("failures", 0) + 1
                        save_state()
                    raise ApiError(code, msg, "upstream_error")
                elif code >= 500:
                    set_cooldown(a, 30, f"{code}: {msg}")
                else:
                    set_cooldown(a, 60, f"{code}: {msg}")
                last_err = f"{a['id']}: {code} {msg}"
                break
            except (urllib.error.URLError, OSError, TimeoutError) as e:
                if single or compact:
                    if not single:
                        note_failure(a, session=session)
                    raise ApiError(502, "upstream connection failed", "upstream_error") from e
                set_cooldown(a, 15, f"network: {e}")
                last_err = f"{a['id']}: network {e}"
                break
            finally:
                if resp is None:
                    with LOCK:
                        routes.track(session, a["id"], -1)
            resp = TrackedResponse(resp, routes, session, a["id"])
            # After a response opens, local bookkeeping errors must never replay the POST.
            try:
                with LOCK:
                    a["requests"] = a.get("requests", 0) + 1
                    for i, current in enumerate(STATE["accounts"]):
                        if current is a:
                            if session is None:
                                STATE["rr_index"] = i
                            elif ROUTES.owns(session):
                                ROUTES.bind(session, a["id"])
                            break
                    save_state()
                capture_limits(a, resp.headers)
            except Exception:
                resp.close()
                raise
            return a, resp
    if tried and (compact or (session and session.upstream)):
        last_err = "upstream request failed"
    raise ApiError(502 if tried else 503, last_err, "upstream_error")


def map_usage(u):
    if not u:
        return None
    out = {"prompt_tokens": u.get("input_tokens", 0),
           "completion_tokens": u.get("output_tokens", 0),
           "total_tokens": u.get("total_tokens", 0)}
    od = u.get("output_tokens_details") or {}
    if od.get("reasoning_tokens") is not None:
        out["completion_tokens_details"] = {"reasoning_tokens": od["reasoning_tokens"]}
    idd = u.get("input_tokens_details") or {}
    if idd.get("cached_tokens") is not None:
        out["prompt_tokens_details"] = {"cached_tokens": idd["cached_tokens"]}
    return out


# ---------------------------------------------------------------- chat translation

def messages_to_items(messages):
    items = []
    for m in messages:
        if not isinstance(m, dict):
            raise ApiError(400, "each message must be an object")
        role = m.get("role")
        content = m.get("content")
        if role in ("tool", "function"):
            out = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)
            items.append({"type": "function_call_output",
                          "call_id": m.get("tool_call_id") or m.get("name"),
                          "output": out})
            continue
        if role == "assistant" and m.get("tool_calls"):
            if content:
                items.append({"role": "assistant",
                              "content": content if isinstance(content, str) else "".join(
                                  p.get("text", "") for p in content if isinstance(p, dict))})
            for tc in m["tool_calls"]:
                fn = tc.get("function", {})
                items.append({"type": "function_call",
                              "call_id": tc.get("id"),
                              "name": fn.get("name"),
                              "arguments": fn.get("arguments", "")})
            continue
        if isinstance(content, list):
            parts = []
            for p in content:
                if not isinstance(p, dict):
                    continue
                t = p.get("type")
                if t == "text":
                    parts.append({"type": "input_text", "text": p.get("text", "")})
                elif t == "image_url":
                    image = p.get("image_url")
                    if isinstance(image, str):
                        image = {"url": image}
                    if not isinstance(image, dict) or not isinstance(image.get("url"), str) or not image["url"]:
                        raise ApiError(400, "image_url.url is required")
                    part = {"type": "input_image", "image_url": image["url"]}
                    if "detail" in image:
                        if image["detail"] not in ("auto", "low", "high", "original"):
                            raise ApiError(400, "invalid image_url.detail")
                        part["detail"] = image["detail"]
                    parts.append(part)
                elif t == "input_audio":
                    audio = p.get("input_audio")
                    if role != "user" or not isinstance(audio, dict) or audio.get("format") not in ("wav", "mp3"):
                        raise ApiError(400, "user input_audio requires format wav or mp3")
                    data = audio.get("data")
                    if not isinstance(data, str) or not data:
                        raise ApiError(400, "input_audio.data is required")
                    try:
                        base64.b64decode(data, validate=True)
                    except ValueError:
                        raise ApiError(400, "input_audio.data must be base64") from None
                    mime = "audio/wav" if audio["format"] == "wav" else "audio/mpeg"
                    parts.append({"type": "input_audio", "audio_url": f"data:{mime};base64,{data}"})
            items.append({"role": role, "content": parts})
        else:
            items.append({"role": role, "content": content or ""})
    return items


def chat_text_options(body):
    text = {}
    verbosity = body.get("verbosity")
    if verbosity is not None:
        if verbosity not in ("low", "medium", "high"):
            raise ApiError(400, "invalid verbosity")
        text["verbosity"] = verbosity
    fmt = body.get("response_format")
    if fmt is not None:
        if not isinstance(fmt, dict) or fmt.get("type") not in ("text", "json_object", "json_schema"):
            raise ApiError(400, "invalid response_format")
        target = {"type": fmt["type"]}
        if fmt["type"] == "json_schema":
            spec = fmt.get("json_schema")
            if (not isinstance(spec, dict) or not isinstance(spec.get("name"), str)
                    or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", spec["name"])
                    or not isinstance(spec.get("schema"), dict)
                    or (spec.get("strict") is not None and not isinstance(spec["strict"], bool))
                    or ("description" in spec and not isinstance(spec["description"], str))):
                raise ApiError(400, "invalid response_format.json_schema")
            target.update({k: spec[k] for k in ("name", "schema", "strict", "description") if k in spec})
        text["format"] = target
    return text


def convert_tools(tools):
    out = []
    for t in tools:
        if isinstance(t, dict) and t.get("type") == "function" and "function" in t:
            f = t["function"]
            item = {"type": "function", "name": f.get("name"),
                    "description": f.get("description", ""),
                    "parameters": f.get("parameters") or {"type": "object", "properties": {}}}
            if "strict" in f:
                item["strict"] = f["strict"]
            out.append(item)
        else:
            out.append(t)
    return out


def convert_tool_choice(tc):
    if isinstance(tc, dict) and tc.get("type") == "function" and "function" in tc:
        return {"type": "function", "name": tc["function"].get("name")}
    return tc


def finalize_from_response(model, ro):
    text, tool_calls, reasoning = [], [], []
    for item in ro.get("output", []):
        t = item.get("type")
        if t == "message":
            for c in item.get("content", []):
                if c.get("type") == "output_text" and c.get("text"):
                    text.append(c["text"])
        elif t == "function_call":
            tool_calls.append({"id": item.get("call_id") or item.get("id"),
                               "type": "function",
                               "function": {"name": item.get("name", ""),
                                            "arguments": item.get("arguments", "")}})
        elif t == "reasoning":
            for s in item.get("summary", []) or []:
                if s.get("text"):
                    reasoning.append(s["text"])
    msg = {"role": "assistant", "content": "".join(text) if text else None}
    if tool_calls:
        msg["tool_calls"] = tool_calls
    if reasoning:
        msg["reasoning_content"] = "\n\n".join(reasoning)
    finish = "tool_calls" if tool_calls else "stop"
    if ro.get("status") == "incomplete":
        finish = "length"
    out = {"id": "chatcmpl-" + uuid.uuid4().hex, "object": "chat.completion",
           "created": int(ro.get("created_at") or now()), "model": model,
           "choices": [{"index": 0, "message": msg, "finish_reason": finish}]}
    u = map_usage(ro.get("usage"))
    if u:
        out["usage"] = u
    return out


def aggregate_chat(model, resp, *, require_terminal=False):
    """Non-stream client: consume upstream SSE, build one OpenAI chat.completion."""
    text, reasoning, fc = [], [], {}
    completed = failed = None
    try:
        for ev in sse_events(resp):
            t = ev.get("type", "")
            if t == "response.output_text.delta":
                text.append(ev.get("delta", ""))
            elif t == "response.reasoning_summary_text.delta":
                reasoning.append(ev.get("delta", ""))
            elif t == "response.output_item.done":
                it = ev.get("item", {})
                if it.get("type") == "function_call":
                    fc[it.get("id")] = it
            elif t in ("response.completed", "response.incomplete"):
                completed = ev.get("response", {})
            elif t in ("response.failed", "error"):
                failed = ev
    finally:
        try:
            resp.close()
        except Exception:
            pass
    if completed is not None:
        return finalize_from_response(model, completed)
    if failed is not None:
        raise ApiError(502, extract_err(failed), "upstream_error")
    if (text or fc) and not require_terminal:
        msg = {"role": "assistant", "content": "".join(text) or None}
        if fc:
            msg["tool_calls"] = [{"id": it.get("call_id") or i, "type": "function",
                                  "function": {"name": it.get("name", ""),
                                               "arguments": it.get("arguments", "")}}
                                 for i, it in fc.items()]
        if reasoning:
            msg["reasoning_content"] = "".join(reasoning)
        return {"id": "chatcmpl-" + uuid.uuid4().hex, "object": "chat.completion",
                "created": int(now()), "model": model,
                "choices": [{"index": 0, "message": msg,
                             "finish_reason": "tool_calls" if fc else "stop"}]}
    raise ApiError(502, "upstream stream ended without response.completed", "upstream_error")


def stream_chat(handler, model, resp, include_usage, acct=None, session=None):
    """Stream client: translate upstream SSE into OpenAI chat.completion.chunk SSE."""
    cid = "chatcmpl-" + uuid.uuid4().hex
    created = int(now())
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Connection", "close")
    handler.end_headers()
    handler.close_connection = True

    def chunk(delta, finish=None, usage=None):
        c = {"id": cid, "object": "chat.completion.chunk", "created": created,
             "model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        if usage is not None:
            c["usage"] = usage
        handler.sse_write(c)

    chunk({"role": "assistant", "content": ""})
    tc_index, tc_args_seen = {}, {}
    completed = failed = None
    try:
        for ev in sse_events(resp):
            t = ev.get("type", "")
            if t == "response.output_text.delta":
                if ev.get("delta"):
                    chunk({"content": ev["delta"]})
            elif t == "response.reasoning_summary_text.delta":
                if ev.get("delta"):
                    chunk({"reasoning_content": ev["delta"]})
            elif t == "response.output_item.added":
                it = ev.get("item", {})
                if it.get("type") == "function_call":
                    iid = it.get("id")
                    idx = len(tc_index)
                    tc_index[iid] = idx
                    tc_args_seen[iid] = False
                    chunk({"tool_calls": [{"index": idx, "id": it.get("call_id") or iid,
                                           "type": "function",
                                           "function": {"name": it.get("name", ""),
                                                        "arguments": ""}}]})
            elif t == "response.function_call_arguments.delta":
                iid = ev.get("item_id")
                if iid in tc_index and ev.get("delta"):
                    tc_args_seen[iid] = True
                    chunk({"tool_calls": [{"index": tc_index[iid],
                                           "function": {"arguments": ev["delta"]}}]})
            elif t == "response.output_item.done":
                it = ev.get("item", {})
                if it.get("type") == "function_call":
                    iid = it.get("id")
                    if iid not in tc_index:
                        idx = len(tc_index)
                        tc_index[iid] = idx
                        chunk({"tool_calls": [{"index": idx, "id": it.get("call_id") or iid,
                                               "type": "function",
                                               "function": {"name": it.get("name", ""),
                                                            "arguments": it.get("arguments", "")}}]})
                    elif not tc_args_seen.get(iid) and it.get("arguments"):
                        chunk({"tool_calls": [{"index": tc_index[iid],
                                               "function": {"arguments": it["arguments"]}}]})
            elif t in ("response.completed", "response.incomplete"):
                completed = ev.get("response", {})
            elif t in ("response.failed", "error"):
                failed = ev
    finally:
        try:
            resp.close()
        except Exception:
            pass
    if completed is None:
        err_msg = extract_err(failed) if failed is not None else ""
        if failed is not None:
            log.error("upstream failed mid-stream: %s", err_msg)
        else:
            log.error("upstream stream ended without response.completed")
        if acct is not None:
            note_failure(acct, quota_cooldown(err_msg), err_msg, session)
    elif acct is not None:
        note_success(acct)
    usage = map_usage((completed or {}).get("usage"))
    # Mirror finalize_from_response: truncation is "length"; a failed or cut-off
    # stream must not look like a normal completion (Pi maps unknown reasons to error).
    if completed is not None and completed.get("status") == "incomplete":
        finish = "length"
    elif completed is None:
        finish = "error"
    else:
        finish = "tool_calls" if tc_index else "stop"
    chunk({}, finish=finish)
    if include_usage and usage:
        handler.sse_write({"id": cid, "object": "chat.completion.chunk", "created": created,
                           "model": model, "choices": [], "usage": usage})
    handler.wfile.write(b"data: [DONE]\n\n")
    handler.wfile.flush()


# ---------------------------------------------------------------- admin UI

ADMIN_HTML = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>SIWC 网关管理</title>
<style>
:root{color-scheme:dark;--bg:#0b1220;--surface:#131e30;--line:#283952;--ink:#e4edf9;--muted:#a0b1c8;--blue:#80bcff;--green:#80e4ae;--red:#ffabab}
*{box-sizing:border-box}
body{font:14px/1.55 system-ui,"Microsoft YaHei",sans-serif;background:var(--bg);color:var(--ink);margin:0 auto;padding:clamp(14px,3vw,34px);max-width:1220px}
h1,h2,h3,p{margin:0}h1{font-size:clamp(24px,4vw,36px);letter-spacing:-.03em}h2{font-size:18px}h3{font-size:16px}
.hero,.card{border:1px solid var(--line);border-radius:14px;padding:16px;background:var(--surface);min-width:0}
.hero{background:linear-gradient(115deg,#142e50,#201c38);padding:clamp(16px,4vw,30px);margin-bottom:12px}
.kicker{color:var(--blue);font-size:11px;letter-spacing:.14em;font-weight:700}.meta{margin-top:6px}
.section-head{display:flex;justify-content:space-between;align-items:baseline;gap:8px;margin:24px 0 10px}
.row{display:flex;flex-wrap:wrap;gap:8px;align-items:center}.grow{flex:1;min-width:0}.stack>*+*{margin-top:10px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,335px),1fr));gap:12px}
.overview{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin:8px 0}.overview:empty{display:none}
.tile{padding:10px 14px}.tile b{display:block;font-size:21px}
.account{border-top:3px solid #528ded}.account[data-type="codex"]{border-top-color:#a68af5}
.identity h3,.identity p,.facts dd{overflow-wrap:anywhere}
.badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:12px;background:#283750;color:#c5d3e5;white-space:nowrap}
.badge.relogin{background:#5a3a1e;color:#ffd9a0}
.siwc{background:#183b63;color:#a5d2ff}.codex{background:#392c60;color:#dcc9ff}.plan{background:#203d46;color:#a5e1df}
.ok{background:#193c31;color:var(--green)}.cool{background:#43371c;color:#ffda8f}.expired{background:#482734;color:var(--red)}
.facts{display:grid;grid-template-columns:minmax(85px,auto) minmax(0,1fr);gap:5px 10px;margin:0;font-size:13px}
.facts dt{color:var(--muted)}.facts dd{margin:0}.mono,code,textarea{font-family:ui-monospace,Consolas,monospace}
.stats{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));background:#0e1728;border-radius:9px;padding:8px;text-align:center}
.stats b{display:block;font-size:16px;color:var(--ink);overflow-wrap:anywhere}
button,.button{background:#2d60a9;color:#fff;border:1px solid transparent;border-radius:8px;padding:6px 11px;cursor:pointer;font:inherit;text-decoration:none}
button:hover,.button:hover{background:#3877ca}button:disabled{opacity:.55;cursor:wait}
button.ghost,.button.ghost{background:#22334c}button.ghost:hover,.button.ghost:hover{background:#304969}
button.danger{background:transparent;border-color:#654252;color:var(--red)}button.danger:hover{background:#482734}
input,textarea,select{background:#0b1424;color:var(--ink);border:1px solid var(--line);border-radius:8px;padding:7px 9px;font:inherit;max-width:100%}
textarea{display:block;width:100%;resize:vertical}#key{flex:1;min-width:min(100%,220px)}
:focus-visible{outline:2px solid var(--blue);outline-offset:2px}
.kv{color:var(--muted);font-size:12px}.err{color:var(--red);font-size:12px;overflow-wrap:anywhere}
.msg{font-size:13px;overflow-wrap:anywhere}.msg.good{color:var(--green)}.msg.bad{color:var(--red)}#msg:not(:empty){margin:8px 0}
.quota{border-top:1px solid var(--line);padding-top:8px}.quota summary{cursor:pointer}
.quota-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:10px;margin:8px 0}
.win{background:#0b1424;border:1px solid var(--line);border-radius:10px;padding:10px 12px}
.win h4{margin:0 0 8px;font-size:13px;font-weight:600;color:var(--ink);display:flex;justify-content:space-between;gap:8px}
.win h4 b{color:var(--blue)}
.bar{height:8px;border-radius:999px;background:#22334c;overflow:hidden}
.bar i{display:block;height:100%;background:var(--green);border-radius:999px;transition:width .4s}
.bar i.warn{background:#ffda8f}.bar i.hot{background:var(--red)}
.win p{margin:8px 0 0}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin:6px 0}
.chip{display:inline-block;padding:2px 9px;border-radius:999px;font-size:12px;background:#22334c;color:var(--muted);border:1px solid var(--line)}
.chip.ok{background:#193c31;color:var(--green);border-color:transparent}
.chip.hot{background:#482734;color:var(--red);border-color:transparent}
.profline{margin:6px 0}.quota .raw{margin-top:6px}
pre{background:#0b1424;padding:8px;border-radius:6px;overflow:auto;font-size:12px;max-height:220px}
.table-card{overflow:auto;padding:0}table{border-collapse:collapse;width:100%;font-size:13px}
td,th{padding:8px 12px;text-align:left}th{color:var(--muted);background:#17253b}tbody tr+tr{border-top:1px solid var(--line)}
code{background:#0b1424;padding:2px 5px;border-radius:4px;font-size:12px}
@media(max-width:500px){.identity{flex-basis:100%}.tile{padding:8px 10px}}
</style>
</head>
<body>
<header class="hero">
  <p class="kicker">TAILSCALE · API GATEWAY</p>
  <h1>SIWC 网关管理</h1>
  <p class="kv meta" id="meta">SIWC / Codex OAuth · OpenAI 兼容 API</p>
</header>
<div id="keybar" class="card row">
  <label for="key" class="kv">API Key</label>
  <input id="key" type="password" autocomplete="off" placeholder="服务器上用 key 命令查询">
  <button onclick="saveKey()">保存</button>
  <button class="ghost" onclick="load()">刷新</button>
  <label class="kv"><input type="checkbox" id="auto" checked> 自动刷新 · 10s</label>
  <span id="keystat" class="kv" role="status"></span>
</div>
<div id="msg" class="msg" role="status"></div>
<div class="section-head"><h2>账号池</h2><span class="kv">轮换 · 自动续期</span></div>
<div id="overview" class="overview"></div>
<div id="accounts" class="grid"><p class="card kv">鉴权后查看账号。</p></div>
<div class="section-head"><h2>事件</h2><span class="kv">自动重登 / 审计留存 · 最近 20 条</span></div>
<div id="events" class="card kv">鉴权后查看事件。</div>
<div class="section-head"><h2>添加账号</h2><span class="kv">浏览器授权 · 15 分钟有效</span></div>
<div class="card stack">
  <div class="row">
    <label for="acct-type">账号类型</label>
    <select id="acct-type" onchange="setLoginType()"><option value="siwc">SIWC</option><option value="codex">Codex OAuth</option></select>
    <button id="login-new" onclick="loginNew()">① 生成授权链接</button>
  </div>
  <p class="kv" id="loginhint"></p>
  <div id="authurl" class="stack" hidden>
    <textarea id="aurl" rows="2" aria-label="授权链接" readonly></textarea>
    <div class="row">
      <a id="open-auth" class="button ghost" target="_blank" rel="noopener noreferrer">打开授权页</a>
      <button class="ghost" onclick="copyUrl()">复制授权链接</button>
    </div>
  </div>
  <textarea id="cburl" rows="2" aria-label="完整回调地址" autocomplete="off" spellcheck="false"></textarea>
  <div class="row"><button id="login-submit" onclick="loginSubmit()">③ 提交回调入库</button><span id="loginmsg" class="msg" role="status"></span></div>
</div>
<div class="section-head"><h2>模型目录</h2><span class="kv">可用账号的缓存目录 · 去重</span></div>
<div class="card table-card"><table id="models">
  <thead><tr><th>模型</th><th>名称</th><th>上下文</th><th>最大</th><th>推理档位</th><th>套餐</th></tr></thead>
  <tbody id="modelrows"><tr><td colspan="6" class="kv">鉴权后查看模型。</td></tr></tbody>
</table></div>
<div class="section-head"><h2>常驻代理</h2><span class="kv">免 SSH 隧道</span></div>
<div class="card kv" id="proxyinfo">可选服务，默认仅本机可用。</div>
<script>
const $=id=>document.getElementById(id);
const params=new URLSearchParams(location.search);
let KEY=params.get("key")||localStorage.getItem("siwc_key")||"";
let DATA=null,OFF=0,REV=0;
const BUSY=new Set();
if(KEY){$("key").value=KEY;localStorage.setItem("siwc_key",KEY);}
if(params.has("key")){params.delete("key");history.replaceState(null,"",location.pathname+(params.size?"?"+params:"")+location.hash);}
$("key").addEventListener("keydown",e=>{if(e.key==="Enter")saveKey();});
function saveKey(){
  const key=$("key").value.trim();
  if(KEY!==key){KEY=key;localStorage.setItem("siwc_key",KEY);clearData();setLoginType();msg("");}
  load();
}
function esc(s){return String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));}
async function api(path,method="GET",body){
  if(!KEY)throw new Error("请先输入 API Key");
  const opt={method,cache:"no-store",headers:{Authorization:"Bearer "+KEY}};
  if(body!==undefined){opt.headers["Content-Type"]="application/json";opt.body=JSON.stringify(body);}
  const r=await fetch(path,opt),d=await r.json().catch(()=>({}));
  if(!r.ok)throw Object.assign(new Error(d.error?.message||("HTTP "+r.status)),{status:r.status});
  return d;
}
function msg(t,good,id="msg"){$(id).textContent=t;$(id).className="msg "+(good?"good":"bad");}
function fmtDur(s){
  s=Math.max(0,Math.ceil(s));const d=Math.floor(s/86400),h=Math.floor(s/3600)%24,m=Math.floor(s/60)%60;
  return d?`${d} 天 ${h} 小时 ${m} 分`:(h?`${h} 小时 `:"")+(m||h?`${m} 分 `:"")+`${s%60} 秒`;
}
function fmtTime(t){return t?new Date(t*1000).toLocaleString():"—";}
function fmtNum(n){return Number.isFinite(n)?n.toLocaleString():"—";}
function clearData(){
  DATA=null;$("meta").textContent="SIWC / Codex OAuth · OpenAI 兼容 API";$("overview").innerHTML="";
  $("accounts").innerHTML='<p class="card kv">鉴权后查看账号。</p>';
  $("modelrows").innerHTML='<tr><td colspan="6" class="kv">鉴权后查看模型。</td></tr>';
  $("proxyinfo").textContent="可选服务，默认仅本机可用。";
  $("events").textContent="鉴权后查看事件。";
}
async function load(){
  const rev=++REV;
  if(!KEY){$("keystat").textContent="请先输入 API Key";return;}
  try{
    const d=await api("/admin/status");if(rev!==REV)return;
    OFF=d.time-Date.now()/1000;$("keystat").textContent="✓ 已鉴权";render(d);
  }catch(e){if(rev!==REV)return;if(e.status===401)clearData();$("keystat").textContent="连接失败："+e.message;}
}
function winCard(label,w){
  if(!w||!Number.isFinite(w.used_percent))return "";
  const pct=Math.max(0,Math.min(100,w.used_percent));
  const cls=pct>=90?"hot":pct>=60?"warn":"";
  return `<div class="win"><h4><span>${label}</span><b>${pct}%</b></h4>
    <div class="bar"><i class="${cls}" style="width:${pct}%"></i></div>
    <p class="kv">窗口 ${w.window_seconds?fmtDur(w.window_seconds):"—"} · <span data-reset="${w.reset_at||0}"></span></p></div>`;
}
function renderQuota(a,open){
  const q=a.quota,s=q?.summary,headers=a.rate_limits?.headers;
  const viaProbe=q?.available,viaHeaders=headers&&Object.keys(headers).length;
  if(!viaProbe&&!viaHeaders)return `<p class="quota kv">上游未提供额度${q?.checked_at?" · 已探测 "+fmtTime(q.checked_at):""}</p>`;
  const data=viaProbe?q.sources:headers;
  if(!s)return `<details class="quota kv"${open?" open":""}><summary>查看上游额度数据</summary><pre>${esc(JSON.stringify(data,null,2))}</pre>${viaProbe?"探测于 "+fmtTime(q.checked_at):"上游响应头 · "+fmtTime(a.rate_limits.at)}</details>`;
  const chips=[`<span class="chip">${esc(s.plan||a.plan||"套餐未知")}</span>`,
    s.limit_reached?`<span class="chip hot">已达上限</span>`:`<span class="chip ok">额度可用</span>`,
    `<span class="chip">credits ${esc(s.credits_balance??"0")}</span>`];
  if(s.allowed===false)chips.push(`<span class="chip hot">上游禁用</span>`);
  if(s.spend_reached)chips.push(`<span class="chip hot">消费上限</span>`);
  if(s.reset_credits)chips.push(`<span class="chip">重置卡 ${s.reset_credits}</span>`);
  const models=(s.models||[]).map(m=>`<span class="chip ${m.available?"ok":"hot"}"${m.available_at?` title="可用起 ${fmtTime(m.available_at)}"`:""}>${esc(m.id)}${m.available?"":" · 不可用"}</span>`).join("");
  const p=s.profile;
  const prof=p?`<p class="kv profline">${esc(p.name||"—")} · ${esc(p.country||"")}${p.region?" / "+esc(p.region):""} · 注册 ${fmtTime(p.created)}${p.phone?" · "+esc(p.phone):""}${p.email_domain_type?" · 邮箱 "+esc(p.email_domain_type):""}</p>`:"";
  return `<div class="quota">
    <div class="quota-grid">${winCard("5 小时窗口",s.primary)}${winCard("7 天窗口",s.secondary)}</div>
    <div class="chips">${chips.join("")}</div>
    ${models?`<div class="chips">${models}</div>`:""}
    ${prof}
    <details class="kv raw"${open?" open":""}><summary>原始上游数据</summary><pre>${esc(JSON.stringify(data,null,2))}</pre></details>
    <p class="kv">探测于 ${fmtTime(q.checked_at)}${viaHeaders?" · 另有响应头限额":""}</p></div>`;
}
function render(d){
  DATA=d;const codex=d.accounts.filter(a=>a.type==="codex").length;
  const open=new Set([...$("accounts").querySelectorAll("details[open]")].map(el=>el.closest(".account").dataset.account));
  $("meta").textContent=`${d.bind} · 更新于 ${fmtTime(d.time)} · 待完成授权 ${d.pending_logins}`;
  $("overview").innerHTML=`<div class="card tile"><b id="ready-count"></b><span class="kv">可用账号 / 总数</span></div>
    <div class="card tile"><b>${codex}</b><span class="kv">Codex OAuth · SIWC ${d.accounts.length-codex}</span></div>
    <div class="card tile"><b>${d.models.length}</b><span class="kv">模型目录</span></div>`;
  $("accounts").innerHTML=d.accounts.map(a=>{
    const type=a.type==="codex"?"codex":"siwc", disabled=a.status==="disabled", busy=BUSY.has(a.id)?" disabled":"";
    const source={upstream:"上游缓存",siwc:"复用 SIWC",fallback:"内置保底"}[a.models_source];
    return `<article class="card account stack" data-account="${esc(a.id)}" data-type="${type}">
      <div class="row"><div class="identity grow"><h3>${esc(a.email||"邮箱未提供")}</h3><p class="kv mono">${esc(a.id)}</p></div>
        <span class="badge ${type}">${type==="codex"?"Codex":"SIWC"}</span>
        <span class="badge ${a.plan?"plan":""}" title="套餐">${esc(a.plan||"套餐未提供")}</span>
        <span data-health class="badge"></span></div>
      <dl class="facts"><dt>Account ID</dt><dd class="mono">${esc(a.account_id||"未提供")}</dd>
        <dt>Token 到期</dt><dd><b data-exp title="${fmtTime(a.expires_at)}"></b></dd>
        <dt>最近续期</dt><dd>${fmtTime(a.last_refresh)}</dd>
        <dt>模型目录</dt><dd>${fmtNum(a.models_count)}${source?" · "+source:""}</dd></dl>
      <div class="stats kv" title="活跃：近 5 分钟使用或仍在推理。同一会话在本账号内去重。"><div><b>${fmtNum(a.active_sessions)}</b>活跃会话</div><div><b>${fmtNum(a.bound_sessions)}</b>绑定合计</div><div><b>${fmtNum(a.in_flight)}</b>推理中</div></div>
      <div class="stats kv"><div><b>${fmtNum(a.requests)}</b>请求</div><div><b>${fmtNum(a.successes)}</b>成功</div><div><b>${fmtNum(a.failures)}</b>失败</div></div>
      ${a.last_error?`<p class="err">最近错误：${esc(a.last_error)}</p>`:""}
      <div class="row"><button data-act="refresh"${busy}>强制续期</button>
        <button class="ghost" data-act="toggle"${busy}>${disabled?"启用":"禁用"}</button>
        <button class="ghost" data-act="quota"${busy}>刷新额度</button>
        <button class="ghost" data-act="relogin"${busy}>重新登录</button>
        <button class="danger" data-act="remove"${busy}>删除</button></div>
      ${renderQuota(a,open.has(a.id))}</article>`;
  }).join("")||'<p class="card kv">暂无账号，请在下方添加。</p>';
  $("modelrows").innerHTML=d.models.map(m=>`<tr><td class="mono">${esc(m.id)}</td><td>${esc(m.display_name||"—")}</td>
    <td>${fmtNum(m.context_window)}</td><td>${fmtNum(m.max_context_window)}</td>
    <td>${esc((m.supported_reasoning_levels||[]).map(x=>x.effort).join(" / ")||"—")}</td>
    <td>${esc((m.available_in_plans||[]).join(", ")||"—")}</td></tr>`).join("")||'<tr><td colspan="6" class="kv">暂无模型缓存。</td></tr>';
  $("events").innerHTML=(d.events||[]).map(e=>`<div>${fmtTime(e.ts)} · <b>${esc(e.kind)}</b> · ${esc(e.acct||"")} ${esc(e.email||"")} · ${esc(e.msg||"")}</div>`).join("")||"暂无事件。";
  $("proxyinfo").innerHTML=`配置地址 <code>${esc(d.proxy)}</code> · 可选 HTTP CONNECT 代理（需单独启动）；HTTPS 端到端加密。`;
  tick();
}
function tick(){
  if(!DATA)return;
  const t=Date.now()/1000+OFF;let ready=0;
  $("accounts").querySelectorAll(".account").forEach((card,i)=>{
    const a=DATA.accounts[i],ttl=a.expires_at-t,cool=a.cooldown_until-t;
    const [cls,label]=a.status==="disabled"?["","已停用"]:a.status==="relogin"?["relogin","待重登"]:cool>0?["cool","冷却 "+fmtDur(cool)]:ttl<=0?["expired","Token 已过期"]:["ok","健康"];
    if(cls==="ok")ready++;
    const status=card.querySelector("[data-health]");status.className="badge "+cls;status.textContent=label;
    card.querySelector("[data-exp]").textContent=ttl>0?fmtDur(ttl):"已过期";
    card.querySelectorAll("[data-reset]").forEach(el=>{const r=+el.dataset.reset;
      el.textContent=r?(r>t?"重置倒计时 "+fmtDur(r-t):"窗口已滚动"):"";});
  });
  $("ready-count").textContent=`${ready} / ${DATA.accounts.length}`;
}
$("accounts").addEventListener("click",async e=>{
  const btn=e.target.closest("button[data-act]");if(!btn)return;
  const card=btn.closest(".account"),id=card.dataset.account,kind=btn.dataset.act;
  const a=DATA?.accounts.find(x=>x.id===id);if(!a||BUSY.has(id))return;
  if(kind==="remove"&&!confirm("确认删除账号 "+id+"？凭证将从网关删除。"))return;
  if(kind==="relogin"&&!confirm("确认重新登录 "+id+"？将自动跑浏览器授权并原地替换 token。"))return;
  BUSY.add(id);card.querySelectorAll("button").forEach(b=>b.disabled=true);
  try{
    const enabled=a.status==="disabled", path=kind==="quota"?"/admin/quota":"/accounts/"+kind;
    const r=await api(path,"POST",kind==="toggle"?{id,enabled}:{id});
    if(kind==="refresh")msg(id+(r.ok?" 续期成功":" 续期失败："+(r.account?.last_error||"请查看状态")),r.ok);
    if(kind==="toggle")msg(id+(enabled?" 已启用":" 已禁用"),true);
    if(kind==="quota")msg(id+" · "+(r.quota?.available?"已获取额度数据":"上游未提供额度"),true);
    if(kind==="remove")msg(id+" 已删除",true);
    if(kind==="relogin")msg(id+" 已加入重登队列（后台自动执行，见事件面板）",true);
  }catch(e){msg(e.message,false);}finally{BUSY.delete(id);if(DATA)render(DATA);load();}
});
function setLoginType(){
  const codex=$("acct-type").value==="codex",host=codex?"localhost":"127.0.0.1";
  $("loginhint").textContent=`在本机浏览器完成授权后，复制跳到 ${host}:1455 的完整地址；回调页打不开也可以复制。`;
  $("cburl").placeholder=`② 粘贴完整回调 URL：http://${host}:1455/auth/callback?code=…&state=…`+(codex?"":"&client_id=oaiapp_…");
  $("cburl").value="";$("aurl").value="";$("open-auth").removeAttribute("href");$("authurl").hidden=true;
  msg("",true,"loginmsg");
}
async function loginNew(){
  const type=$("acct-type").value,key=KEY,btn=$("login-new");btn.disabled=true;
  try{
    const r=await api("/login/new?type="+type);if($("acct-type").value!==type||KEY!==key)return;
    $("aurl").value=r.authorize_url;$("open-auth").href=r.authorize_url;$("authurl").hidden=false;
    msg("授权链接已生成（15 分钟内有效）",true,"loginmsg");load();
  }catch(e){msg(e.message,false,"loginmsg");}finally{btn.disabled=false;}
}
async function copyUrl(){
  const t=$("aurl");t.select();
  try{if(navigator.clipboard){await navigator.clipboard.writeText(t.value);msg("已复制",true,"loginmsg");return;}}catch{}
  const ok=document.execCommand("copy");msg(ok?"已复制":"请手动复制已选中的链接",ok,"loginmsg");
}
async function loginSubmit(){
  const u=$("cburl").value.trim(),btn=$("login-submit");
  if(!u){msg("请粘贴回调 URL",false,"loginmsg");return;}
  btn.disabled=true;
  try{
    const r=await api("/login/submit","POST",{callback_url:u});setLoginType();
    msg("✓ 入库成功："+r.account.id+"（"+(r.account.email||"邮箱未提供")+"）",true,"loginmsg");load();
  }catch(e){msg(e.message,false,"loginmsg");}finally{btn.disabled=false;}
}
setInterval(tick,1000);
setInterval(()=>{if($("auto").checked&&KEY)load();},10000);
setLoginType();load();
</script>
</body>
</html>
"""


# ---------------------------------------------------------------- HTTP handler

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 600

    def log_message(self, fmt, *args):
        log.debug("%s %s", self.address_string(), fmt % args)

    def _send(self, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send_err(self, e):
        self._send(e.code, {"error": {"message": e.message, "type": e.etype, "code": e.code}})

    def sse_write(self, obj):
        self.wfile.write(("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode())
        self.wfile.flush()

    def _auth(self):
        key = STATE["api_key"].encode()
        h = (self.headers.get("Authorization") or "").encode()
        ok = secrets.compare_digest(h, b"Bearer " + key)
        if not ok:
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            k = (q.get("key") or [""])[0].encode()
            ok = bool(k) and secrets.compare_digest(k, key)
        if ok:
            return True
        self._send(401, {"error": {"message": "invalid or missing API key",
                                   "type": "invalid_request_error"}})
        return False

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        path = url.path
        if path == "/v1/responses" and self.headers.get("Upgrade", "").lower() == "websocket":
            self.close_connection = True
            if WS is None:
                return self._send(404, {"error": {"message": "WebSocket not enabled"}})
            return WS.handle_upgrade(self, sys.modules[__name__])
        if path == "/health":
            return self._send(200, {"ok": True, "service": "siwc-gateway"})
        if path == "/":
            data = ADMIN_HTML.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if not self._auth():
            return
        try:
            if path == "/v1/models":
                self.handle_models()
            elif path == "/v1/capabilities":
                q = urllib.parse.parse_qs(url.query, keep_blank_values=True)
                self._send(200, capabilities(q.get("model", ["gpt-6.3-astra"])[0]))
            elif path == "/login/new":
                q = urllib.parse.parse_qs(url.query, keep_blank_values=True)
                self._send(200, login_new(q.get("type", ["siwc"])[0]))
            elif path == "/status":
                self._send(200, status_obj())
            elif path == "/admin/status":
                self._send(200, admin_status())
            else:
                self._send(404, {"error": {"message": "not found", "type": "invalid_request_error"}})
        except ApiError as e:
            self._send_err(e)
        except Exception as e:
            log.exception("internal error on GET %s", path)
            self._send(500, {"error": {"message": f"internal error: {e}", "type": "server_error"}})

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if not self._auth():
            return
        try:
            ln = int(self.headers.get("Content-Length") or 0)
            if ln < 0:
                raise ApiError(400, "invalid Content-Length")
            inference = path in ("/v1/responses", "/v1/chat/completions", "/v1/responses/compact")
            limit = MAX_REQUEST_MIB if inference else 20
            if limit and ln > limit * 1024 * 1024:
                log.warning("POST %s -> local 413: %d bytes (limit %d MiB)", path, ln, limit)
                raise ApiError(413, f"gateway body too large: {ln} bytes exceeds {limit} MiB")
            # Don't retain the raw upload alongside the parsed body for the entire stream.
            body = json.loads(self.rfile.read(ln)) if ln else {}
            if not isinstance(body, dict):
                raise ApiError(400, "JSON object expected")
        except ApiError as e:
            self.close_connection = True  # A rejected body may still be unread.
            return self._send_err(e)
        except ValueError:
            self.close_connection = True
            return self._send(400, {"error": {"message": "invalid JSON",
                                              "type": "invalid_request_error"}})
        t0 = now()
        try:
            if self.headers.get("X-SIWC-Single-Attempt") is not None and (path != "/v1/responses" or body.get("stream")):
                raise ApiError(400, "single-attempt probes require non-streaming Responses")
            if path == "/v1/chat/completions":
                self.handle_chat(body)
            elif path == "/v1/responses":
                self.handle_responses(body)
            elif path == "/v1/responses/compact":
                self.handle_compact(body)
            elif path == "/login/submit":
                self._send(200, login_submit(body.get("callback_url", ""), body.get("replace_id")))
            elif path == "/accounts/import":
                self._send(200, import_account(body))
            elif path == "/accounts/refresh":
                a = find_account(body.get("id"))
                ok = refresh_account(a, force=True)
                self._send(200, {"ok": ok, "account": acct_summary(a)})
            elif path == "/accounts/remove":
                remove_account(body.get("id"))
                self._send(200, {"ok": True})
            elif path == "/accounts/toggle":
                a = find_account(body.get("id"))
                enabled = bool(body.get("enabled"))
                with LOCK:
                    a["status"] = "ok" if enabled else "disabled"
                    if enabled:
                        a["cooldown_until"] = 0
                    save_state()
                log.info("account %s %s via API", a["id"],
                         "enabled" if enabled else "disabled")
                self._send(200, {"ok": True, "account": acct_summary(a)})
            elif path == "/accounts/relogin":
                a = find_account(body.get("id"))
                enqueue_relogin(a, "manual", force=True)
                self._send(200, {"ok": True, "status": a["status"]})
            elif path == "/admin/quota":
                a = find_account(body.get("id"))
                q = probe_quota(a)
                fetch_models(a, force=True)  # also captures any rate-limit headers
                self._send(200, {"ok": True, "quota": q,
                                 "rate_limits": a.get("rate_limits")})
            else:
                self._send(404, {"error": {"message": "not found", "type": "invalid_request_error"}})
        except ApiError as e:
            log.warning("POST %s -> %s %s", path, e.code, e.message[:200])
            self._send_err(e)
        except Exception as e:
            log.exception("internal error on POST %s", path)
            self._send(500, {"error": {"message": f"internal error: {e}", "type": "server_error"}})
        log.debug("POST %s done in %.1fs", path, now() - t0)

    def handle_models(self):
        with LOCK:
            accts = list(STATE["accounts"])
        for a in accts:
            if a.get("status") == "disabled":
                continue
            if not a.get("models") or now() - a.get("models_fetched_at", 0) > MODEL_CACHE_TTL:
                fetch_models(a)
        self._send(200, {"object": "list", "data": aggregate_catalog(accts)})

    def handle_chat(self, body):
        model = body.get("model")
        if not model:
            raise ApiError(400, "'model' is required")
        messages = body.get("messages")
        if not isinstance(messages, list) or not messages:
            raise ApiError(400, "'messages' must be a non-empty list")
        payload = {"model": model, "input": messages_to_items(messages),
                   "store": False, "stream": True}
        if text := chat_text_options(body):
            payload["text"] = text
        if body.get("service_tier") is not None:
            tier = body["service_tier"]
            if tier not in ("auto", "default", "flex", "scale", "priority", "fast"):
                raise ApiError(400, "invalid service_tier")
            payload["service_tier"] = tier
        if body.get("reasoning_effort"):
            payload["reasoning"] = {"effort": body["reasoning_effort"]}
        elif isinstance(body.get("reasoning"), dict):
            payload["reasoning"] = body["reasoning"]
        if body.get("tools"):
            payload["tools"] = convert_tools(body["tools"])
        if body.get("tool_choice") is not None:
            payload["tool_choice"] = convert_tool_choice(body["tool_choice"])
        if body.get("parallel_tool_calls") is not None:
            payload["parallel_tool_calls"] = body["parallel_tool_calls"]
        mt = body.get("max_completion_tokens") or body.get("max_tokens")
        if mt:
            payload["max_output_tokens"] = mt
        for k in ("temperature", "top_p"):
            if body.get(k) is not None:
                payload[k] = body[k]
        session = session_route(body, self.headers)
        a, resp = open_upstream(payload, session)
        t0 = now()
        if body.get("stream"):
            try:
                stream_chat(self, model, resp,
                            bool((body.get("stream_options") or {}).get("include_usage")), a, session)
            except (ConnectionError, TimeoutError):
                return
            finally:
                resp.close()  # Also covers failures while writing the initial headers/chunk.
            log.info("chat model=%s acct=%s stream=1 dur=%.1fs", model, a["id"], now() - t0)
        else:
            try:
                structured = (payload.get("text", {}).get("format", {}).get("type") in ("json_schema", "json_object"))
                result = aggregate_chat(model, resp, require_terminal=structured)
            except ApiError as e:
                note_failure(a, quota_cooldown(e.message), e.message, session)
                raise
            note_success(a)
            self._send(200, result)
            log.info("chat model=%s acct=%s stream=0 dur=%.1fs finish=%s",
                     model, a["id"], now() - t0, result["choices"][0]["finish_reason"])

    def handle_compact(self, body):
        if not isinstance(body.get("model"), str) or not body["model"].strip():
            raise ApiError(400, "'model' is required")
        if not isinstance(body.get("input"), (str, list)):
            raise ApiError(400, "'input' must be a string or array")
        if body.get("stream", False) is not False:
            raise ApiError(400, "compaction does not support streaming")
        session = session_route(body, self.headers)
        a, resp = open_upstream(body, session, compact=True)
        try:
            result = json.load(resp)
        except (ValueError, OSError, IncompleteRead, RecursionError):
            result = None
        finally:
            resp.close()
        if (not isinstance(result, dict) or result.get("error") is not None
                or result.get("status", "completed") != "completed"
                or not isinstance(result.get("output"), list) or not result["output"]
                or result.get("object") != "response.compaction"
                or not all(isinstance(item, dict) and isinstance(item.get("type"), str) and item["type"]
                           for item in result["output"])
                or not any(item["type"] == "compaction" and isinstance(item.get("encrypted_content"), str)
                           and item["encrypted_content"] for item in result["output"])):
            error = result.get("error") if isinstance(result, dict) else None
            cooldown = quota_cooldown(str(error)) if error else 0
            msg = "upstream compaction failed or returned invalid JSON"
            note_failure(a, cooldown, msg, session)
            raise ApiError(502, msg, "upstream_error")
        # The output may contain opaque encrypted items needed verbatim on the next turn.
        note_success(a)
        self._send(200, result)

    def handle_responses(self, body):
        payload = dict(body)
        inp = payload.get("input")
        if isinstance(inp, str):
            payload["input"] = [{"role": "user", "content": inp}]
        elif inp is None:
            raise ApiError(400, "'input' is required")
        payload["store"] = False
        payload["stream"] = True
        client_stream = bool(body.get("stream"))
        model = payload.get("model", "?")
        session = session_route(body, self.headers)
        a, resp = open_upstream(payload, session)
        t0 = now()
        completed = err_msg = None
        try:
            if client_stream:
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "close")
                self.end_headers()
            for ev in sse_events(resp, self.wfile if client_stream else None):
                if completed is not None or err_msg is not None:
                    continue
                t = ev.get("type")
                if t in ("response.completed", "response.incomplete"):
                    completed = ev.get("response", {})
                elif t in ("response.failed", "error"):
                    if session and session.single_attempt:
                        err_msg = "single upstream attempt failed"
                    else:
                        err_msg = extract_err(ev)
                        note_failure(a, quota_cooldown(err_msg), err_msg, session)
        except (ConnectionError, TimeoutError):
            if not client_stream:
                raise
            return  # Client cancelled; the upstream account is not at fault.
        finally:
            resp.close()
        if completed is None:
            if err_msg is None:
                err_msg = "upstream ended without response.completed"
                note_failure(a, session=session)
            if not client_stream:
                raise ApiError(502, err_msg, "upstream_error")
        else:
            note_success(a)
            if not client_stream:
                self._send(200, completed)
        log.info("responses model=%s acct=%s stream=%s dur=%.1fs", model, a["id"],
                 "pipe" if client_stream else "0", now() - t0)


def status_obj():
    with LOCK:
        loads = ROUTES.loads()
        return {"service": "siwc-gateway", "bind": f"{BIND_HOST}:{PORT}", "time": now(),
                "accounts": [acct_summary(a, loads) for a in STATE["accounts"]],
                "pending_logins": len(STATE.get("pending_logins", {}))}


def account_catalog(a, accts):
    cached = a.get("models") or []
    if cached or a["type"] != "codex":
        return cached, "upstream" if cached else None
    # Codex may return HTTP 200 with an empty catalog. Never overwrite a usable cache.
    shared = {}
    for other in accts:
        if other["type"] == "siwc" and other.get("status") != "disabled":
            for m in other.get("models", []):
                slug = model_slug(m)
                if slug:
                    shared.setdefault(slug, m)
    return (list(shared.values()), "siwc") if shared else (CODEX_FALLBACK_MODELS, "fallback")


def capabilities(model):
    """Cache evidence only: neither a live probe nor a promise of account access."""
    if not model_slug({"id": model}) or not model.strip():
        raise ApiError(400, "invalid model")
    routes = {}
    with LOCK:
        accts = [a for a in STATE["accounts"] if a.get("status") != "disabled"]
        for kind in ACCOUNT_TYPES:
            route = {"listed": False, "source": None, "metadata": {}}
            routes[kind] = route
            for a in accts:
                if a["type"] != kind:
                    continue
                models, source = account_catalog(a, accts)
                match = next((m for m in models if model_slug(m) == model), None)
                if match is not None:
                    if source == "upstream":
                        route.update(listed=True, source=source, metadata=model_metadata(match))
                        break
                    # A borrowed listing is not evidence of support on this route.
                    route["source"] = "siwc_fallback" if source == "siwc" else source
    return {"object": "siwc.capabilities", "version": 1, "model": model, "routes": routes,
            "features": {"route_selection": True, "compact": True, "single_attempt": True,
                         "websocket_delta": WS is not None}}


def aggregate_catalog(accts):
    """Dedup cached model catalogs, preferring real upstream metadata over fallback."""
    data, seen = [], set()
    for a in sorted(accts, key=lambda a: (not a.get("models"), a["type"] != "codex")):
        if a.get("status") == "disabled":
            continue
        models, _ = account_catalog(a, accts)
        for m in models:
            slug = model_slug(m)
            if not slug or slug in seen:
                continue
            seen.add(slug)
            entry = {"id": slug, "object": "model",
                     "created": int(a.get("models_fetched_at") or now()),
                     "owned_by": "siwc"}
            entry.update(model_metadata(m))
            data.append(entry)
    data.sort(key=lambda x: x["id"])
    return data


def admin_status():
    with LOCK:
        loads = ROUTES.loads()
        accts = list(STATE["accounts"])
        return {
            "service": "siwc-gateway", "bind": f"{BIND_HOST}:{PORT}",
            "proxy": f"{PROXY_HOST}:{PROXY_PORT}", "time": now(),
            "pending_logins": len(STATE.get("pending_logins", {})),
            "accounts": [dict(acct_summary(a, loads),
                              client_id=a.get("client_id"),
                              models_fetched_at=a.get("models_fetched_at", 0),
                              rate_limits=a.get("rate_limits"),
                              quota=a.get("quota")) for a in accts],
            "events": list(reversed(STATE.get("events", [])[-20:])),
            "models": aggregate_catalog(accts),
        }


# ---------------------------------------------------------------- background refresh

def refresh_loop():
    while True:
        try:
            with LOCK:
                accts = list(STATE["accounts"])
            for a in accts:
                if a.get("status") == "disabled":
                    continue
                if a.get("expires_at", 0) - now() < REFRESH_MARGIN:
                    refresh_account(a)
            with LOCK:
                pend = STATE.get("pending_logins", {})
                expired = [s for s, v in pend.items() if now() - v.get("created_at", 0) > LOGIN_TTL]
                for s in expired:
                    pend.pop(s, None)
                if expired:
                    save_state()
        except Exception:
            log.exception("refresh loop error")
        time.sleep(REFRESH_CHECK_EVERY)


# ---------------------------------------------------------------- relogin / quota workers

def find_relogin_secrets(email):
    if not email:
        return None
    for path in RELOGIN_FILES.split(":"):
        try:
            with open(os.path.expanduser(path.strip()), encoding="utf-8") as f:
                for line in f:
                    p = [x.strip() for x in line.strip().split("----")]
                    if len(p) >= 3 and p[0] == email:
                        return (p[0], p[1], p[2], p[3] if len(p) > 3 else None)
        except OSError:
            continue
    return None


def run_relogin_browser(a, secrets):
    """Drive tools/siwc_add_accounts.py in docker; return the callback URL or None."""
    work = os.path.expanduser(RELOGIN_WORKDIR)
    if not os.path.exists(os.path.join(work, "siwc_add_accounts.py")):
        log.warning("relogin: script missing in %s", work)
        return None
    name = f".relogin-{uuid.uuid4().hex}.txt"
    tmp = os.path.join(work, name)
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write("----".join(x for x in secrets if x) + "\n")
        os.chmod(tmp, 0o600)
        pylibs = os.path.expanduser(
            f"~/.local/lib/python{sys.version_info.major}.{sys.version_info.minor}/site-packages")
        argv = ["docker", "run", "--rm", "--network", "host",
                "-v", f"{pylibs}:/pylibs:ro", "-v", f"{work}:/work",
                "-v", f"{BASE_DIR}:/data:ro", "-e", "HOME=/tmp",
                "-e", "PYTHONPATH=/pylibs", "--user", f"{os.getuid()}:{os.getgid()}",
                RELOGIN_IMAGE, "python3", "/work/siwc_add_accounts.py",
                "--accounts", f"/work/{name}", "--type", a["type"],
                "--only", secrets[0], "--print-callback", "--attempts", "1"]
        # systemd user services may lack the docker supplementary group; sg
        # resolves membership from /etc/group (SupplementaryGroups= needs root).
        argv = ["sg", "docker", "-c", shlex.join(argv)]
        r = subprocess.run(argv, capture_output=True, text=True, timeout=480)
        for ln in r.stdout.splitlines():
            if ln.startswith("CALLBACK "):
                return ln[len("CALLBACK "):].strip()
        log.warning("relogin browser %s: no callback (rc=%s) %s", a["id"], r.returncode,
                    (r.stdout + r.stderr)[-300:])
    except Exception as e:
        log.warning("relogin browser %s error: %s", a["id"], e)
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass
    return None


def repair_account(acct_id):
    with LOCK:
        a = next((x for x in STATE["accounts"] if x["id"] == acct_id), None)
    if a is None or a.get("status") != "relogin":
        return
    delay = a.get("relogin_next_at", 0) - now()
    if delay > 0:
        threading.Timer(delay, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    secrets = find_relogin_secrets(a.get("email"))
    if not secrets:
        record_event("relogin_nosecrets", a["id"], a.get("email"),
                     f"no credentials in {RELOGIN_FILES}")
        with LOCK:
            a["relogin_next_at"] = now() + 3600
            save_state()
        threading.Timer(3600, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    with LOCK:
        a["relogin_attempts"] = a.get("relogin_attempts", 0) + 1
        attempts = a["relogin_attempts"]
        save_state()
    record_event("relogin_start", a["id"], a.get("email"), f"attempt {attempts}")
    cb = run_relogin_browser(a, secrets)
    backoff = min(3600, 300 * 2 ** (attempts - 1))
    if not cb:
        with LOCK:
            a["relogin_next_at"] = now() + backoff
            save_state()
        record_event("relogin_retry", a["id"], a.get("email"), f"next attempt in {backoff}s")
        threading.Timer(backoff, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    try:
        login_submit(cb, replace_id=acct_id)
    except ApiError as e:
        with LOCK:
            a["relogin_next_at"] = now() + backoff
            save_state()
        record_event("relogin_retry", a["id"], a.get("email"),
                     f"{e.message[:120]}; next in {backoff}s")
        threading.Timer(backoff, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    record_event("relogin_ok", acct_id, a.get("email"), "tokens replaced in place")


def relogin_loop():
    while True:
        acct_id = RELOGIN_QUEUE.get()
        try:
            repair_account(acct_id)
        except Exception:
            log.exception("relogin worker error for %s", acct_id)


def quota_loop():
    while True:
        time.sleep(QUOTA_EVERY)
        with LOCK:
            accts = [a for a in STATE["accounts"] if a["type"] == "codex"
                     and a.get("status") not in ("disabled", "relogin")]
        for a in accts:
            try:
                probe_quota(a)
            except Exception as e:
                log.warning("quota loop %s: %s", a["id"], e)


# ---------------------------------------------------------------- serve / CLI

def serve():
    global BIND_HOST, STATE
    try:
        address = ipaddress.IPv4Address("127.0.0.1" if BIND_HOST == "localhost" else BIND_HOST)
    except ipaddress.AddressValueError:
        sys.exit("SIWC_HOST must be localhost or a specific IPv4 address")
    if address.is_unspecified or not 1 <= PORT <= 65535:
        sys.exit("SIWC_HOST must not be a wildcard, and SIWC_PORT must be between 1 and 65535")
    if MAX_REQUEST_MIB < 0:
        sys.exit("SIWC_MAX_REQUEST_MIB must be non-negative")
    BIND_HOST = str(address)
    os.umask(0o077)
    os.makedirs(BASE_DIR, exist_ok=True)
    os.chmod(BASE_DIR, 0o700)
    with LOCK:
        STATE = load_state()
        save_state()
    setup_logging()
    httpd = None
    for _ in range(40):
        try:
            httpd = ThreadingHTTPServer((BIND_HOST, PORT), Handler)
            break
        except OSError as e:
            log.warning("bind %s:%s failed (%s); retry in 3s", BIND_HOST, PORT, e)
            time.sleep(3)
    if httpd is None:
        log.error("cannot bind %s:%s; exiting", BIND_HOST, PORT)
        sys.exit(1)
    httpd.daemon_threads = True
    threading.Thread(target=refresh_loop, daemon=True, name="refresh").start()
    threading.Thread(target=relogin_loop, daemon=True, name="relogin").start()
    threading.Thread(target=quota_loop, daemon=True, name="quota").start()
    print(f"SIWC gateway listening on http://{BIND_HOST}:{PORT}", flush=True)
    print(f"Admin UI: http://{BIND_HOST}:{PORT}/ (API key auth)", flush=True)
    print(f"Credentials: {CRED_PATH}", flush=True)
    log.info("gateway started on %s:%s (%d accounts), inference body limit: %s",
             BIND_HOST, PORT, len(STATE["accounts"]),
             f"{MAX_REQUEST_MIB} MiB" if MAX_REQUEST_MIB else "unlimited")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


def cli_call(method, path, body=None):
    try:
        with open(CRED_PATH) as f:
            key = json.load(f)["api_key"]
    except Exception as e:
        print(f"cannot read {CRED_PATH}: {e}", file=sys.stderr)
        sys.exit(1)
    url = f"http://{BIND_HOST}:{PORT}{path}"
    try:
        status, _, bodyb = http_req(method, url,
                                    headers={"Authorization": "Bearer " + key}, json_body=body)
    except Exception as e:
        print(f"cannot reach gateway at {url}: {e}\n"
              "check that the gateway is running and that SIWC_HOST / SIWC_PORT match",
              file=sys.stderr)
        sys.exit(1)
    print(bodyb.decode("utf-8", "replace"))
    sys.exit(0 if status < 400 else 1)


def main():
    ap = argparse.ArgumentParser(description="SIWC Gateway (ChatGPT subscription -> OpenAI API)")
    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("serve", help="run the gateway (default)")
    sub.add_parser("key", help="print API key")
    sub.add_parser("status", help="account status")
    p = sub.add_parser("login-new", help="get authorize URL for a new account")
    p.add_argument("--type", choices=ACCOUNT_TYPES, default="siwc")
    p = sub.add_parser("login-submit", help="finish login with pasted callback URL")
    p.add_argument("callback_url")
    p = sub.add_parser("import", help="import token JSON file")
    p.add_argument("file")
    p.add_argument("--id", default=None)
    p.add_argument("--type", choices=ACCOUNT_TYPES, help="override the type in the file (default: siwc)")
    p = sub.add_parser("refresh", help="force token refresh")
    p.add_argument("id")
    p = sub.add_parser("remove", help="remove account")
    p.add_argument("id")
    args = ap.parse_args()
    cmd = args.cmd or "serve"
    if cmd == "serve":
        return serve()
    if cmd == "key":
        with open(CRED_PATH) as f:
            print(json.load(f)["api_key"])
        return
    if cmd == "status":
        return cli_call("GET", "/status")
    if cmd == "login-new":
        return cli_call("GET", "/login/new?type=" + args.type)
    if cmd == "login-submit":
        return cli_call("POST", "/login/submit", {"callback_url": args.callback_url})
    if cmd == "import":
        with open(os.path.expanduser(args.file)) as f:
            d = json.load(f)
        if args.id:
            d["id"] = args.id
        if args.type:
            d["type"] = args.type
        return cli_call("POST", "/accounts/import", d)
    if cmd == "refresh":
        return cli_call("POST", "/accounts/refresh", {"id": args.id})
    if cmd == "remove":
        return cli_call("POST", "/accounts/remove", {"id": args.id})


if __name__ == "__main__":
    main()
