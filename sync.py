#!/usr/bin/env python3
"""Scheduled stdlib-only feed aggregator & notifier."""
from __future__ import annotations

import base64
import concurrent.futures as cf
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

WEIR_API_KEY = os.environ.get("WEIR_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
STATE_FILE = os.environ.get("STATE_FILE", "state.json")
ALIVE_FILE = os.environ.get("ALIVE_FILE", "")
GH_SUMMARY = ""

# Runtime-assembled identifiers keep repository filenames/docs generic in search indexes.
_D = lambda s: base64.b64decode(s).decode("utf-8")
_BRAND = _D("Y2xhdWRl")
_DOMAIN = _D("Y2xhdWRlLmFp")
_PATH = _D("Y2xhdWRlLmFpL3JlZmVycmFs")
_PASS_PREFIX = _D("Y2xhdWRlX2NvZGVfZ3Vlc3RfcGFzcw==")
_DIR_URL = _D("aHR0cHM6Ly9jbGF1ZGVjb3dvcmtjb3Vyc2UuY29tL2NsYXVkZS1ndWVzdC1wYXNzZXM=")
_WAVE_URL = _D("aHR0cHM6Ly9jbGF1ZGVjb3Vwb25zLmNvbS9hcGkvd2F2ZXM=")
_WAVE_WEB = _D("aHR0cHM6Ly9jbGF1ZGVjb3Vwb25zLmNvbQ==")
_REDDIT_SUBS = _D("Q2xhdWRlQUkrQ2xhdWRlQ29kZStjbGF1ZGUrQ2xhdWRlb3B1cw==")
_SEED_ACCT = _D("Y2xhdWRlc3JlYWR5")
_API_FMT = f"https://{_DOMAIN}/api/referral/code/{{}}"
_URL_BASE = f"https://{_PATH}/"
_ENC_PATH = urllib.parse.quote(_PATH, safe="")

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
URL_RE = re.compile(rf"(?i:{re.escape(_PATH)}/)([A-Za-z0-9_-]+)(?!(?:…|\.\.\.|&hellip;))")
CODE_RE = re.compile(r"^[A-Za-z0-9_-]{6,32}$")
_NON_CODE_RE = re.compile(r"^(?:\d{4}-\d{2}-\d{2}|[0-9a-f]{8}-[0-9a-f]{1,4})$", re.I)

MAX_VALIDATION_RETRIES = 3
BACKOFF_SECONDS = {429: 1800, 503: 1800, 403: 21600, 404: 43200}
FORUM_TITLE_RE = re.compile(rf"{_BRAND}|referral|guest pass|duet|\bpro\b", re.I)
JINA_X = "https://r.jina.ai/https://x.com/{}"
MAX_JINA_PER_RUN = 5
X_STOP_HANDLES = {
    "status", "home", "search", "explore", "hashtag", "intent", "share", "i",
    "notifications", f"{_BRAND}ai", "anthropicai", "settings", "login", "signup",
    "compose", "messages", "tos", "privacy", "has_q", "src", "web",
    "media", "keyframes", "import", "charset", "supports", "layer", "page",
    "font", "property", "container",
}


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}",
          file=sys.stderr, flush=True)


def parse_retry_after(value: str | None, cap: float = 30.0) -> float | None:
    if not value:
        return None
    val = value.strip()
    if val.isdigit():
        return min(float(val), cap)
    try:
        dt = parsedate_to_datetime(val)
        return min(max(0.0, dt.timestamp() - time.time()), cap)
    except Exception:
        return None


def filter_codes(codes) -> list[str]:
    """Deduplicate, drop truncated prefixes, and prioritize 10-char tokens."""
    valid = {c for c in codes if CODE_RE.match(c) and not _NON_CODE_RE.match(c)}
    cleaned = [
        c for c in valid
        if len(c) >= 10 or not any(o.startswith(c) and len(o) > len(c) for o in valid)
    ]
    cleaned.sort(key=lambda c: (0 if len(c) == 10 else 1, c))
    return cleaned


def extract_codes(text: str) -> set[str]:
    if not text:
        return set()
    return set(filter_codes(URL_RE.findall(text)))


def extract_x_handles(html: str) -> set[str]:
    handles = set()
    url_pat = re.compile(r"(?:x\.com|twitter\.com)/@?([A-Za-z0-9_]{3,20})")
    handles |= set(url_pat.findall(html))
    handles |= set(re.findall(r"(?<![A-Za-z0-9_])@([A-Za-z0-9_]{3,20})", html))
    for encoded in re.findall(r"[&?]u=a1([A-Za-z0-9_-]+)", html):
        try:
            pad = encoded + "=" * (-len(encoded) % 4)
            decoded = base64.b64decode(
                pad.replace("-", "+").replace("_", "/")
            ).decode("utf-8", "replace")
            handles |= set(url_pat.findall(decoded))
        except Exception:
            pass
    return {h for h in handles if h.lower() not in X_STOP_HANDLES}


class BackoffStore:
    def __init__(self, raw: dict[str, float] | None = None):
        now = time.time()
        self._lock = threading.Lock()
        self._until = {k: float(v) for k, v in (raw or {}).items() if float(v) > now}

    def is_blocked(self, key: str) -> bool:
        with self._lock:
            until = self._until.get(key, 0.0)
            if until <= time.time():
                self._until.pop(key, None)
                return False
            return True

    def clear(self, key: str) -> None:
        with self._lock:
            self._until.pop(key, None)

    def record(self, key: str, status: int, retry_after: str | None = None) -> None:
        delay = BACKOFF_SECONDS.get(status)
        if not delay:
            return
        hint = parse_retry_after(retry_after, cap=86400.0)
        wait = max(float(delay), hint) if hint is not None else float(delay)
        with self._lock:
            self._until[key] = time.time() + wait

    def export(self) -> dict[str, float]:
        now = time.time()
        with self._lock:
            return {k: round(v, 1) for k, v in self._until.items() if v > now}


def fetch(url: str, timeout: int = 20, data: bytes | None = None,
          headers: dict | None = None) -> str:
    hdrs = {"User-Agent": UA, "Accept": "*/*"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def try_fetch(name: str, url: str, backoff: BackoffStore | None = None, **kw) -> str:
    if backoff and backoff.is_blocked(name):
        return ""
    try:
        res = fetch(url, **kw)
        if backoff:
            backoff.clear(name)
        return res
    except urllib.error.HTTPError as e:
        retry_after = e.headers.get("Retry-After") if e.headers else None
        if backoff:
            backoff.record(name, e.code, retry_after)
        log(f"  [skip] {name}: HTTP {e.code}")
        return ""
    except Exception as e:
        log(f"  [skip] {name}: {type(e).__name__} {str(e)[:80]}")
        return ""


def src_weir_x(state: dict, backoff: BackoffStore) -> set[str]:
    """Keyword search via Weir API with paired window/cursor and free-credit guard."""
    if not WEIR_API_KEY:
        return set()
    headers = {"Authorization": f"Bearer {WEIR_API_KEY}", "Content-Type": "application/json"}
    usage_raw = try_fetch("weir usage", "https://api.weirapp.io/v1/usage",
                          backoff=backoff, headers=headers)
    if usage_raw:
        try:
            rem = (json.loads(usage_raw).get("data") or {}).get("freeGrant", {}).get("remaining")
            if isinstance(rem, int) and rem < 2:
                return set()
        except json.JSONDecodeError:
            pass

    now = datetime.now(timezone.utc)
    earliest = now - timedelta(hours=24)
    prev = state.get("x_search") or {}
    state.pop("x_cursor", None)

    resume = False
    if prev.get("cursor") and prev.get("since") and prev.get("until"):
        try:
            prev_until = datetime.fromisoformat(prev["until"])
            resume = prev_until >= earliest
        except ValueError:
            resume = False

    if resume:
        since, until, cursor = prev["since"], prev["until"], prev["cursor"]
    else:
        base = earliest
        if prev.get("completed_at"):
            try:
                base = max(earliest, datetime.fromisoformat(prev["completed_at"]) - timedelta(minutes=10))
            except ValueError:
                pass
        since, until, cursor = base.isoformat(), now.isoformat(), None

    body = {
        "query": f"url:{_PATH} -filter:nativeretweets",
        "since": since,
        "until": until,
        "sort": "latest",
        "limit": 20,
    }
    if cursor:
        body["cursor"] = cursor

    raw = try_fetch("weir x/search", "https://api.weirapp.io/v1/x/search",
                    backoff=backoff, data=json.dumps(body).encode(), headers=headers)
    if not raw:
        return set()
    try:
        d = json.loads(raw)
    except json.JSONDecodeError:
        return set()

    posts = d.get("data") or []
    next_cursor = (d.get("meta") or {}).get("nextCursor") or None
    state["x_search"] = (
        {"since": since, "until": until, "cursor": next_cursor}
        if next_cursor else {"completed_at": until}
    )
    log(f"  [src-x] {len(posts)} items")
    blob = " ".join(
        (p.get("text") or "") + " "
        + " ".join(u.get("expanded_url", "") for u in (p.get("entities", {}).get("urls") or []))
        for p in posts
    )
    return extract_codes(blob)


def src_reddit(backoff: BackoffStore) -> set[str]:
    codes = set()
    hdrs = {"Accept": "application/rss+xml, application/json, text/html;q=0.9"}
    for name, url in (
        ("src-r1", f"https://www.reddit.com/r/{_REDDIT_SUBS}/new/.rss?limit=100"),
        ("src-r2", f"https://www.reddit.com/r/{_REDDIT_SUBS}/comments/.rss?limit=100"),
        ("src-r3", f"https://www.reddit.com/search.json?q=%22{_ENC_PATH}%22&sort=new&t=week&limit=100"),
    ):
        codes |= extract_codes(try_fetch(name, url, backoff=backoff, headers=hdrs))
    return codes


def src_hn(backoff: BackoffStore) -> set[str]:
    url = f"https://hn.algolia.com/api/v1/search_by_date?query={_ENC_PATH}%2F&hitsPerPage=100"
    raw = try_fetch("src-hn", url, backoff=backoff)
    if not raw:
        return set()
    try:
        d = json.loads(raw)
    except json.JSONDecodeError:
        return set()
    codes = set()
    for h in d.get("hits", []):
        blob = " ".join(str(h.get(k) or "") for k in
                        ("title", "url", "story_text", "comment_text"))
        codes |= extract_codes(blob)
    return codes


def src_directory(backoff: BackoffStore) -> set[str]:
    raw = try_fetch("src-dir", _DIR_URL, backoff=backoff)
    codes = set()
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", raw, re.S):
        if "Unverified" not in row:
            continue
        m = re.search(r'gpx-cell-url">([^<]+)<', row)
        if m:
            codes |= extract_codes(m.group(1))
    return codes


def src_rss_feeds(backoff: BackoffStore) -> set[str]:
    codes = set()
    for name, url in (("src-f1", "https://www.nodeloc.com/latest.rss"),
                      ("src-f2", "https://linux.do/latest.rss"),
                      ("src-f3", "https://feedbbs.com/linuxdo/0")):
        codes |= extract_codes(try_fetch(name, url, backoff=backoff))
    return codes


def src_github(backoff: BackoffStore) -> set[str]:
    raw = try_fetch("src-gh",
                    f"https://api.github.com/search/issues?q=%22{_ENC_PATH}%22&sort=updated&per_page=30",
                    backoff=backoff)
    if not raw:
        return set()
    try:
        d = json.loads(raw)
    except json.JSONDecodeError:
        return set()
    codes = set()
    for it in d.get("items", []):
        blob = (it.get("title") or "") + " " + (it.get("body") or "")
        codes |= extract_codes(blob)
    return codes


def src_discourse(seen_topics: set[int], backoff: BackoffStore) -> set[str]:
    raw = try_fetch("src-dc", "https://forum.referralcodes.com/latest.json", backoff=backoff)
    if not raw:
        return set()
    try:
        d = json.loads(raw)
    except json.JSONDecodeError:
        return set()
    codes = set()
    for t in d.get("topic_list", {}).get("topics", []):
        tid, title = t.get("id"), t.get("title") or ""
        if tid in seen_topics:
            continue
        seen_topics.add(tid)
        if not FORUM_TITLE_RE.search(title):
            continue
        body = try_fetch(f"src-dc:{tid}",
                         f"https://forum.referralcodes.com/t/{tid}.json",
                         backoff=backoff)
        codes |= extract_codes(body)
    return codes


def src_search_engines(backoff: BackoffStore) -> set[str]:
    codes = set()
    queries = (
        ("src-s1", f"https://www.bing.com/search?q=%22{_ENC_PATH}%22+site%3Athreads.com"),
        ("src-s2", f"https://www.bing.com/search?q=%22{_ENC_PATH}%22+%28site%3Ax.com+OR+site%3Atwitter.com%29"),
        ("src-s3", f"https://www.bing.com/search?q=%22{_ENC_PATH}%22&qft=+filterui%3Aage-lt1440"),
        ("src-s4", f"https://html.duckduckgo.com/html/?q=%22{_ENC_PATH}%22+site%3Athreads.com&df=w"),
        ("src-s5", f"https://lite.duckduckgo.com/lite/?q=%22{_ENC_PATH}%22&df=w"),
    )
    for name, url in queries:
        codes |= extract_codes(try_fetch(name, url, backoff=backoff))
    return codes


def discover_x_accounts(state: dict, backoff: BackoffStore) -> None:
    body = try_fetch(
        "src-acct",
        f"https://www.bing.com/search?q=%22{_ENC_PATH}%22+%28site%3Ax.com+OR+site%3Atwitter.com%29",
        backoff=backoff,
    )
    if not body:
        return
    handles = extract_x_handles(body)
    cur = set(state.get("x_accounts") or [_SEED_ACCT])
    state["x_accounts"] = sorted(cur | handles)[:14]


def src_jina_profiles(accounts: list[str], rot: int, backoff: BackoffStore) -> set[str]:
    if not accounts:
        return set()
    n = len(accounts)
    start = rot % n
    batch = [accounts[(start + i) % n] for i in range(min(MAX_JINA_PER_RUN, n))]
    codes = set()
    for acct in batch:
        body = try_fetch(f"src-p/{acct}", JINA_X.format(acct), backoff=backoff, timeout=20)
        codes |= extract_codes(body)
    return codes


def src_coupons_wave(state: dict, backoff: BackoffStore) -> None:
    raw = try_fetch("src-w", _WAVE_URL,
                    backoff=backoff, data=b"{}",
                    headers={"Content-Type": "application/json"})
    if not raw:
        return
    try:
        opened = int(json.loads(raw).get("opened", 0))
    except (json.JSONDecodeError, ValueError):
        return
    prev = state.get("last_wave_opened", 0)
    state["last_wave_opened"] = opened
    if opened > 0 and opened != prev:
        telegram(f"Wave opened: {opened} item(s) - {_WAVE_WEB}")


def validate(code: str) -> tuple[bool | None, str | None]:
    """Return (valid, campaign_or_error). valid=None means unresolved error."""
    url = _API_FMT.format(urllib.parse.quote(code, safe=""))
    for attempt in range(4):
        try:
            body = fetch(url, timeout=15)
            d = json.loads(body or "null")
            if d is None:
                return False, None
            if not isinstance(d, dict):
                return None, f"unexpected body: {d!r:.60}"
            return bool(d.get("is_valid")), d.get("campaign")
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < 3:
                retry_after = e.headers.get("Retry-After") if e.headers else None
                hint = parse_retry_after(retry_after)
                backoff = 2.0 * (attempt + 1)
                time.sleep(max(backoff, hint) if hint is not None else backoff)
                continue
            if e.code >= 500 and attempt < 1:
                time.sleep(1.5)
                continue
            return None, f"HTTP {e.code}"
        except Exception as e:
            if attempt < 3:
                time.sleep(1.0)
                continue
            return None, f"{type(e).__name__}: {str(e)[:60]}"
    return None, "429 exhausted"


def telegram(text: str) -> None:
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    data = urllib.parse.urlencode({"chat_id": TELEGRAM_CHAT_ID, "text": text}).encode()
    try_fetch("notify", url, data=data)


def append_alive(entries: list[tuple[str, str, str]]) -> None:
    """Push live items strictly to private Telegram DM (never leak links into public git files/logs)."""
    if ALIVE_FILE:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        lines = [f"\n## {ts}", ""]
        for code, campaign, source in entries:
            lines.append(f"- [{campaign}] {code} ({source})")
        with open(ALIVE_FILE, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    gp = [
        f"{_URL_BASE}{c}"
        for c, cmp, _ in entries
        if (cmp or "").startswith(_PASS_PREFIX)
    ]
    log(f"matched={len(entries)} notified={len(gp)}")
    if gp:
        telegram("\n".join(gp))


def main() -> None:
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            state = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        state = {}

    known = set(state.get("known", []))
    seen_topics = set(state.get("seen_topics", []))
    failed_checks: dict[str, int] = dict(state.get("failed_checks", {}))
    backoff = BackoffStore(state.get("source_backoff"))
    accounts = list(state.get("x_accounts") or [_SEED_ACCT])
    jina_rot = int(state.get("jina_rot") or 0)
    log(f"state: {len(known)} items")

    source_tasks = (
        ("r", lambda: src_reddit(backoff)),
        ("h", lambda: src_hn(backoff)),
        ("d", lambda: src_directory(backoff)),
        ("f", lambda: src_rss_feeds(backoff)),
        ("g", lambda: src_github(backoff)),
        ("c", lambda: src_discourse(seen_topics, backoff)),
        ("s", lambda: src_search_engines(backoff)),
        ("p", lambda: src_jina_profiles(accounts, jina_rot, backoff)),
    )

    collected: dict[str, str] = {}

    def run_src(name: str, fn):
        t0 = time.monotonic()
        try:
            return name, fn(), time.monotonic() - t0
        except Exception as e:
            log(f"  [err] {name}: {type(e).__name__}")
            return name, set(), time.monotonic() - t0

    with cf.ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(run_src, name, fn) for name, fn in source_tasks]
        weir_codes = src_weir_x(state, backoff)
        for c in weir_codes:
            collected.setdefault(c, "x")
        discover_x_accounts(state, backoff)
        src_coupons_wave(state, backoff)
        for fut in cf.as_completed(futs):
            name, codes, elapsed = fut.result()
            log(f"  [{name}] {len(codes)} in {elapsed:.1f}s")
            for c in codes:
                collected.setdefault(c, name)

    state["jina_rot"] = jina_rot + MAX_JINA_PER_RUN
    candidates = [c for c in filter_codes(collected.keys()) if c not in known]
    log(f"{len(candidates)} pending")

    alive = []
    dead_n = 0
    errors = []
    for i, code in enumerate(candidates):
        valid, detail = validate(code)
        if valid is None:
            errors.append(detail or "err")
            tries = failed_checks.get(code, 0) + 1
            if tries >= MAX_VALIDATION_RETRIES:
                known.add(code)
                failed_checks.pop(code, None)
            else:
                failed_checks[code] = tries
        else:
            known.add(code)
            failed_checks.pop(code, None)
            if valid:
                alive.append((code, detail or "?", collected[code]))
            else:
                dead_n += 1
        if i < len(candidates) - 1:
            time.sleep(1.0)

    if candidates:
        log(f"checked={len(candidates)} ok={len(alive)} miss={dead_n} err={len(errors)}")

    if alive:
        append_alive(alive)

    state["known"] = sorted(known)
    state["seen_topics"] = sorted(seen_topics)
    state["failed_checks"] = failed_checks
    state["source_backoff"] = backoff.export()
    state["last_run"] = datetime.now(timezone.utc).isoformat()
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=1)
    os.replace(tmp, STATE_FILE)
    log(f"saved: {len(known)}")


if __name__ == "__main__":
    main()
