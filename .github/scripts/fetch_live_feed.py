#!/usr/bin/env python3
"""
Real-World Live Parody Feed Pipeline for Vibe Coder Simulator.
Uses ONLY Python 3 standard library (zero pip installs) so it runs in ~3s on GitHub Actions.

Fetches live public signals:
  1. Official AI provider status APIs (OpenAI, Anthropic) -> provider_status + outage parody posts
  2. Public YouTube Atom RSS feeds of top dev creators (Theo, Fireship, ThePrimeTime)
  3. Hacker News top stories filtered for AI / LLM / coding / indie dev topics
  4. Optional X API v2 recent search when X_BEARER_TOKEN env var is provided

Runs EVERY output string through a strict case-preserving Parody Sanitizer and verifies
ZERO leaked real brand names appear in the generated live_feed.json.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import hashlib
import html
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

USER_AGENT = "VibeCoderSimLiveFeed/2.0 (+https://rogerstheboss12-coder.github.io/vibe-coder-sim-demo/)"
SOURCE_TIMEOUT_SEC = 8.0
MAX_ITEMS = 20

# Strict parody replacement map (ordered longest-first at runtime).
# Keys here are ONLY used for sanitizing incoming real-world text into parody names.
PARODY_REPLACEMENTS: list[tuple[str, str, bool]] = [
    # (source, target, strict_word_boundary)
    # Multi-word & compound names first
    ("Sam Altman", "Sammy A.", True),
    ("Dario Amodei", "Darrio A.", True),
    ("Sundar Pichai", "Sundarr P.", True),
    ("Elon Musk", "Elno M.", True),
    ("Theo Browne", "Teo Broun", True),
    ("ThePrimeagen", "Primageon", False),
    ("ThePrimeTime", "Primageon", False),
    ("Hacker News", "Hackr Nooz", True),
    ("Y Combinator", "Why Combinator", True),
    ("Apple Silicon", "Pear Silicon", True),
    ("Mac Studio", "Mack Studio", True),
    ("Mac Mini", "Mack Mini", True),
    ("MacBook Pro", "MackBook Pro", True),
    ("MacBook Air", "MackBook Air", True),
    ("MacBook", "MackBook", False),
    ("macOS", "MackOS", False),
    ("iPhone", "EyePhone", False),
    ("iPad", "EyePad", False),
    ("ChatGPT", "ChatGTP", False),
    ("DeepSeek", "DeepPeek", False),
    ("Windsurf", "Windserf", False),
    ("Anthropic", "Anthrotick", False),
    ("Microsoft", "Macrosoft", False),
    ("Primeagen", "Primageon", False),
    ("Fireship", "Firechip", False),
    ("YouTube", "YooTub", False),
    ("Discord", "Discourse", False),
    ("Twitter", "Yitter", False),
    ("OpenAI", "OpenAyy", False),
    ("GitHub", "Githob", False),
    ("Google", "Goolge", False),
    ("Gemini", "Geminai", False),
    ("Claude", "Clawd", False),
    ("Reddit", "Reddot", False),
    ("Cursor", "Cursr", False),
    ("Vercel", "Vercell", True),
    ("Nvidia", "Nvidya", False),
    ("t3dotgg", "t3dotteo", False),
    ("Ko-fi", "Ko-fee", True),
    # Shorter tokens strictly require word boundaries to avoid mangling unrelated English words
    ("Apple", "Pear", True),
    ("Steam", "Fume", True),
    ("Theo", "Teo", True),
    ("Meta", "Metta", True),
    ("Elon", "Elno", True),
    ("Zoom", "Zoon", True),
    ("GPT", "GTP", True),
    ("Mac", "Mack", True),
]

# Precompile case-insensitive regexes
_COMPILED_RULES: list[tuple[re.Pattern[str], str]] = []
for _src, _dst, _word_only in PARODY_REPLACEMENTS:
    _esc = re.escape(_src)
    if _word_only:
        _pat = re.compile(rf"(?<![A-Za-z]){_esc}(?![A-Za-z])", re.IGNORECASE)
    else:
        _pat = re.compile(_esc, re.IGNORECASE)
    _COMPILED_RULES.append((_pat, _dst))

# Forbidden real brand patterns for post-generation leak verification
LEAK_CHECK_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (src, pat)
    for (src, _dst, _wb), (pat, _t) in zip(PARODY_REPLACEMENTS, _COMPILED_RULES)
]

YOUTUBE_CHANNELS: list[dict[str, str]] = [
    {
        "channel_id": "UCbRP3c757lWg9M-U7TyEkXA",
        "author": "@teo_gg",
        "prefix": "New vid:",
    },
    {
        "channel_id": "UCsBjURrPoezykLs9EqgamOA",
        "author": "@firechip_dev",
        "prefix": "100-sec drop:",
    },
    {
        "channel_id": "UCUyeluBRhGPCW4rPe_UvBZQ",
        "author": "@primageon",
        "prefix": "Hot take:",
    },
]

HN_AI_KEYWORDS = re.compile(
    r"\b("
    r"ai|llm|llms|gpt|chatgpt|claude|anthropic|openai|gemini|deepseek|mistral|qwen|llama|"
    r"coding|coder|vibe|agent|agents|agentic|copilot|cursor|windsurf|ide|compiler|"
    r"indie|game\s?dev|godot|unity|unreal|steam|pixel\s?art|shader|"
    r"gpu|gpus|nvidia|cuda|inference|token|tokens|prompt|prompts|benchmark|quantiz\w*|"
    r"mac|macos|macbook|apple|silicon|local\s+model|ollama|gguf|rust|typescript|python|"
    r"github|vercel|startup|developer|programming|outage|rate\s?limit|malware"
    r")\b",
    re.IGNORECASE,
)

HN_HANDLES = [
    "@orange_site_dev",
    "@hn_hot_take",
    "@indie_viber",
    "@bench_watcher",
    "@ship_or_die",
    "@token_burner",
]

HN_PREFIXES = [
    "Dev feed buzzing:",
    "Everyone on Hackr Nooz arguing over:",
    "Trending in the vibe-coding trenches:",
    "Meanwhile on the dev timeline:",
    "Benchmarks & drama:",
    "Indie dev radar:",
]

FALLBACK_POSTS: list[dict[str, str]] = [
    {
        "author": "@teo_gg",
        "text": "If you leave 50% Clawd quota untouched before reset you are leaving free game progress on the table.",
        "tag": "creator",
        "event_hint": "reset_rush_3h",
    },
    {
        "author": "@firechip_dev",
        "text": "Frontier models dropped again in 100 seconds and half of indie dev Yitter just abandoned their backlog.",
        "tag": "creator",
        "event_hint": "model_launch_at_work",
    },
    {
        "author": "@primageon",
        "text": "Stop hitting Accept All when Cursr deletes 300 lines and labels it 'simplified for clarity'!",
        "tag": "creator",
        "event_hint": "context_rot",
    },
    {
        "author": "@indie_viber",
        "text": "Stacked two Mack Minis under the desk so local weights keep shipping even when cloud APIs melt down.",
        "tag": "tech_news",
        "event_hint": "",
    },
]


def _match_case(matched: str, target: str) -> str:
    if matched.isupper() and not matched.islower():
        return target.upper()
    if matched.islower() and not matched.isupper():
        return target.lower()
    return target


def sanitize_parody(text: str) -> str:
    """Case-preserving strict parody sanitizer."""
    if not text:
        return ""
    cleaned = html.unescape(text)
    cleaned = (
        cleaned.replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("\u201c", '"')
        .replace("\u201d", '"')
        .replace("\u2014", " - ")
        .replace("\u2013", "-")
        .replace("\u2026", "...")
    )
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    for pattern, target in _COMPILED_RULES:
        cleaned = pattern.sub(lambda m, t=target: _match_case(m.group(0), t), cleaned)
    return cleaned


def find_brand_leaks(payload_text: str) -> list[str]:
    """Return list of leaked real brand names found in serialized text."""
    leaks: list[str] = []
    for src, pattern in LEAK_CHECK_PATTERNS:
        m = pattern.search(payload_text)
        if m:
            leaks.append(f"{src} (matched '{m.group(0)}')")
    return leaks


def classify_event_hint(text: str) -> str:
    lower = text.lower()
    if any(k in lower for k in ["malware", "wiper", "compromised", "trojan", "supply chain", "crypto-miner", "vulnerability"]):
        return "clawd_mac_malware"
    if any(k in lower for k in ["didn't reset", "not resetting", "stuck at 00:00", "quota freeze", "quota bug"]):
        return "openai_no_reset"
    if any(k in lower for k in ["new model", "frontier model", "just dropped", "shadow drop", "model launch", "release", "announcing"]):
        return "model_launch_at_work"
    if any(k in lower for k in ["529", "overloaded", "outage", "degraded", "incident", "elevated error", "down"]):
        return "rate_limit_529"
    if any(k in lower for k in ["nerfed", "quantized", "lobotomized", "got dumb", "dumber"]):
        return "silent_quantization"
    if any(k in lower for k in ["reset in 3", "3-hour reset", "unused quota"]):
        return "reset_rush_3h"
    if any(k in lower for k in ["deleted my", "context rot", "hallucinat", "simplified for clarity"]):
        return "context_rot"
    if any(k in lower for k in ["viral", "blew up", "wishlist", "indie hit"]):
        return "viral_devlog"
    if any(k in lower for k in ["hackathon", "game jam", "48-hour"]):
        return "weekend_hackathon"
    return ""


def _http_get_bytes(url: str, timeout: float = SOURCE_TIMEOUT_SEC, headers: dict[str, str] | None = None) -> bytes:
    req_headers = {"User-Agent": USER_AGENT, "Accept": "application/json, application/xml, text/xml, */*"}
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, headers=req_headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read(2 * 1024 * 1024)


def _http_get_json(url: str, timeout: float = SOURCE_TIMEOUT_SEC, headers: dict[str, str] | None = None) -> Any:
    raw = _http_get_bytes(url, timeout=timeout, headers=headers)
    return json.loads(raw.decode("utf-8", errors="replace"))


def _make_item(
    source_key: str,
    author: str,
    raw_text: str,
    tag: str,
    published_at: str,
    event_hint: str | None = None,
    classify_source: str | None = None,
) -> dict[str, str]:
    clean_author = sanitize_parody(author)
    clean_text = sanitize_parody(raw_text)
    if len(clean_text) > 195:
        clean_text = clean_text[:192].rstrip() + "..."
    hint_input = classify_source if classify_source is not None else raw_text
    hint = event_hint if event_hint is not None else classify_event_hint(hint_input)
    item_id = hashlib.sha256(f"{source_key}|{clean_author}|{clean_text}".encode("utf-8")).hexdigest()[:16]
    return {
        "id": item_id,
        "author": clean_author,
        "text": clean_text,
        "tag": tag,
        "event_hint": hint,
        "published_at": published_at,
    }


def _map_statuspage_indicator(indicator: str, description: str) -> str:
    ind = (indicator or "").strip().lower()
    desc = (description or "").strip().lower()
    if ind in ("critical", "major") or "major outage" in desc or "outage" in desc:
        return "outage"
    if ind in ("minor", "maintenance") or "degraded" in desc or "partial" in desc or "incident" in desc:
        return "degraded"
    return "online"


def fetch_provider_status(
    url: str,
    provider_key: str,
    parody_name: str,
    status_handle: str,
    now_iso: str,
) -> tuple[str, list[dict[str, str]], bool]:
    """Fetch Atlassian Statuspage v2 status.json and map to online/degraded/outage."""
    try:
        data = _http_get_json(url, timeout=SOURCE_TIMEOUT_SEC)
        status_obj = data.get("status", {}) if isinstance(data, dict) else {}
        indicator = str(status_obj.get("indicator", "none"))
        description = str(status_obj.get("description", "All Systems Operational"))
        mapped = _map_statuspage_indicator(indicator, description)
        posts: list[dict[str, str]] = []
        if mapped in ("degraded", "outage"):
            severity_label = "MAJOR OUTAGE" if mapped == "outage" else "DEGRADED PERFORMANCE"
            raw_post = f"{parody_name} Status Alert [{severity_label}]: {description} — devs switching to local Mack Mini weights!"
            posts.append(
                _make_item(
                    source_key=f"status:{provider_key}:{mapped}",
                    author=status_handle,
                    raw_text=raw_post,
                    tag="status",
                    published_at=now_iso,
                    event_hint="rate_limit_529",
                )
            )
        return mapped, posts, True
    except Exception as exc:
        print(f"[live-feed] status fetch warning ({provider_key}): {exc}", file=sys.stderr)
        return "online", [], False


def fetch_youtube_creator(channel: dict[str, str], now_iso: str, limit: int = 3) -> tuple[list[dict[str, str]], bool]:
    """Fetch public YouTube Atom RSS feed for a dev creator."""
    url = f"https://www.youtube.com/feeds/videos.xml?channel_id={channel['channel_id']}"
    try:
        raw_xml = _http_get_bytes(url, timeout=SOURCE_TIMEOUT_SEC)
        root = ET.fromstring(raw_xml)
        ns = {"atom": "http://www.w3.org/2005/Atom"}
        entries = root.findall("atom:entry", ns)
        items: list[dict[str, str]] = []
        for entry in entries[:limit]:
            title_el = entry.find("atom:title", ns)
            pub_el = entry.find("atom:published", ns)
            vid_el = entry.find("atom:id", ns)
            title = (title_el.text or "").strip() if title_el is not None else ""
            if not title:
                continue
            published_at = (pub_el.text or now_iso).strip() if pub_el is not None else now_iso
            vid_id = (vid_el.text or title).strip() if vid_el is not None else title
            raw_text = f"{channel['prefix']} \"{title}\""
            items.append(
                _make_item(
                    source_key=f"yt:{vid_id}",
                    author=channel["author"],
                    raw_text=raw_text,
                    tag="creator",
                    published_at=published_at,
                    classify_source=title,
                )
            )
        return items, len(items) > 0
    except Exception as exc:
        print(f"[live-feed] creator RSS warning ({channel['author']}): {exc}", file=sys.stderr)
        return [], False


def _fetch_hn_item(story_id: int) -> dict[str, Any] | None:
    try:
        data = _http_get_json(f"https://hacker-news.firebaseio.com/v0/item/{story_id}.json", timeout=6.0)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def fetch_hacker_news_ai(now_iso: str, max_posts: int = 9) -> tuple[list[dict[str, str]], bool]:
    """Fetch top Hacker News stories and filter for AI / LLM / coding / indie dev titles."""
    try:
        story_ids = _http_get_json("https://hacker-news.firebaseio.com/v0/topstories.json", timeout=SOURCE_TIMEOUT_SEC)
        if not isinstance(story_ids, list):
            return [], False
        candidate_ids = [int(sid) for sid in story_ids[:45] if isinstance(sid, int)]
        stories: list[dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
            for res in pool.map(_fetch_hn_item, candidate_ids):
                if res is not None:
                    stories.append(res)

        items: list[dict[str, str]] = []
        for idx, st in enumerate(stories):
            title = str(st.get("title", "")).strip()
            if not title or not HN_AI_KEYWORDS.search(title):
                continue
            score = int(st.get("score", 0) or 0)
            ts = st.get("time")
            if isinstance(ts, (int, float)) and ts > 0:
                pub_iso = datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            else:
                pub_iso = now_iso
            handle = HN_HANDLES[len(items) % len(HN_HANDLES)]
            prefix = HN_PREFIXES[len(items) % len(HN_PREFIXES)]
            score_note = f" ({score} pts)" if score >= 30 else ""
            raw_text = f"{prefix} \"{title}\"{score_note}"
            items.append(
                _make_item(
                    source_key=f"hn:{st.get('id', idx)}",
                    author=handle,
                    raw_text=raw_text,
                    tag="tech_news",
                    published_at=pub_iso,
                    classify_source=title,
                )
            )
            if len(items) >= max_posts:
                break
        return items, len(stories) > 0
    except Exception as exc:
        print(f"[live-feed] HN fetch warning: {exc}", file=sys.stderr)
        return [], False


def fetch_optional_x_posts(now_iso: str, max_posts: int = 5) -> tuple[list[dict[str, str]], bool]:
    """Optional live X API v2 search hook when X_BEARER_TOKEN env var is set."""
    token = os.environ.get("X_BEARER_TOKEN", "").strip()
    if not token:
        return [], False
    try:
        query = urllib.parse.quote("(vibe coding OR indiedev OR LLM OR AI coding) -is:retweet lang:en")
        url = (
            f"https://api.twitter.com/2/tweets/search/recent"
            f"?query={query}&max_results={max(10, min(max_posts * 2, 20))}"
            f"&tweet.fields=created_at,author_id&expansions=author_id&user.fields=username"
        )
        data = _http_get_json(url, timeout=SOURCE_TIMEOUT_SEC, headers={"Authorization": f"Bearer {token}"})
        tweets = data.get("data", []) if isinstance(data, dict) else []
        users_by_id: dict[str, str] = {}
        includes = data.get("includes", {}) if isinstance(data, dict) else {}
        for u in includes.get("users", []) if isinstance(includes, dict) else []:
            if isinstance(u, dict) and u.get("id") and u.get("username"):
                users_by_id[str(u["id"])] = f"@{u['username']}"
        items: list[dict[str, str]] = []
        for tw in tweets[:max_posts]:
            if not isinstance(tw, dict):
                continue
            text = str(tw.get("text", "")).strip()
            # Strip t.co links for clean ticker copy
            text = re.sub(r"https?://t\.co/\S+", "", text).strip()
            if len(text) < 12:
                continue
            author = users_by_id.get(str(tw.get("author_id", "")), "@live_yitter")
            pub_iso = str(tw.get("created_at", now_iso))
            items.append(
                _make_item(
                    source_key=f"x:{tw.get('id', len(items))}",
                    author=author,
                    raw_text=text,
                    tag="live_y",
                    published_at=pub_iso,
                )
            )
        return items, len(items) > 0
    except Exception as exc:
        print(f"[live-feed] optional X API warning: {exc}", file=sys.stderr)
        return [], False


def build_live_feed() -> dict[str, Any]:
    now_iso = datetime.datetime.now(tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    provider_status: dict[str, str] = {
        "clawd": "online",
        "openayy": "online",
        "geminai": "online",
    }

    status_items: list[dict[str, str]] = []
    creator_items: list[dict[str, str]] = []
    hn_items: list[dict[str, str]] = []
    x_items: list[dict[str, str]] = []
    live_sources_ok = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        f_openai = pool.submit(
            fetch_provider_status,
            "https://status.openai.com/api/v2/status.json",
            "openayy",
            "OpenAyy",
            "@openayy_status",
            now_iso,
        )
        f_anthropic = pool.submit(
            fetch_provider_status,
            "https://status.anthropic.com/api/v2/status.json",
            "clawd",
            "Clawd",
            "@clawd_status",
            now_iso,
        )
        f_yt = [pool.submit(fetch_youtube_creator, ch, now_iso, 3) for ch in YOUTUBE_CHANNELS]
        f_hn = pool.submit(fetch_hacker_news_ai, now_iso, 10)
        f_x = pool.submit(fetch_optional_x_posts, now_iso, 5)

        openayy_st, openayy_posts, openayy_ok = f_openai.result()
        provider_status["openayy"] = openayy_st
        status_items.extend(openayy_posts)
        if openayy_ok:
            live_sources_ok += 1

        clawd_st, clawd_posts, clawd_ok = f_anthropic.result()
        provider_status["clawd"] = clawd_st
        status_items.extend(clawd_posts)
        if clawd_ok:
            live_sources_ok += 1

        for fut in f_yt:
            yt_posts, yt_ok = fut.result()
            creator_items.extend(yt_posts)
            if yt_ok:
                live_sources_ok += 1

        hn_posts, hn_ok = f_hn.result()
        hn_items.extend(hn_posts)
        if hn_ok:
            live_sources_ok += 1

        x_posts, x_ok = f_x.result()
        x_items.extend(x_posts)
        if x_ok:
            live_sources_ok += 1

    # Sort creator items newest first
    creator_items.sort(key=lambda it: it.get("published_at", ""), reverse=True)

    # Interleave: status alerts first, then optional live X, then creator + HN interleaved for variety
    combined: list[dict[str, str]] = []
    combined.extend(status_items)
    combined.extend(x_items)

    max_len = max(len(creator_items), len(hn_items))
    for i in range(max_len):
        if i < len(creator_items):
            combined.append(creator_items[i])
        if i < len(hn_items):
            combined.append(hn_items[i])

    # Deduplicate by id & text
    deduped: list[dict[str, str]] = []
    seen: set[str] = set()
    for it in combined:
        key = it["id"]
        if key in seen or not it["text"]:
            continue
        seen.add(key)
        deduped.append(it)
        if len(deduped) >= MAX_ITEMS:
            break

    # Graceful fallback if network completely unreachable
    if not deduped:
        for idx, fb in enumerate(FALLBACK_POSTS):
            deduped.append(
                _make_item(
                    source_key=f"fallback:{idx}",
                    author=fb["author"],
                    raw_text=fb["text"],
                    tag=fb["tag"],
                    published_at=now_iso,
                    event_hint=fb["event_hint"],
                )
            )

    payload: dict[str, Any] = {
        "updated_at": now_iso,
        "source_mode": "live_world" if live_sources_ok > 0 else "fallback",
        "provider_status": provider_status,
        "items": deduped[:MAX_ITEMS],
    }
    return payload


def main() -> int:
    default_out = Path(__file__).resolve().parent.parent / "build" / "web" / "live_feed.json"
    parser = argparse.ArgumentParser(description="Fetch & parody-sanitize live dev world feed.")
    parser.add_argument("--output", "-o", type=Path, default=default_out, help="Output JSON file path")
    args = parser.parse_args()

    payload = build_live_feed()
    serialized = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"

    # Strict leak check across the entire serialized JSON!
    leaks = find_brand_leaks(serialized)
    if leaks:
        print(f"[ERROR] Parody sanitizer leak detected: {leaks}", file=sys.stderr)
        return 2

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(serialized, encoding="utf-8")
    print(
        f"[live-feed] Wrote {len(payload['items'])} sanitized items "
        f"(mode={payload['source_mode']}, status={payload['provider_status']}) -> {args.output}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
