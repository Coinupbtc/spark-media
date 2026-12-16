"""Owner Taste Digest + 30-Day Dislike Archive & Purge for Spark Media.

Stdlib-only module. Wired into ``spark_media.py`` via :func:`bind`.

Responsibilities
----------------
* Distill the owner's 👍/👎 ratings + verbatim notes into a Markdown
  "Taste Profile" using the local llama.cpp server on ``:8888``.
* Archive 👎 items out of the main gallery (hidden) once digested.
* Purge archived 👎 items after a configurable retention window
  (default 30 days) while *remembering* their hashes so the digest never
  forgets the lesson.
* Expose HTML renderers for ``/archived`` and ``/taste``.
* Provide ``periodic_housekeeping()`` for the existing 15-minute loop in
  ``spark_media.serve()``.
"""

from __future__ import annotations

import html
import json
import os
import sqlite3
import threading
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Module-level wiring (bound by spark_media.py via bind())
# ---------------------------------------------------------------------------

sm: Any = None

LLM_BASE = "http://127.0.0.1:8888/v1"
DEFAULT_PROFILE_PATH = Path.home() / "Documents" / "Obsidian" / "wiki" / "personal" / "media-taste-profile.md"
DEFAULT_RETENTION_DAYS = 30
DEFAULT_SETTLE_MINUTES = 30

_digest_lock = threading.Lock()


def bind(spark_media_mod: Any) -> None:
    """Bind the parent ``spark_media`` module so we can reach its helpers."""
    global sm
    sm = spark_media_mod


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _today() -> str:
    return datetime.now().strftime("%Y-%m-%d")


def _sha12(sha256: str | None) -> str:
    return (sha256 or "")[:12]


def _truncate(text: str | None, limit: int = 260) -> str:
    if not text:
        return ""
    text = " ".join(str(text).split())
    if len(text) <= limit:
        return text
    return text[: limit - 1].rstrip() + "…"


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return None
    if dt.tzinfo is None:
        dt = dt.astimezone()
    return dt


def _fmt_bytes(n: int | float | None) -> str:
    try:
        n = float(n or 0)
    except (TypeError, ValueError):
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _fmt_dur(seconds: float | int | None) -> str:
    try:
        s = int(float(seconds or 0))
    except (TypeError, ValueError):
        return ""
    if s <= 0:
        return ""
    m, s = divmod(s, 60)
    h, m = divmod(m, 60)
    if h:
        return f"{h}:{m:02d}:{s:02d}"
    return f"{m}:{s:02d}"


# ---------------------------------------------------------------------------
# Config accessors
# ---------------------------------------------------------------------------


def profile_path() -> Path:
    """Resolve the configured taste-profile Markdown path."""
    raw: str | None = None
    if sm is not None:
        try:
            raw = sm.load_config().get("taste_profile_path")
        except Exception:
            raw = None
    if not raw:
        return DEFAULT_PROFILE_PATH
    return Path(str(raw)).expanduser()


def retention_days() -> int:
    """Configured archive retention window in days (>= 1)."""
    days = DEFAULT_RETENTION_DAYS
    if sm is not None:
        try:
            days = int(sm.load_config().get("archive_retention_days", DEFAULT_RETENTION_DAYS))
        except Exception:
            days = DEFAULT_RETENTION_DAYS
    return max(1, days)


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


def ensure_schema(c: sqlite3.Connection) -> None:
    """Idempotently add digest/archive columns, neutral-comment support, parts columns, and purged_hashes."""
    row = c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='feedback'").fetchone()
    tbl_sql = (row[0] if row and row[0] else "")
    if tbl_sql and "CHECK(rating IN ('liked', 'disliked'))" in tbl_sql:
        # Migrate feedback table to also allow neutral comments (rating = '').
        has_dig = "digested_at" in tbl_sql
        has_arc = "archived_at" in tbl_sql
        c.execute(
            """
            CREATE TABLE feedback_new (
              item_id INTEGER PRIMARY KEY REFERENCES items(id) ON DELETE CASCADE,
              rating TEXT NOT NULL DEFAULT '' CHECK(rating IN ('', 'liked', 'disliked')),
              note TEXT DEFAULT '',
              updated_at TEXT NOT NULL,
              digested_at TEXT DEFAULT '',
              archived_at TEXT DEFAULT ''
            )
            """
        )
        c.execute(
            f"INSERT INTO feedback_new(item_id, rating, note, updated_at, digested_at, archived_at) "
            f"SELECT item_id, rating, note, updated_at, "
            f"{'coalesce(digested_at, \"\")' if has_dig else '\"\"'}, "
            f"{'coalesce(archived_at, \"\")' if has_arc else '\"\"'} FROM feedback"
        )
        c.execute("DROP TABLE feedback")
        c.execute("ALTER TABLE feedback_new RENAME TO feedback")
        c.execute("CREATE INDEX IF NOT EXISTS feedback_rating ON feedback(rating, updated_at DESC)")

    for ddl in (
        "ALTER TABLE feedback ADD COLUMN digested_at TEXT DEFAULT ''",
        "ALTER TABLE feedback ADD COLUMN archived_at TEXT DEFAULT ''",
        "ALTER TABLE items ADD COLUMN is_part INTEGER DEFAULT 0",
        "ALTER TABLE items ADD COLUMN part_of TEXT DEFAULT ''",
    ):
        try:
            c.execute(ddl)
        except sqlite3.OperationalError:
            pass

    c.execute(
        """
        CREATE TABLE IF NOT EXISTS purged_hashes (
          sha256 TEXT PRIMARY KEY,
          purged_at TEXT NOT NULL,
          rating TEXT DEFAULT 'disliked',
          note TEXT DEFAULT '',
          orig_path TEXT DEFAULT '',
          kind TEXT DEFAULT '',
          project TEXT DEFAULT '',
          prompt TEXT DEFAULT ''
        )
        """
    )
    c.execute("CREATE INDEX IF NOT EXISTS feedback_archived ON feedback(archived_at)")
    c.execute("CREATE INDEX IF NOT EXISTS items_part ON items(hidden, is_part, created_at DESC)")
    c.commit()


_RAW_CLIP_RE = None
_GENERIC_DIRS = frozenset({
    "output", "videos", "clips", "final", "parts", "renders", "stills",
    "images", "audio", "mv-drafts", "compiles", "store", "media-library",
})
_SUB_BUCKETS = frozenset({"drafts", "takes", "v2", "v3", "h3test", "clips", "finals"})


def refresh_parts(c: sqlite3.Connection) -> dict:
    """Identify shorter component clips that were combined into a longer video.

    Marks ``items.is_part = 1`` and ``items.part_of = <parent label>`` so the
    homepage shows only the combined/standalone media while component clips live
    in the segregated ``🎞 Source clips`` tab.
    """
    import re
    global _RAW_CLIP_RE
    if _RAW_CLIP_RE is None:
        _RAW_CLIP_RE = re.compile(
            r"^(?:h3-|h3i2v-|shot-\d|seg[-_]?\d|clip-\d+s|block[-_]?\d|c\d+t?\.|ordinooki-\d+|\d{3}-still)",
            re.IGNORECASE,
        )

    parts: dict[int, str] = {}
    rows = c.execute(
        "SELECT id, kind, tier, duration, orig_path, meta FROM items WHERE hidden=0 AND kind='video'"
    ).fetchall()
    by_id = {int(r["id"]): r for r in rows}

    # 1. Explicit Studio compiles (meta.spec.clips)
    for r in rows:
        if r["tier"] == "compile" and r["meta"]:
            try:
                meta = json.loads(r["meta"] or "{}")
            except (ValueError, TypeError):
                meta = {}
            spec = meta.get("spec") if isinstance(meta, dict) else None
            if isinstance(spec, dict) and isinstance(spec.get("clips"), list):
                label = f"compile #{r['id']}"
                for cl in spec["clips"]:
                    if isinstance(cl, dict) and str(cl.get("id", "")).isdigit():
                        cid = int(cl["id"])
                        if cid != int(r["id"]) and cid in by_id:
                            parts.setdefault(cid, label)

    # 2. Episode takes whose episode already has a combined cut/final/finish item
    try:
        ep_rows = c.execute(
            "SELECT id, code, cut_item, final_item, finish_item FROM episodes "
            "WHERE cut_item IS NOT NULL OR final_item IS NOT NULL OR finish_item IS NOT NULL"
        ).fetchall()
        cut_ids = set()
        for ep in ep_rows:
            parent_id = ep["finish_item"] or ep["final_item"] or ep["cut_item"]
            if parent_id:
                cut_ids.add(int(parent_id))
            label = f"{ep['code'] or ('ep ' + str(ep['id']))} cut"
            for tk in c.execute(
                "SELECT t.item_id FROM takes t JOIN shots s ON s.id=t.shot_id WHERE s.episode_id=? AND t.item_id IS NOT NULL",
                (ep["id"],),
            ):
                tid = int(tk["item_id"])
                if tid not in cut_ids and tid in by_id:
                    parts.setdefault(tid, label)
    except sqlite3.OperationalError:
        cut_ids = set()

    # 3. Folder-level assemblies (h3-chain, /takes/, /productions/.../rough/, multi-clip project dirs)
    by_group: dict[str, list[sqlite3.Row]] = {}
    for r in rows:
        p = Path(r["orig_path"] or "")
        parent = p.parent
        parent_name = parent.name.lower()
        # Any clip inside a /takes/ folder or /productions/<show>/<ep>/rough/ folder (when not the cut itself)
        if parent_name == "takes" or ("/productions/" in str(p) and parent_name == "rough"):
            if int(r["id"]) not in cut_ids:
                parts.setdefault(int(r["id"]), f"{parent.parent.name} cut")
            continue
        group_dir = str(parent.parent) if parent_name in _SUB_BUCKETS else str(parent)
        by_group.setdefault(group_dir, []).append(r)

    for gdir, items in by_group.items():
        if len(items) < 2:
            continue
        gname = Path(gdir).name.lower()
        # Separate assembly candidates vs raw clips
        assemblies = []
        for r in items:
            p = Path(r["orig_path"] or "")
            dur = float(r["duration"] or 0.0)
            in_sub = p.parent.name.lower() in ("drafts", "takes", "v2", "v3", "h3test", "clips")
            if dur >= 8.0 and not _RAW_CLIP_RE.match(p.name) and not in_sub:
                assemblies.append((dur, p.name, int(r["id"])))
        if not assemblies:
            # Also check drafts/rough-cut inside sub-buckets
            for r in items:
                p = Path(r["orig_path"] or "")
                dur = float(r["duration"] or 0.0)
                if dur >= 10.0 and ("rough-cut" in p.name.lower() or "compile" in p.name.lower()):
                    assemblies.append((dur, p.name, int(r["id"])))
        if not assemblies:
            continue
        assemblies.sort(reverse=True)
        max_dur, best_name, best_id = assemblies[0]
        is_generic = gname in _GENERIC_DIRS
        for r in items:
            rid = int(r["id"])
            if rid == best_id:
                continue
            p = Path(r["orig_path"] or "")
            dur = float(r["duration"] or 0.0)
            in_sub = p.parent.name.lower() in ("drafts", "takes", "v2", "v3", "h3test")
            is_raw = bool(_RAW_CLIP_RE.match(p.name)) or in_sub or ("lipsync" in p.name.lower())
            # In generic dump folders (like MiniMax-H3/output or studio-proofs/final), ONLY mark explicit
            # numbered component pairs (e.g. ordinooki-01/02 -> ordinookis-gambling-trenches.mp4), never
            # unrelated h3-* standalone renders.
            if is_generic:
                if re.match(r"^(?:ordinooki-\d+|shot-\d|c\d+t?\.|seg[-_]?\d)", p.name, re.I) and 0 < dur < max_dur * 0.78:
                    parts.setdefault(rid, best_name)
                continue
            if is_raw and 0 < dur < max_dur * 0.78:
                parts.setdefault(rid, best_name)

    c.execute("UPDATE items SET is_part=0, part_of='' WHERE coalesce(is_part,0) != 0")
    if parts:
        c.executemany(
            "UPDATE items SET is_part=1, part_of=? WHERE id=?",
            [(lbl[:120], iid) for iid, lbl in parts.items()],
        )
    c.commit()
    return {"parts": len(parts)}


def is_purged(c: sqlite3.Connection, sha256: str) -> bool:
    """True if this content hash was already purged (never re-ingest)."""
    if not sha256:
        return False
    row = c.execute("SELECT 1 FROM purged_hashes WHERE sha256=? LIMIT 1", (sha256,)).fetchone()
    return row is not None


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------


def pending_stats(c: sqlite3.Connection) -> dict:
    """Counts used by the UI and the auto-digest scheduler."""
    undigested = c.execute(
        """
        SELECT COUNT(*) FROM feedback f JOIN items i ON i.id=f.item_id
        WHERE (coalesce(f.digested_at,'')='' OR f.digested_at < f.updated_at)
        """
    ).fetchone()[0]

    disliked_unarchived = c.execute(
        """
        SELECT COUNT(*) FROM feedback f JOIN items i ON i.id=f.item_id
        WHERE f.rating='disliked' AND i.hidden=0
        """
    ).fetchone()[0]

    archived = c.execute(
        """
        SELECT COUNT(*) FROM feedback f JOIN items i ON i.id=f.item_id
        WHERE i.hidden=1 AND coalesce(f.archived_at,'') != ''
        """
    ).fetchone()[0]

    liked = c.execute("SELECT COUNT(*) FROM feedback WHERE rating='liked'").fetchone()[0]
    commented = c.execute("SELECT COUNT(*) FROM feedback WHERE rating='' AND coalesce(note,'') != ''").fetchone()[0]

    try:
        purged = c.execute("SELECT COUNT(*) FROM purged_hashes").fetchone()[0]
    except sqlite3.OperationalError:
        purged = 0

    latest = c.execute(
        """
        SELECT MAX(f.updated_at) FROM feedback f JOIN items i ON i.id=f.item_id
        WHERE (coalesce(f.digested_at,'')='' OR f.digested_at < f.updated_at)
        """
    ).fetchone()[0]

    return {
        "undigested": int(undigested or 0),
        "disliked_unarchived": int(disliked_unarchived or 0),
        "archived": int(archived or 0),
        "liked": int(liked or 0),
        "commented": int(commented or 0),
        "purged": int(purged or 0),
        "latest_updated_at": latest or "",
    }


# ---------------------------------------------------------------------------
# Corpus gathering
# ---------------------------------------------------------------------------


def _row_to_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def _gather_corpus(c: sqlite3.Connection) -> dict:
    """Collect every rated item (visible + archived) plus purged hashes."""
    rows = c.execute(
        """
        SELECT f.item_id, f.rating, f.note, f.updated_at, f.digested_at, f.archived_at,
               i.sha256, i.kind, i.tier, i.project, i.prompt, i.vision, i.model, i.seed,
               i.steps, i.width, i.height, i.duration, i.bytes, i.hidden, i.store_path, i.orig_path
        FROM feedback f JOIN items i ON i.id=f.item_id
        ORDER BY (f.note != '') DESC, f.updated_at DESC
        """
    ).fetchall()

    liked: list[dict] = []
    disliked: list[dict] = []
    commented: list[dict] = []
    for row in rows:
        d = _row_to_dict(row)
        if d.get("rating") == "liked":
            liked.append(d)
        elif d.get("rating") == "disliked":
            disliked.append(d)
        elif (d.get("note") or "").strip():
            commented.append(d)

    purged: list[dict] = []
    try:
        prows = c.execute(
            """
            SELECT sha256, purged_at, rating, note, orig_path, kind, project, prompt
            FROM purged_hashes ORDER BY purged_at DESC
            """
        ).fetchall()
        purged = [_row_to_dict(r) for r in prows]
    except sqlite3.OperationalError:
        purged = []

    return {"liked": liked, "disliked": disliked, "commented": commented, "purged": purged}


# ---------------------------------------------------------------------------
# Deterministic fallback profile
# ---------------------------------------------------------------------------


def _deterministic_profile_md(corpus: dict, now_iso: str, model_used: str = "deterministic") -> str:
    """Build a clean Markdown taste profile without any LLM."""
    liked = corpus.get("liked", [])
    disliked = corpus.get("disliked", [])
    purged = corpus.get("purged", [])

    lines: list[str] = []
    lines.append("---")
    lines.append("title: Owner Media Taste Profile (Spark Media)")
    lines.append("tags: [personal, media, taste, spark-media]")
    lines.append("status: active")
    lines.append(f"updated: {_today()}")
    lines.append("auto_generated: true")
    lines.append(f"digest_model: {model_used}")
    lines.append(f'counts: "{len(liked)} liked, {len(disliked)} disliked, {len(purged)} archived/purged"')
    lines.append("---")
    lines.append("")
    lines.append("# Owner Media Taste Profile")
    lines.append("")
    lines.append(f"_Generated {now_iso} by {model_used}._")
    lines.append("")

    lines.append("## Quick Rules for AI Generators (Read Before Rendering)")
    lines.append("")
    if disliked:
        lines.append("- Avoid the patterns listed under **Disliked Patterns** below.")
    if liked:
        lines.append("- Lean into the patterns listed under **Liked Patterns** below.")
    if not liked and not disliked:
        lines.append("- No ratings yet — rate a few renders to seed the profile.")
    lines.append("")

    lines.append("## Disliked Patterns & Owner Notes")
    lines.append("")
    if not disliked and not purged:
        lines.append("_No dislikes recorded yet._")
    else:
        for d in disliked:
            note = _truncate(d.get("note"), 400)
            prompt = _truncate(d.get("prompt"), 200)
            kind = d.get("kind") or "?"
            project = d.get("project") or "?"
            lines.append(f"- **[{kind}/{project}]** {prompt or '(no prompt)'}")
            if note:
                lines.append(f"  - 👎 Owner note: _{note}_")
        for p in purged:
            note = _truncate(p.get("note"), 400)
            prompt = _truncate(p.get("prompt"), 200)
            kind = p.get("kind") or "?"
            project = p.get("project") or "?"
            lines.append(f"- **[{kind}/{project}]** (purged) {prompt or '(no prompt)'}")
            if note:
                lines.append(f"  - 👎 Owner note: _{note}_")
    lines.append("")

    lines.append("## Liked Patterns & Owner Notes")
    lines.append("")
    if not liked:
        lines.append("_No likes recorded yet._")
    else:
        for d in liked:
            note = _truncate(d.get("note"), 400)
            prompt = _truncate(d.get("prompt"), 200)
            kind = d.get("kind") or "?"
            project = d.get("project") or "?"
            lines.append(f"- **[{kind}/{project}]** {prompt or '(no prompt)'}")
            if note:
                lines.append(f"  - 👍 Owner note: _{note}_")
    lines.append("")

    lines.append("## Winning Prompts, Models & Seeds")
    lines.append("")
    winners = [d for d in liked if d.get("prompt")]
    if not winners:
        lines.append("_No liked prompts recorded yet._")
    else:
        for d in winners[:40]:
            model = d.get("model") or "?"
            seed = d.get("seed")
            seed_s = f" seed={seed}" if seed not in (None, "", 0) else ""
            lines.append(f"- `{model}`{seed_s} — {_truncate(d.get('prompt'), 240)}")
    lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Local LLM digest
# ---------------------------------------------------------------------------


def _detect_model(timeout: float = 3.0) -> str | None:
    """Detect a live model id on the local llama.cpp server."""
    if sm is not None:
        try:
            model = sm.episodes.detect_vision_model(timeout=timeout)
            if model:
                return str(model)
        except Exception:
            pass
    try:
        req = urllib.request.Request(f"{LLM_BASE}/models", method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        models = data.get("data") or []
        if models:
            return str(models[0].get("id") or "")
    except Exception:
        return None
    return None


def _build_digest_text(corpus: dict, cap: int = 1500) -> str:
    """Compact text digest of the corpus, prioritizing owner notes + quantitative hit-rate summary."""
    liked = corpus.get("liked", [])
    disliked = corpus.get("disliked", [])
    commented = corpus.get("commented", [])
    purged = corpus.get("purged", [])

    # Quantitative summary so the LLM sees exact win/loss numbers across kinds, tiers, and video resolutions.
    res_stats: dict[str, list[int]] = {}
    tier_stats: dict[str, list[int]] = {}
    kind_stats: dict[str, list[int]] = {}
    for bucket, idx in ((liked, 0), (disliked, 1)):
        for d in bucket:
            k = d.get("kind") or "?"
            kind_stats.setdefault(k, [0, 0])[idx] += 1
            t = d.get("tier") or "none"
            tier_stats.setdefault(t, [0, 0])[idx] += 1
            if k == "video" and d.get("width") and d.get("height"):
                rk = f"{d['width']}x{d['height']}" + (f"/{d['steps']}st" if d.get("steps") else "")
                res_stats.setdefault(rk, [0, 0])[idx] += 1

    out: list[str] = [
        f"SUMMARY STATS: {len(liked)} liked, {len(disliked)} disliked, {len(commented)} neutral comments, {len(purged)} previously purged.",
        "BY KIND (liked/disliked): " + ", ".join(f"{k}={v[0]}L/{v[1]}D" for k, v in sorted(kind_stats.items())),
        "BY TIER (liked/disliked): " + ", ".join(f"{k}={v[0]}L/{v[1]}D" for k, v in sorted(tier_stats.items(), key=lambda x: -(x[1][0] + x[1][1]))[:10]),
    ]
    if res_stats:
        top_res = sorted(res_stats.items(), key=lambda x: -(x[1][0] + x[1][1]))[:12]
        out.append("VIDEO RES/STEPS (liked/disliked): " + ", ".join(f"{k}={v[0]}L/{v[1]}D" for k, v in top_res))
    out.append("")

    def _fmt(d: dict, tag: str) -> str:
        iid = d.get("item_id")
        kind = d.get("kind") or "?"
        tier = d.get("tier") or ""
        project = d.get("project") or "?"
        prompt = _truncate(d.get("prompt"), 220)
        vision = _truncate(d.get("vision"), 180)
        note = _truncate(d.get("note"), 260)
        model = d.get("model") or ""
        seed = d.get("seed")
        steps = d.get("steps")
        w, h = d.get("width"), d.get("height")
        parts = [f"[{tag}]" + (f" #{iid}" if iid else "") + f" kind={kind} project={project}"]
        if tier:
            parts.append(f"tier={tier}")
        if w and h:
            parts.append(f"res={w}x{h}")
        if steps:
            parts.append(f"steps={steps}")
        if model:
            parts.append(f"model={model}")
        if seed not in (None, "", 0):
            parts.append(f"seed={seed}")
        if prompt:
            parts.append(f"prompt={prompt}")
        if vision:
            parts.append(f"vision={vision}")
        if note:
            parts.append(f"OWNER_NOTE={note}")
        return " | ".join(parts)

    budget = cap
    # Prioritize items with notes across all buckets.
    buckets = [
        ("COMMENT", commented),
        ("DISLIKED", disliked),
        ("LIKED", liked),
        ("PURGED", purged),
    ]
    for tag, bucket in buckets:
        with_notes = [d for d in bucket if d.get("note")]
        without_notes = [d for d in bucket if not d.get("note")]
        for d in with_notes + without_notes:
            if budget <= 0:
                break
            out.append(_fmt(d, tag))
            budget -= 1
        if budget <= 0:
            break
    return "\n".join(out)


_SYSTEM_PROMPT = (
    "You are a creative-direction analyst for a local AI media studio that "
    "generates images, videos, and audio. You are given the owner's ratings "
    "(LIKED / DISLIKED / COMMENT / PURGED) and their verbatim notes about generated "
    "media (including mixed/neutral COMMENT notes such as great video with bad audio). "
    "Distill concrete, actionable DO / DO NOT rules that future generators should follow. "
    "Never invent facts that are not supported by the data. Group patterns into general, "
    "reusable rules — keep EACH section tight (at most 8-10 distinct bullets per section; "
    "NEVER list repetitive one-off items). Output ONLY Markdown using EXACTLY these "
    "headings, in this order:\n\n"
    "## Quick Rules for AI Generators (Read Before Rendering)\n"
    "## Video Preferences\n"
    "## Photo / Image Preferences\n"
    "## Audio / Voice / Music Preferences\n"
    "## Winning Prompts, Models & Seeds\n"
    "## Verbatim Owner Notes (Key Signals)\n"
)


def _call_local_llm(corpus: dict, now_iso: str, timeout: float = 120.0) -> tuple[str, str] | None:
    """Ask the local LLM to distill the corpus. Returns (markdown, model) or None."""
    model = _detect_model(timeout=3.0)
    if not model:
        return None

    digest_text = _build_digest_text(corpus)
    if not digest_text.strip():
        return None

    user_msg = (
        f"Owner ratings digest (generated {now_iso}):\n\n"
        f"{digest_text}\n\n"
        "Write the Taste Profile now."
    )

    payload = {
        "model": model,
        "temperature": 0.25,
        "frequency_penalty": 0.35,
        "presence_penalty": 0.2,
        "max_tokens": 2800,
        "chat_template_kwargs": {"thinking": False},
        "messages": [
            {"role": "system", "content": _SYSTEM_PROMPT},
            {"role": "user", "content": user_msg},
        ],
    }

    try:
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            f"{LLM_BASE}/chat/completions",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, ValueError) as exc:
        if sm is not None:
            try:
                sm.log(f"taste_digest llm error: {exc!r}")
            except Exception:
                pass
        return None
    except Exception as exc:
        if sm is not None:
            try:
                sm.log(f"taste_digest llm error: {exc!r}")
            except Exception:
                pass
        return None

    try:
        content = data["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError):
        return None
    if not content or not str(content).strip():
        return None

    body_md = str(content).strip()
    liked = len(corpus.get("liked", []))
    disliked = len(corpus.get("disliked", []))
    purged = len(corpus.get("purged", []))

    front = [
        "---",
        "title: Owner Media Taste Profile (Spark Media)",
        "tags: [personal, media, taste, spark-media]",
        "status: active",
        f"updated: {_today()}",
        "auto_generated: true",
        f"digest_model: {model}",
        f'counts: "{liked} liked, {disliked} disliked, {purged} archived/purged"',
        "---",
        "",
    ]
    return "\n".join(front) + body_md + "\n", model


# ---------------------------------------------------------------------------
# Profile IO
# ---------------------------------------------------------------------------


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def write_profile(md: str) -> list[str]:
    """Atomically write the profile to the Obsidian path and the library."""
    written: list[str] = []
    target = profile_path()
    try:
        _atomic_write(target, md)
        written.append(str(target))
    except OSError:
        pass

    if sm is not None:
        try:
            lib_target = Path(sm.LIB) / "taste-profile.md"
            _atomic_write(lib_target, md)
            written.append(str(lib_target))
        except OSError:
            pass

    return written


def read_profile() -> str:
    """Read the current taste profile, or a helpful placeholder."""
    target = profile_path()
    if target.exists():
        try:
            return target.read_text(encoding="utf-8")
        except OSError:
            pass
    if sm is not None:
        try:
            lib_target = Path(sm.LIB) / "taste-profile.md"
            if lib_target.exists():
                return lib_target.read_text(encoding="utf-8")
        except OSError:
            pass
    return (
        "# Owner Media Taste Profile\n\n"
        "_No digest has run yet._\n\n"
        "Rate a few renders 👍 / 👎 (optionally with a note), then open "
        "**Archived → 🧠 Digest & Archive 👎 now** or wait for the automatic "
        "15-minute housekeeping loop to build your profile.\n"
    )


# ---------------------------------------------------------------------------
# Purge / restore
# ---------------------------------------------------------------------------


def _safe_unlink(path: Path) -> None:
    try:
        if path.is_file() or path.is_symlink():
            path.unlink()
    except (FileNotFoundError, OSError):
        pass


def purge_item(c: sqlite3.Connection, item_id: int, purge_original: bool | None = None) -> dict | None:
    """Purge one item: remember its hash, delete files, drop the row."""
    row = c.execute(
        """
        SELECT i.id, i.sha256, i.kind, i.project, i.prompt, i.bytes,
               i.store_path, i.orig_path, f.rating, f.note
        FROM items i LEFT JOIN feedback f ON f.item_id=i.id
        WHERE i.id=?
        """,
        (item_id,),
    ).fetchone()
    if row is None:
        return None

    item = _row_to_dict(row)
    now_iso = _now_iso()
    sha256 = item.get("sha256") or ""
    sha12 = _sha12(sha256)

    c.execute(
        """
        INSERT OR REPLACE INTO purged_hashes
          (sha256, purged_at, rating, note, orig_path, kind, project, prompt)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            sha256,
            now_iso,
            item.get("rating") or "disliked",
            item.get("note") or "",
            item.get("orig_path") or "",
            item.get("kind") or "",
            item.get("project") or "",
            (item.get("prompt") or "")[:500],
        ),
    )

    # Library files (only if inside STORE).
    if sm is not None:
        store_path = item.get("store_path")
        if store_path:
            try:
                p = Path(store_path)
                store_root = Path(sm.STORE).resolve()
                if store_root in p.resolve().parents or p.resolve() == store_root:
                    _safe_unlink(p)
            except (OSError, ValueError):
                pass
        if sha12:
            try:
                _safe_unlink(Path(sm.THUMBS) / f"{sha12}.jpg")
            except (OSError, TypeError):
                pass
            try:
                _safe_unlink(Path(sm.STRIPS) / f"{sha12}.jpg")
            except (OSError, TypeError):
                pass

    # Original file (opt-in).
    do_orig = purge_original
    if do_orig is None and sm is not None:
        try:
            do_orig = bool(sm.load_config().get("purge_originals"))
        except Exception:
            do_orig = False
    if do_orig:
        orig = item.get("orig_path")
        if orig:
            try:
                op = Path(orig)
                if op.exists() and op.is_file():
                    _safe_unlink(op)
            except (OSError, ValueError):
                pass

    c.execute("DELETE FROM feedback WHERE item_id=?", (item_id,))
    c.execute("DELETE FROM items WHERE id=?", (item_id,))
    c.commit()

    return {
        "id": item_id,
        "sha12": sha12,
        "purged_at": now_iso,
        "bytes_freed": int(item.get("bytes") or 0),
    }


def purge_expired_archives(c: sqlite3.Connection, days: int | None = None) -> dict:
    """Purge archived 👎 items older than the retention window."""
    d = retention_days() if days is None else max(1, int(days))
    cutoff = (datetime.now() - timedelta(days=d)).isoformat(timespec="seconds")

    rows = c.execute(
        """
        SELECT i.id FROM items i JOIN feedback f ON f.item_id=i.id
        WHERE i.hidden=1 AND f.rating='disliked'
          AND coalesce(f.archived_at,'') != ''
          AND f.archived_at <= ?
        ORDER BY f.archived_at ASC
        """,
        (cutoff,),
    ).fetchall()

    purged_ids: list[int] = []
    total_bytes = 0
    for row in rows:
        res = purge_item(c, int(row["id"]))
        if res is not None:
            purged_ids.append(res["id"])
            total_bytes += res["bytes_freed"]

    if purged_ids and sm is not None:
        try:
            sm.sync_taste_log(c)
        except Exception:
            pass

    return {
        "purged": len(purged_ids),
        "ids": purged_ids,
        "bytes_freed": total_bytes,
        "retention_days": d,
    }


def restore_item(c: sqlite3.Connection, item_id: int) -> dict | None:
    """Restore an archived item back to the main gallery (neutral)."""
    row = c.execute("SELECT id, tags FROM items WHERE id=?", (item_id,)).fetchone()
    if row is None:
        return None

    tags_raw = row["tags"] or ""
    tags = [t.strip() for t in str(tags_raw).split(",") if t.strip()]
    tags = [t for t in tags if t.lower() != "disliked"]
    new_tags = ",".join(tags)

    c.execute("UPDATE items SET hidden=0, tags=? WHERE id=?", (new_tags, item_id))
    c.execute("DELETE FROM feedback WHERE item_id=?", (item_id,))
    c.commit()

    if sm is not None:
        try:
            sm.sync_taste_log(c)
        except Exception:
            pass

    return {"id": item_id, "restored": True}


# ---------------------------------------------------------------------------
# Digest orchestration
# ---------------------------------------------------------------------------


def run_digest(
    c: sqlite3.Connection,
    *,
    force: bool = False,
    archive_disliked: bool = True,
    allow_fallback: bool = False,
) -> dict:
    """Run the full digest → archive pipeline."""
    if not _digest_lock.acquire(blocking=False):
        return {
            "ok": False,
            "skipped": True,
            "reason": "digest already running",
            "archived_now": 0,
            "purge": {},
            "stats": {},
        }
    try:
        ensure_schema(c)
        purge_res = purge_expired_archives(c)
        stats = pending_stats(c)

        if stats["undigested"] == 0 and not force:
            return {
                "ok": True,
                "skipped": True,
                "reason": "no new feedback",
                "archived_now": 0,
                "purge": purge_res,
                "stats": stats,
            }

        corpus = _gather_corpus(c)
        total = len(corpus["liked"]) + len(corpus["disliked"]) + len(corpus.get("commented", [])) + len(corpus["purged"])
        if total == 0:
            return {
                "ok": True,
                "skipped": True,
                "reason": "no rated items yet",
                "archived_now": 0,
                "purge": purge_res,
                "stats": stats,
            }

        now_iso = _now_iso()
        result = _call_local_llm(corpus, now_iso)
        if result is None:
            if allow_fallback:
                md = _deterministic_profile_md(corpus, now_iso)
                model_used = "deterministic-fallback"
            else:
                return {
                    "ok": False,
                    "skipped": True,
                    "reason": "local AI (:8888) unavailable — will retry automatically when up",
                    "archived_now": 0,
                    "purge": purge_res,
                    "stats": stats,
                }
        else:
            md, model_used = result

        written_paths = write_profile(md)

        c.execute(
            """
            UPDATE feedback SET digested_at=?
            WHERE coalesce(digested_at,'')='' OR digested_at < updated_at
            """,
            (now_iso,),
        )

        archived_ids: list[int] = []
        if archive_disliked:
            rows = c.execute(
                """
                SELECT i.id FROM items i JOIN feedback f ON f.item_id=i.id
                WHERE i.hidden=0 AND f.rating='disliked'
                  AND coalesce(f.digested_at,'') != ''
                """
            ).fetchall()
            archived_ids = [int(r["id"]) for r in rows]
            for iid in archived_ids:
                c.execute("UPDATE items SET hidden=1 WHERE id=?", (iid,))
                c.execute("UPDATE feedback SET archived_at=? WHERE item_id=?", (now_iso, iid))

        c.commit()

        if sm is not None:
            try:
                sm.sync_taste_log(c)
            except Exception:
                pass

        return {
            "ok": True,
            "skipped": False,
            "model": model_used,
            "digested_count": stats["undigested"],
            "archived_now": len(archived_ids),
            "archived_ids": archived_ids,
            "profile_paths": written_paths,
            "purge": purge_res,
            "stats": pending_stats(c),
        }
    finally:
        _digest_lock.release()


# ---------------------------------------------------------------------------
# Periodic housekeeping (called from spark_media.serve() loop)
# ---------------------------------------------------------------------------


def periodic_housekeeping() -> dict:
    """Purge expired archives and auto-digest when settled."""
    summary: dict[str, Any] = {"purged": 0, "digest": None, "skipped": None}
    if sm is None:
        summary["skipped"] = "not bound"
        return summary

    c: sqlite3.Connection | None = None
    try:
        c = sm.db()
        ensure_schema(c)
        purge_res = purge_expired_archives(c)
        summary["purged"] = purge_res.get("purged", 0)

        cfg = sm.load_config()
        if not cfg.get("auto_digest", True):
            summary["skipped"] = "auto_digest disabled"
            return summary

        stats = pending_stats(c)
        if stats["undigested"] <= 0:
            summary["skipped"] = "no new feedback"
            return summary

        settle_minutes = int(cfg.get("digest_settle_minutes", DEFAULT_SETTLE_MINUTES))
        latest = _parse_iso(stats.get("latest_updated_at"))
        if latest is not None:
            age = datetime.now(timezone.utc).astimezone() - latest
            if age < timedelta(minutes=settle_minutes):
                summary["skipped"] = f"settling ({settle_minutes}m)"
                return summary

        res = run_digest(c, force=False, archive_disliked=True, allow_fallback=False)
        summary["digest"] = res
        try:
            sm.log(
                f"taste_digest: ok={res.get('ok')} skipped={res.get('skipped')} "
                f"model={res.get('model')} archived={res.get('archived_now')} "
                f"purged={purge_res.get('purged')}"
            )
        except Exception:
            pass
        return summary
    except Exception as exc:  # pragma: no cover - defensive
        summary["error"] = str(exc)
        return summary
    finally:
        if c is not None:
            try:
                c.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# HTML renderers
# ---------------------------------------------------------------------------

_ARCHIVED_CSS = """
<style>
.arch-bar{display:flex;flex-wrap:wrap;gap:12px;align-items:center;justify-content:space-between;
  background:#141821;border:1px solid #232a36;border-radius:12px;padding:14px 16px;margin-bottom:18px}
.arch-bar .meta{display:flex;flex-wrap:wrap;gap:16px;font-size:13px;color:#9aa4b2}
.arch-bar .meta b{color:#e6e9ef}
.arch-bar .actions{display:flex;gap:8px;flex-wrap:wrap}
.arch-bar button,.arch-bar a.btn{cursor:pointer;border:1px solid #2c3644;background:#1b2230;color:#e6e9ef;
  padding:8px 14px;border-radius:9px;font-size:13px;text-decoration:none;display:inline-flex;align-items:center;gap:6px}
.arch-bar button:hover,.arch-bar a.btn:hover{background:#232c3d}
.arch-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:16px}
.arch-card{background:#141821;border:1px solid #232a36;border-radius:12px;overflow:hidden;display:flex;flex-direction:column}
.arch-card .thumb{position:relative;aspect-ratio:16/10;background:#0d1017;overflow:hidden}
.arch-card .thumb img{width:100%;height:100%;object-fit:cover;display:block}
.arch-card .badge{position:absolute;bottom:6px;right:6px;background:rgba(0,0,0,.72);color:#e6e9ef;
  font-size:11px;padding:2px 7px;border-radius:6px}
.arch-card .body{padding:10px 12px;display:flex;flex-direction:column;gap:6px;flex:1}
.arch-card .kind{font-size:11px;color:#7f8a99;text-transform:uppercase;letter-spacing:.04em}
.arch-card .prompt{font-size:12.5px;color:#c7cdd6;line-height:1.35;max-height:3.9em;overflow:hidden}
.arch-card .note{font-size:12px;color:#f0c674;background:#1d1a10;border:1px solid #3a3016;
  border-radius:7px;padding:6px 8px;line-height:1.35}
.arch-card .countdown{font-size:11.5px;color:#e07a7a}
.arch-card .row{display:flex;gap:8px;margin-top:auto;padding-top:6px}
.arch-card .row button{flex:1;cursor:pointer;border:1px solid #2c3644;background:#1b2230;color:#e6e9ef;
  padding:7px 8px;border-radius:8px;font-size:12px}
.arch-card .row button:hover{background:#232c3d}
.arch-card .row button.danger{border-color:#5a2a2a;color:#ffb4b4}
.arch-card .row button.danger:hover{background:#3a1c1c}
.empty{color:#7f8a99;padding:40px;text-align:center;border:1px dashed #2c3644;border-radius:12px}
</style>
"""

_ARCHIVED_JS = """
<script>
(function(){
  const digestBtn = document.getElementById('digestNow');
  if (digestBtn) {
    digestBtn.addEventListener('click', async () => {
      digestBtn.disabled = true;
      const old = digestBtn.textContent;
      digestBtn.textContent = '🧠 Digesting…';
      try {
        const r = await fetch('/api/feedback/digest', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({force: false})
        });
        const j = await r.json();
        if (j && j.ok === false && j.reason) { alert(j.reason); }
        location.reload();
      } catch (e) {
        alert('Digest failed: ' + e);
        digestBtn.disabled = false;
        digestBtn.textContent = old;
      }
    });
  }
  document.querySelectorAll('[data-restore]').forEach(btn => {
    btn.addEventListener('click', async () => {
      const id = btn.getAttribute('data-restore');
      btn.disabled = true;
      try {
        await fetch('/api/feedback/restore', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({id: Number(id)})
        });
        location.reload();
      } catch (e) { alert('Restore failed: ' + e); btn.disabled = false; }
    });
  });
  document.querySelectorAll('[data-purge]').forEach(btn => {
    btn.addEventListener('click', async () => {
      const id = btn.getAttribute('data-purge');
      if (!confirm('Delete this item permanently? This cannot be undone.')) return;
      btn.disabled = true;
      try {
        await fetch('/api/feedback/purge-one', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({id: Number(id)})
        });
        location.reload();
      } catch (e) { alert('Delete failed: ' + e); btn.disabled = false; }
    });
  });
})();
</script>
"""


def _days_remaining(archived_at: str, retention: int) -> int:
    dt = _parse_iso(archived_at)
    if dt is None:
        return retention
    expiry = dt + timedelta(days=retention)
    remaining = (expiry - datetime.now(timezone.utc).astimezone()).total_seconds() / 86400.0
    return max(0, int(remaining))


def render_archived(c: sqlite3.Connection) -> str:
    """Render the 🗄 Archived page."""
    ensure_schema(c)
    stats = pending_stats(c)
    retention = retention_days()

    rows = c.execute(
        """
        SELECT i.id, i.sha256, i.kind, i.project, i.prompt, i.duration, i.bytes,
               f.note, f.archived_at
        FROM items i JOIN feedback f ON f.item_id=i.id
        WHERE i.hidden=1 AND coalesce(f.archived_at,'') != ''
        ORDER BY f.archived_at DESC
        """
    ).fetchall()

    parts: list[str] = [_ARCHIVED_CSS]
    parts.append('<div class="arch-bar">')
    parts.append('<div class="meta">')
    parts.append(f'<span>🗄 <b>{stats["archived"]}</b> archived 👎</span>')
    parts.append(
        f'<span>Retention: <b>{retention}-day</b> archive → auto-deleted; '
        "lessons stay in Taste Profile</span>"
    )
    parts.append(f'<span>⏳ <b>{stats["undigested"]}</b> undigested ratings</span>')
    parts.append("</div>")
    parts.append('<div class="actions">')
    parts.append('<button id="digestNow">🧠 Digest &amp; Archive 👎 now</button>')
    parts.append('<a class="btn" href="/taste">📖 View Taste Profile</a>')
    parts.append("</div>")
    parts.append("</div>")

    if not rows:
        parts.append('<div class="empty">No archived items yet. 👎 items are archived here after a digest runs.</div>')
    else:
        parts.append('<div class="arch-grid">')
        for row in rows:
            iid = int(row["id"])
            sha12 = _sha12(row["sha256"])
            kind = html.escape(str(row["kind"] or "?"))
            project = html.escape(str(row["project"] or "?"))
            prompt = html.escape(_truncate(row["prompt"], 220) or "(no prompt)")
            note = row["note"] or ""
            archived_at = row["archived_at"] or ""
            remaining = _days_remaining(archived_at, retention)

            dur = _fmt_dur(row["duration"])
            size = _fmt_bytes(row["bytes"])
            badge_bits = [b for b in (dur, size) if b]
            badge = html.escape(" · ".join(badge_bits))

            parts.append('<div class="arch-card">')
            parts.append('<div class="thumb">')
            parts.append(f'<img loading="lazy" src="/thumb/{html.escape(sha12)}.jpg" alt="">')
            if badge:
                parts.append(f'<span class="badge">{badge}</span>')
            parts.append("</div>")
            parts.append('<div class="body">')
            parts.append(f'<div class="kind">{kind} · {project}</div>')
            parts.append(f'<div class="prompt">{prompt}</div>')
            if note:
                parts.append(f'<div class="note">💬 {html.escape(str(note))}</div>')
            parts.append(f'<div class="countdown">deletes in {remaining}d</div>')
            parts.append('<div class="row">')
            parts.append(f'<button data-restore="{iid}">↩ Restore</button>')
            parts.append(f'<button class="danger" data-purge="{iid}">🗑 Delete now</button>')
            parts.append("</div>")
            parts.append("</div>")
            parts.append("</div>")
        parts.append("</div>")

    parts.append(_ARCHIVED_JS)
    body = "\n".join(parts)
    return sm.page("Spark Media · Archived", body)


_TASTE_CSS = """
<style>
.taste-bar{display:flex;flex-wrap:wrap;gap:12px;align-items:center;justify-content:space-between;
  background:#141821;border:1px solid #232a36;border-radius:12px;padding:14px 16px;margin-bottom:18px}
.taste-bar .stats{display:flex;flex-wrap:wrap;gap:16px;font-size:13px;color:#9aa4b2}
.taste-bar .stats b{color:#e6e9ef}
.taste-bar .actions{display:flex;gap:8px;flex-wrap:wrap}
.taste-bar button,.taste-bar a.btn{cursor:pointer;border:1px solid #2c3644;background:#1b2230;color:#e6e9ef;
  padding:8px 14px;border-radius:9px;font-size:13px;text-decoration:none;display:inline-flex;align-items:center;gap:6px}
.taste-bar button:hover,.taste-bar a.btn:hover{background:#232c3d}
.taste-pre{background:#0d1017;border:1px solid #232a36;border-radius:12px;padding:18px 20px;
  color:#d7dce4;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;
  font-size:12.5px;line-height:1.55;white-space:pre-wrap;word-break:break-word;overflow-x:auto}
</style>
"""

_TASTE_JS = """
<script>
(function(){
  const btn = document.getElementById('refreshDigest');
  if (!btn) return;
  btn.addEventListener('click', async () => {
    btn.disabled = true;
    const old = btn.textContent;
    btn.textContent = '🧠 Digesting…';
    try {
      const r = await fetch('/api/feedback/digest', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({force: true})
      });
      const j = await r.json();
      if (j && j.ok === false && j.reason) { alert(j.reason); }
      location.reload();
    } catch (e) {
      alert('Digest failed: ' + e);
      btn.disabled = false;
      btn.textContent = old;
    }
  });
})();
</script>
"""


def render_taste_page(c: sqlite3.Connection) -> str:
    """Render the 📖 Taste Profile page."""
    ensure_schema(c)
    stats = pending_stats(c)
    profile_md = read_profile()

    parts: list[str] = [_TASTE_CSS]
    parts.append('<div class="taste-bar">')
    parts.append('<div class="stats">')
    parts.append(f'<span>👍 <b>{stats["liked"]}</b> liked</span>')
    parts.append(f'<span>👎 <b>{stats["disliked_unarchived"]}</b> disliked</span>')
    parts.append(f'<span>🗄 <b>{stats["archived"]}</b> archived</span>')
    parts.append(f'<span>🗑 <b>{stats["purged"]}</b> purged</span>')
    parts.append(f'<span>⏳ <b>{stats["undigested"]}</b> undigested</span>')
    parts.append("</div>")
    parts.append('<div class="actions">')
    parts.append('<button id="refreshDigest">🧠 Refresh Digest Now</button>')
    parts.append('<a class="btn" href="/api/taste-profile.md">📄 Raw Markdown</a>')
    parts.append('<a class="btn" href="/api/feedback.md">📄 Feedback Log</a>')
    parts.append('<a class="btn" href="/archived">🗄 Archived</a>')
    parts.append("</div>")
    parts.append("</div>")

    parts.append(f'<pre class="taste-pre">{html.escape(profile_md)}</pre>')
    parts.append(_TASTE_JS)

    body = "\n".join(parts)
    return sm.page("Spark Media · Taste Profile", body)
