#!/usr/bin/env python3
"""Spark Media — the house library of every photo and video the DGX Sparks make.

Self-sufficient on purpose (2026-11-03: Discord is down and may not come back): one Python file, stdlib only
(+ Pillow for image thumbnails, ffmpeg for video), SQLite, files hard-linked (or copied) into ~/media-library so the
library survives a project folder being deleted. Serves a phone-friendly gallery with byte-range video playback.

  spark_media.py serve                      # HTTP on $SPARK_MEDIA_PORT (default 8120), scans roots every 15 min
  spark_media.py scan [--full]              # ingest new files from config.json roots (--full re-reads sidecars)
  spark_media.py ingest FILE [--caption ..] [--prompt ..] [--project ..] [--tier ..] [--tags a,b]
  spark_media.py import-discord-log         # captions/prompts from ~/logs/discord/discord-media-send.log
  spark_media.py stats
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import hashlib
import hmac
import html
import json
import logging
import logging.handlers
import math
import mimetypes
import os
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HOME = Path.home()
APP_DIR = Path(__file__).resolve().parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))
import episodes  # noqa: E402  productions: shows → episodes → shots → takes (rough + final), bound below
import taste_digest  # noqa: E402  owner taste digest + 30-day dislike archive & purge, bound below
import voice_capture  # noqa: E402  /voice: record a real voice (owner/consented) → Drama 3 voice (2026-11-04)
CONFIG = Path(os.environ.get("SPARK_MEDIA_CONFIG", APP_DIR / "config.json"))
LIB = Path(os.environ.get("SPARK_MEDIA_LIBRARY", HOME / "media-library"))
DB_PATH = LIB / "library.sqlite"
STORE, THUMBS, STRIPS, LOGF = LIB / "store", LIB / "thumbs", LIB / "strips", HOME / "logs" / "spark-media.log"
TOKEN_FILE = HOME / ".config" / "spark-media" / "token"
VIDEO_EXT = {".mp4", ".webm", ".mov", ".mkv", ".m4v"}
IMAGE_EXT = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
AUDIO_EXT = {".wav", ".mp3", ".m4a", ".flac", ".ogg"}
CAST_NAME_RE = re.compile(r"^[a-z0-9_-]{1,40}$")
SCAN_EVERY_S = 15 * 60
REF_PROMPT = "Macro soldering a PCB under warm bench light, soft room tone."
_log_lock = threading.Lock()
_file_logger: logging.Logger | None = None
_schema_lock = threading.Lock()
_FTS_OK = False
_SCHEMA_DONE = False


def validate_cast_name(name: str) -> str:
    clean = str(name or "").strip().lower()
    if not CAST_NAME_RE.fullmatch(clean):
        raise ValueError("name: letters, digits, - or _ (1-40)")
    return clean


def _get_file_logger() -> logging.Logger | None:
    global _file_logger
    if _file_logger is not None:
        return _file_logger
    try:
        LOGF.parent.mkdir(parents=True, exist_ok=True)
        lg = logging.getLogger("spark_media")
        lg.setLevel(logging.INFO)
        lg.propagate = False
        if not lg.handlers:
            h = logging.handlers.RotatingFileHandler(LOGF, maxBytes=5 << 20, backupCount=3, encoding="utf-8")
            h.setFormatter(logging.Formatter("%(message)s"))
            lg.addHandler(h)
        _file_logger = lg
    except OSError:
        return None
    return _file_logger


def log(msg: str) -> None:
    line = f"[{dt.datetime.now().isoformat(timespec='seconds')}] {msg}"
    with _log_lock:
        if not os.environ.get("JOURNAL_STREAM"):
            print(line, flush=True)
        lg = _get_file_logger()
        if lg is not None:
            try:
                lg.info(line)
            except OSError:
                pass


# ----------------------------------------------------------------------------- storage
SCHEMA = """
CREATE TABLE IF NOT EXISTS items (
  id INTEGER PRIMARY KEY, sha256 TEXT UNIQUE NOT NULL, sha12 TEXT NOT NULL, kind TEXT NOT NULL, ext TEXT NOT NULL,
  store_path TEXT NOT NULL, orig_path TEXT NOT NULL, also_paths TEXT DEFAULT '', project TEXT DEFAULT '', tier TEXT DEFAULT '',
  tags TEXT DEFAULT '', prompt TEXT DEFAULT '', prompt_source TEXT DEFAULT '', caption TEXT DEFAULT '', seed TEXT DEFAULT '',
  steps INTEGER, width INTEGER, height INTEGER, duration REAL, fps REAL, bytes INTEGER, created_at TEXT, ingested_at TEXT,
  elapsed_s REAL, model TEXT DEFAULT '', meta TEXT DEFAULT '{}', hidden INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS items_created ON items(created_at DESC);
CREATE INDEX IF NOT EXISTS items_project ON items(project);
CREATE INDEX IF NOT EXISTS items_sha12 ON items(sha12);
CREATE INDEX IF NOT EXISTS items_gallery ON items(hidden, kind, tier, created_at DESC);
CREATE INDEX IF NOT EXISTS items_duration ON items(hidden, duration);
CREATE TABLE IF NOT EXISTS seen (path TEXT PRIMARY KEY, size INTEGER, mtime REAL, sha256 TEXT);
CREATE TABLE IF NOT EXISTS jobs (id INTEGER PRIMARY KEY, created_at TEXT, status TEXT, progress REAL DEFAULT 0, spec TEXT, output TEXT DEFAULT '', item_id INTEGER, log TEXT DEFAULT '', error TEXT DEFAULT '', kind TEXT DEFAULT 'compile');
CREATE TABLE IF NOT EXISTS cast (id INTEGER PRIMARY KEY, name TEXT NOT NULL, created_at TEXT, seed INTEGER, look_item INTEGER, ref_text TEXT DEFAULT '', voice_ok INTEGER DEFAULT 0, notes TEXT DEFAULT '');
CREATE TABLE IF NOT EXISTS feedback (
  item_id INTEGER PRIMARY KEY REFERENCES items(id) ON DELETE CASCADE,
  rating TEXT NOT NULL DEFAULT '' CHECK(rating IN ('', 'liked', 'disliked')),
  note TEXT DEFAULT '',
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS feedback_rating ON feedback(rating, updated_at DESC);
"""


def db() -> sqlite3.Connection:
    LIB.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA busy_timeout=30000")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA foreign_keys=ON")
    global _SCHEMA_DONE, _FTS_OK
    if _SCHEMA_DONE:
        return c
    with _schema_lock:
        if _SCHEMA_DONE:
            return c
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript(SCHEMA)
        try:
            c.execute("ALTER TABLE jobs ADD COLUMN kind TEXT DEFAULT 'compile'")
        except sqlite3.OperationalError:
            pass
        episodes.ensure_schema(c)
        taste_digest.ensure_schema(c)
        taste_digest.refresh_parts(c)
        c.execute("CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, lane, run_at)")
        c.execute("""
            INSERT OR IGNORE INTO feedback(item_id, rating, note, updated_at)
            SELECT id, 'liked', '', coalesce(ingested_at, created_at, '')
            FROM items WHERE (',' || coalesce(tags, '') || ',') LIKE '%,liked,%'
        """)
        c.execute("""
            INSERT OR IGNORE INTO feedback(item_id, rating, note, updated_at)
            SELECT id, 'disliked', '', coalesce(ingested_at, created_at, '')
            FROM items WHERE (',' || coalesce(tags, '') || ',') LIKE '%,disliked,%'
        """)
        try:
            # FTS over prompt, caption, path, project, tags and the local vision description (2026-11-03); an older 5-column index is rebuilt once.
            cols = [r[1] for r in c.execute("PRAGMA table_info(items_fts)")]
            if cols and "vision" not in cols:
                c.executescript("DROP TRIGGER IF EXISTS items_ai; DROP TRIGGER IF EXISTS items_ad; DROP TRIGGER IF EXISTS items_au; DROP TABLE IF EXISTS items_fts;")
            c.execute("CREATE VIRTUAL TABLE IF NOT EXISTS items_fts USING fts5(prompt, caption, orig_path, project, tags, vision, content='items', content_rowid='id')")
            c.executescript("""
            CREATE TRIGGER IF NOT EXISTS items_ai AFTER INSERT ON items BEGIN
              INSERT INTO items_fts(rowid, prompt, caption, orig_path, project, tags, vision) VALUES (new.id, new.prompt, new.caption, new.orig_path, new.project, new.tags, new.vision); END;
            CREATE TRIGGER IF NOT EXISTS items_ad AFTER DELETE ON items BEGIN
              INSERT INTO items_fts(items_fts, rowid, prompt, caption, orig_path, project, tags, vision) VALUES ('delete', old.id, old.prompt, old.caption, old.orig_path, old.project, old.tags, old.vision); END;
            CREATE TRIGGER IF NOT EXISTS items_au AFTER UPDATE ON items BEGIN
              INSERT INTO items_fts(items_fts, rowid, prompt, caption, orig_path, project, tags, vision) VALUES ('delete', old.id, old.prompt, old.caption, old.orig_path, old.project, old.tags, old.vision);
              INSERT INTO items_fts(rowid, prompt, caption, orig_path, project, tags, vision) VALUES (new.id, new.prompt, new.caption, new.orig_path, new.project, new.tags, new.vision); END;
            """)
            if cols and "vision" not in cols:
                c.execute("INSERT INTO items_fts(items_fts) VALUES ('rebuild')")
                log("FTS index rebuilt with the vision column")
            _FTS_OK = True
        except sqlite3.OperationalError:
            _FTS_OK = False
        c.commit()
        _SCHEMA_DONE = True
    return c


def load_config() -> dict:
    if CONFIG.exists():
        return json.loads(CONFIG.read_text())
    return {"roots": []}


def list_feedback(c: sqlite3.Connection, rating: str = "", kind: str = "", project: str = "", limit: int = 200) -> list[dict]:
    where, args = ["i.hidden=0"], []
    if rating in ("liked", "disliked"):
        where.append("f.rating=?"); args.append(rating)
    elif rating == "commented":
        where.append("coalesce(f.note,'') != ''")
    if kind in ("video", "image", "audio"):
        where.append("i.kind=?"); args.append(kind)
    if project:
        where.append("i.project=?"); args.append(project)
    lim = max(1, min(1000, int(limit or 200)))
    sql = (
        "SELECT i.id, i.sha12, i.kind, i.ext, i.project, i.tier, f.rating, f.note, f.updated_at, "
        "i.prompt, i.caption, i.vision, i.model, i.seed, i.steps, i.width, i.height, i.duration, i.orig_path, i.created_at "
        f"FROM feedback f JOIN items i ON i.id = f.item_id WHERE {' AND '.join(where)} "
        "ORDER BY (f.note != '') DESC, f.updated_at DESC, i.id DESC LIMIT ?"
    )
    return [dict(r) for r in c.execute(sql, (*args, lim))]


def render_feedback_md(c: sqlite3.Connection) -> str:
    rows = list_feedback(c, limit=500)
    liked = [r for r in rows if r["rating"] == "liked"]
    disliked = [r for r in rows if r["rating"] == "disliked"]
    commented = [r for r in rows if r["rating"] == "" and (r.get("note") or "").strip()]
    noted = sum(1 for r in rows if (r.get("note") or "").strip())
    lines = [
        "# Spark Media — Owner Taste & Feedback Log",
        f"_Updated: {dt.datetime.now().isoformat(timespec='seconds')} · {len(liked)} liked · {len(disliked)} disliked · {len(commented)} neutral comments · {noted} total with notes_",
        "",
        "Use this log to learn what the owner likes and dislikes across images, videos, and audio.",
        "",
    ]

    def _section(title: str, items: list[dict]) -> None:
        lines.append(f"## {title} ({len(items)})")
        if not items:
            lines.append("_None yet._")
            lines.append("")
            return
        for it in items:
            meta_bits = [it["kind"], it.get("project") or "—"]
            if it.get("tier"):
                meta_bits.append(it["tier"])
            if it.get("model"):
                meta_bits.append(it["model"])
            if it.get("seed"):
                meta_bits.append(f"seed={it['seed']}")
            header = f"- **#{it['id']}** (`{it['sha12']}`) · {' · '.join(meta_bits)}"
            if it.get("updated_at"):
                header += f" · {it['updated_at'][:16].replace('T', ' ')}"
            lines.append(header)
            note_s = (it.get("note") or "").strip()
            if note_s:
                lines.append(f"  - **Note:** {note_s}")
            prompt_s = (it.get("prompt") or it.get("caption") or "").strip().replace("\n", " ")
            if prompt_s:
                lines.append(f"  - Prompt: {prompt_s[:280]}")
            vis_s = (it.get("vision") or "").strip().replace("\n", " ")
            if vis_s:
                lines.append(f"  - Vision: {vis_s[:240]}")
        lines.append("")

    _section("Disliked (Avoid These)", disliked)
    _section("Neutral / Mixed Comments", commented)
    _section("Liked (More Like This)", liked)
    return "\n".join(lines)


def sync_taste_log(c: sqlite3.Connection) -> None:
    try:
        out = LIB / "taste-feedback.md"
        tmp = LIB / "taste-feedback.md.tmp"
        tmp.write_text(render_feedback_md(c), encoding="utf-8")
        os.replace(tmp, out)
    except OSError:
        pass


def set_feedback(c: sqlite3.Connection, item_id: int, rating: str | None, note: str | None = None) -> dict | None:
    row = c.execute("SELECT tags FROM items WHERE id=?", (item_id,)).fetchone()
    if not row:
        return None
    norm = "" if rating is None else str(rating).strip().lower()
    if norm not in ("", "liked", "disliked"):
        raise ValueError("rating must be 'liked', 'disliked', or ''")
    tags = [t for t in (row["tags"] or "").split(",") if t and t not in ("liked", "disliked")]
    if norm:
        tags.append(norm)
    c.execute("UPDATE items SET tags=? WHERE id=?", (",".join(tags), item_id))
    ts = dt.datetime.now().isoformat(timespec="seconds")
    prev = c.execute("SELECT note FROM feedback WHERE item_id=?", (item_id,)).fetchone()
    prev_note = (prev["note"] or "").strip() if prev else ""
    clean_note = prev_note if note is None else str(note).strip()[:2000]
    if norm or clean_note:
        c.execute(
            "INSERT INTO feedback(item_id, rating, note, updated_at, digested_at, archived_at) VALUES (?,?,?,?,'','') "
            "ON CONFLICT(item_id) DO UPDATE SET rating=excluded.rating, note=excluded.note, updated_at=excluded.updated_at, "
            "digested_at='', archived_at=CASE WHEN excluded.rating!='disliked' THEN '' ELSE feedback.archived_at END",
            (item_id, norm, clean_note, ts),
        )
        if norm != "disliked":
            c.execute("UPDATE items SET hidden=0 WHERE id=?", (item_id,))
    else:
        c.execute("DELETE FROM feedback WHERE item_id=?", (item_id,))
        clean_note = ""
        ts = ""
    c.commit()
    sync_taste_log(c)
    return {"id": item_id, "rating": norm, "liked": norm == "liked", "disliked": norm == "disliked", "note": clean_note, "updated_at": ts}


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def ffprobe(path: Path) -> dict:
    try:
        out = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
                              "stream=width,height,r_frame_rate,nb_frames", "-show_entries", "format=duration",
                              "-of", "json", str(path)], capture_output=True, text=True, timeout=60).stdout
        d = json.loads(out or "{}")
        st = (d.get("streams") or [{}])[0]
        fr = st.get("r_frame_rate", "0/1")
        num, den = (fr.split("/") + ["1"])[:2]
        fps = float(num) / float(den) if float(den) else 0.0
        return {"width": st.get("width"), "height": st.get("height"), "fps": round(fps, 3),
                "duration": round(float(d.get("format", {}).get("duration", 0) or 0), 3)}
    except (subprocess.SubprocessError, ValueError, json.JSONDecodeError):
        return {}


def image_size(path: Path) -> dict:
    try:
        from PIL import Image
        with Image.open(path) as im:
            return {"width": im.width, "height": im.height}
    except Exception:  # noqa: BLE001
        return {}


def audio_info(path: Path) -> dict:
    try:
        out = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "json", str(path)], capture_output=True, text=True, timeout=30).stdout
        return {"duration": round(float(json.loads(out or "{}").get("format", {}).get("duration", 0) or 0), 3)}
    except (subprocess.SubprocessError, ValueError, json.JSONDecodeError):
        return {}


def make_thumbs(kind: str, src: Path, sha12: str, duration: float | None) -> None:
    THUMBS.mkdir(parents=True, exist_ok=True)
    STRIPS.mkdir(parents=True, exist_ok=True)
    thumb, strip = THUMBS / f"{sha12}.jpg", STRIPS / f"{sha12}.jpg"
    if kind == "video":
        d = duration or 0
        if not thumb.exists():
            subprocess.run(["ffmpeg", "-y", "-v", "error", "-ss", f"{max(0.0, d * 0.25):.2f}", "-i", str(src), "-frames:v", "1",
                            "-vf", "scale=480:-2", "-q:v", "4", str(thumb)], capture_output=True, timeout=120)
        if not strip.exists() and d > 0:
            sel = "+".join(f"gte(t\\,{d * f:.2f})*lt(t\\,{d * f + 0.5:.2f})" for f in (0.05, 0.3, 0.5, 0.7, 0.95))
            subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", str(src), "-vf",
                            f"select='{sel}',scale=320:-2,tile=5x1", "-frames:v", "1", "-vsync", "vfr", "-q:v", "5", str(strip)],
                           capture_output=True, timeout=180)
    elif kind == "audio":
        if not thumb.exists():
            subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", str(src), "-filter_complex", "showwavespic=s=480x270:colors=#4cc2ff,format=yuvj420p", "-frames:v", "1", str(thumb)],
                           capture_output=True, timeout=60)
    else:
        if not thumb.exists():
            try:
                from PIL import Image
                with Image.open(src) as im:
                    im = im.convert("RGB")
                    im.thumbnail((480, 480))
                    im.save(thumb, "JPEG", quality=85)
            except Exception as e:  # noqa: BLE001
                log(f"thumb failed for {src}: {e}")


FNAME_RE = re.compile(r"^h3-(\d{8})_(\d{6})-(.+?)-\d+$")


def created_from_name(path: Path) -> tuple[str | None, str | None]:
    m = FNAME_RE.match(path.stem)
    if not m:
        return None, None
    d, t, pfx = m.groups()
    try:
        ts = dt.datetime.strptime(d + t, "%Y%m%d%H%M%S").isoformat(timespec="seconds")
    except ValueError:
        ts = None
    return ts, pfx.replace("_", " ").strip()


def read_sidecars(path: Path) -> dict:
    """Prompt/params from the files the house tools leave next to a clip."""
    meta: dict = {}
    sc = path.with_suffix(path.suffix + ".json")
    if sc.exists():
        try:
            j = json.loads(sc.read_text())
            meta.update({k: j[k] for k in ("prompt", "seed", "steps", "elapsed_s", "model", "tier", "caption", "width", "height", "duration", "fps", "api_base", "flow_shift", "turbo") if k in j})
            meta["prompt_source"] = "sidecar"
        except (json.JSONDecodeError, OSError):
            pass
    txt = path.with_suffix(".txt")
    if "prompt" not in meta and txt.exists() and txt.stat().st_size < 4000:
        kv = dict(line.split("=", 1) for line in txt.read_text().splitlines() if "=" in line and not line.startswith("ffprobe"))
        if "sha256" in kv and "label" in kv:
            meta.update({"prompt": REF_PROMPT, "prompt_source": "twin-test", "caption": f"{kv.get('label', '')}: {kv.get('verdict', '')}".strip(": "),
                         "tier": "proof", "seed": "42"})
            el = re.match(r"([\d.]+)", kv.get("client_elapsed_s", ""))
            if el:
                meta["elapsed_s"] = float(el.group(1))
    d = path.parent
    if "prompt" not in meta and (d / "prompt.txt").exists():
        meta["prompt"], meta["prompt_source"] = (d / "prompt.txt").read_text().strip(), "prompt.txt"
    if "prompt" not in meta and (d / "gen.log").exists():
        for line in (d / "gen.log").read_text(errors="replace").splitlines():
            if line.startswith("Prompt: "):
                meta["prompt"], meta["prompt_source"] = line[len("Prompt: "):].strip(), "gen.log"
                break
    for p in (d / "plan.txt", d.parent / "plan.txt"):
        if p.exists() and p.stat().st_size < 4000:
            meta.setdefault("caption", p.read_text().strip()[:500])
            break
    return meta


def guess_tier(path: str, tier: str) -> str:
    if tier:
        return tier
    s = path.lower()
    if "/twin/" in s or "proof" in s:
        return "proof"
    if "draft" in s:
        return "draft"
    if "/blind/" in s or "/ab-" in s or "/renders/" in s:
        return "ab"
    if "/h3-chain-" in s or "/chain" in s:
        return "chain"
    return "full"


def _ingest_file_ex(c: sqlite3.Connection, path: Path, project: str = "", tier: str = "", tags: str = "", caption: str = "",
                    prompt: str = "", force_meta: bool = False, extra: dict | None = None) -> tuple[int | None, bool]:
    path = path.resolve()
    if not path.is_file() or ".partial." in path.name:
        return None, False
    ext = path.suffix.lower()
    kind = "video" if ext in VIDEO_EXT else "image" if ext in IMAGE_EXT else "audio" if ext in AUDIO_EXT else None
    if kind is None:
        return None, False
    st = path.stat()
    row = c.execute("SELECT sha256 FROM seen WHERE path=? AND size=? AND mtime=?", (str(path), st.st_size, st.st_mtime)).fetchone()
    sha = row["sha256"] if row else sha256_of(path)
    if taste_digest.is_purged(c, sha):
        return None, False
    c.execute("INSERT OR REPLACE INTO seen(path,size,mtime,sha256) VALUES (?,?,?,?)", (str(path), st.st_size, st.st_mtime, sha))
    sha12 = sha[:12]
    existing = c.execute("SELECT id, orig_path, also_paths, prompt, caption FROM items WHERE sha256=?", (sha,)).fetchone()
    meta = read_sidecars(path)
    created_name, pfx = created_from_name(path)
    if existing:
        updates = {}
        also_lines = (existing["also_paths"] or "").splitlines()
        if str(path) != existing["orig_path"] and str(path) not in also_lines:
            updates["also_paths"] = "\n".join([*also_lines, str(path)]).strip()
        if (prompt or meta.get("prompt")) and (force_meta or not existing["prompt"] or existing["prompt"] == pfx):
            updates["prompt"] = prompt or meta.get("prompt")
            updates["prompt_source"] = "arg" if prompt else meta.get("prompt_source", "")
        if caption and (force_meta or not existing["caption"]):
            updates["caption"] = caption
        if updates:
            c.execute("UPDATE items SET " + ", ".join(f"{k}=?" for k in updates) + " WHERE id=?", (*updates.values(), existing["id"]))
        return existing["id"], False
    created = created_name or dt.datetime.fromtimestamp(st.st_mtime).isoformat(timespec="seconds")
    sub = STORE / created[:4] / created[5:7]
    sub.mkdir(parents=True, exist_ok=True)
    store = sub / f"{sha12}-{path.name}"
    if not store.exists():
        try:
            os.link(path, store)
        except OSError:
            shutil.copy2(path, store)
    info = ffprobe(store) if kind == "video" else image_size(store) if kind == "image" else audio_info(store)
    make_thumbs(kind, store, sha12, info.get("duration"))
    final_prompt = prompt or meta.get("prompt") or pfx or ""
    psrc = "arg" if prompt else meta.get("prompt_source") or ("filename-prefix" if pfx else "")
    cur = c.execute(
        "INSERT INTO items(sha256,sha12,kind,ext,store_path,orig_path,project,tier,tags,prompt,prompt_source,caption,seed,steps,width,height,"
        "duration,fps,bytes,created_at,ingested_at,elapsed_s,model,meta) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (sha, sha12, kind, ext, str(store), str(path), project, guess_tier(str(path), tier or meta.get("tier", "")), tags,
         final_prompt, psrc, caption or meta.get("caption", ""), str(meta.get("seed", "") or ""), meta.get("steps"),
         info.get("width") or meta.get("width"), info.get("height") or meta.get("height"), info.get("duration"), info.get("fps"),
         st.st_size, created, dt.datetime.now().isoformat(timespec="seconds"), meta.get("elapsed_s"),
         meta.get("model", "minimax-h3" if kind == "video" else ""), json.dumps({**{k: v for k, v in meta.items() if k not in ("prompt", "caption")}, **(extra or {})})))
    log(f"ingested {kind} {sha12} {path}")
    return cur.lastrowid, True


def ingest_file(c: sqlite3.Connection, path: Path, project: str = "", tier: str = "", tags: str = "", caption: str = "",
                prompt: str = "", force_meta: bool = False, extra: dict | None = None) -> int | None:
    iid, _ = _ingest_file_ex(c, path, project=project, tier=tier, tags=tags, caption=caption, prompt=prompt, force_meta=force_meta, extra=extra)
    return iid


def scan(full: bool = False) -> dict:
    cfg = load_config()
    n_new = n_seen = 0
    with contextlib.closing(db()) as c:
        for root in cfg.get("roots", []):
            base = Path(os.path.expanduser(root["path"]))
            if not base.exists():
                continue
            kinds = set(root.get("kinds", ["video"]))
            exts = (VIDEO_EXT if "video" in kinds else set()) | (IMAGE_EXT if "image" in kinds else set()) | (AUDIO_EXT if "audio" in kinds else set())
            excl = [re.compile(x) for x in root.get("exclude", [])]
            for p in base.rglob("*"):
                if not p.is_file() or p.suffix.lower() not in exts or ".partial." in p.name:
                    continue
                sp = str(p)
                if any(x.search(sp) for x in excl) or "/.git/" in sp or "/node_modules/" in sp:
                    continue
                try:
                    rp = p.resolve()
                    st = rp.stat()
                except OSError:
                    continue
                if st.st_size < root.get("min_bytes", 20000):
                    continue
                n_seen += 1
                rsp = str(rp)
                before = c.execute("SELECT 1 FROM seen WHERE path=? AND size=? AND mtime=?", (rsp, st.st_size, st.st_mtime)).fetchone()
                if before and not full:
                    continue
                try:
                    iid, created = _ingest_file_ex(c, rp, project=root.get("label", base.name), tier=root.get("tier", ""),
                                                   tags=",".join(root.get("tags", [])), force_meta=full)
                    if iid and created:
                        n_new += 1
                except Exception as e:  # noqa: BLE001
                    log(f"scan error {p}: {e}")
                c.commit()
        c.commit()
        taste_digest.refresh_parts(c)
        total = c.execute("SELECT count(*) FROM items").fetchone()[0]
    log(f"scan done: {n_seen} files seen, {n_new} new, {total} items in the library")
    return {"seen": n_seen, "new": n_new, "total": total}


def import_discord_log(path: Path = HOME / "logs" / "discord" / "discord-media-send.log") -> int:
    """Captions (and prompts inside them) for every file ever delivered to Discord #media."""
    if not path.exists():
        return 0
    c = db()
    n = 0
    rx = re.compile(r"^\[(?P<ts>[^\]]+)\] channel=(?P<ch>\S+) file=(?P<file>\S+) msg=(?P<msg>.*)$")
    for line in path.read_text(errors="replace").splitlines():
        m = rx.match(line)
        if not m:
            continue
        f = Path(m.group("file"))
        msg = m.group("msg").strip()
        pm = re.search(r"Prompt: (.+)$", msg)
        prompt = pm.group(1).strip() if pm else ""
        if f.exists():
            try:
                if ingest_file(c, f, project="discord-#" + m.group("ch"), caption=msg, prompt=prompt):
                    n += 1
            except Exception as e:  # noqa: BLE001
                log(f"discord import error {f}: {e}")
        else:
            row = c.execute("SELECT id, caption, prompt FROM items WHERE orig_path=? OR also_paths LIKE ?", (str(f), f"%{f}%")).fetchone()
            if row:
                c.execute("UPDATE items SET caption=COALESCE(NULLIF(caption,''),?), prompt=CASE WHEN prompt='' OR prompt_source='filename-prefix' THEN COALESCE(NULLIF(?,''),prompt) ELSE prompt END WHERE id=?",
                          (msg, prompt, row["id"]))
                n += 1
    c.commit()
    c.close()
    log(f"discord log import: {n} items touched")
    return n


# ----------------------------------------------------------------------------- studio: trim / order / stitch
COMPILES = LIB / "compiles"
_lane_wake = {"cpu": threading.Event(), "h3": threading.Event()}
_job_claim_lock = threading.Lock()


def has_audio(path: Path) -> bool:
    out = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "a:0", "-show_entries", "stream=codec_type", "-of", "csv=p=0", str(path)],
                         capture_output=True, text=True, timeout=30).stdout
    return "audio" in out


def _ff(cmd: list[str], timeout: int = 1800) -> None:
    r = subprocess.run(["ffmpeg", "-hide_banner", "-y", "-v", "error", *cmd], capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or "ffmpeg failed").strip()[-800:])


def _ff_progress(cmd: list[str], total: float, cb, timeout: int = 3600) -> None:
    proc = subprocess.Popen(["ffmpeg", "-hide_banner", "-y", "-v", "error", "-progress", "pipe:1", "-nostats", *cmd],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    t0 = time.time()
    tail: list[str] = []
    assert proc.stdout is not None
    for line in proc.stdout:
        if line.startswith("out_time_us=") or line.startswith("out_time_ms="):
            try:
                us = int(line.split("=", 1)[1])
                if total > 0:
                    cb(min(0.99, us / 1e6 / total))
            except ValueError:
                pass
        elif "=" not in line:
            tail.append(line.strip())
            if len(tail) > 20:
                tail.pop(0)
        if time.time() - t0 > timeout:
            proc.kill()
            proc.wait()
            raise RuntimeError("ffmpeg timed out")
    proc.wait()
    if proc.returncode != 0:
        raise RuntimeError(("\n".join(tail) or "ffmpeg failed").strip()[-800:])


def compile_spec(jid: int, spec: dict, cb) -> tuple[Path, float, dict]:
    """spec = {title, clips:[{id, in, out, still}], transition: cut|fade, xfade, fade_ends, size: auto|WxH, mute}"""
    rows = {}
    with contextlib.closing(db()) as c:
        for cl in spec["clips"]:
            r = c.execute("SELECT * FROM items WHERE id=?", (int(cl["id"]),)).fetchone()
            if not r:
                raise ValueError(f"item {cl['id']} not in the library")
            rows[int(cl["id"])] = r
    if not rows:
        raise ValueError("no clips")
    vids = [r for r in rows.values() if r["kind"] == "video" and r["width"]]
    if spec.get("size") and spec["size"] != "auto":
        parts = str(spec["size"]).lower().split("x")
        if len(parts) != 2:
            raise ValueError("size must be WxH or auto")
        W, H = int(parts[0]), int(parts[1])
    elif vids:
        big = max(vids, key=lambda r: r["width"] * (r["height"] or 0))
        W, H = big["width"], big["height"]
    else:
        W, H = 1280, 704
    W = max(64, min(3840, W - W % 2))
    H = max(64, min(3840, H - H % 2))
    fps = 24
    mute = bool(spec.get("mute"))
    tmp = COMPILES / f"job-{jid}"
    tmp.mkdir(parents=True, exist_ok=True)
    vf_norm = f"scale={W}:{H}:force_original_aspect_ratio=decrease,pad={W}:{H}:(ow-iw)/2:(oh-ih)/2,fps={fps},format=yuv420p"
    enc = ["-c:v", "libx264", "-preset", "veryfast", "-crf", "16", "-c:a", "aac", "-b:a", "192k", "-ar", "48000", "-ac", "2"]
    segs: list[tuple[Path, float]] = []
    n = len(spec["clips"])
    sources = []
    try:
        for i, cl in enumerate(spec["clips"]):
            r = rows[int(cl["id"])]
            src = Path(r["store_path"])
            seg = tmp / f"seg{i:02d}.mp4"
            if r["kind"] == "video":
                total = float(r["duration"] or 0)
                a = max(0.0, float(cl.get("in") or 0))
                b = float(cl.get("out") or total) if cl.get("out") else total
                b = min(b, total) if total else b
                if b - a < 0.2:
                    raise ValueError(f"clip {r['id']}: out must be at least 0.2 s after in")
                dur = b - a
                vf = f"trim=start={a:.3f}:end={b:.3f},setpts=PTS-STARTPTS,{vf_norm}"
                if has_audio(src) and not mute:
                    af = f"atrim=start={a:.3f}:end={b:.3f},asetpts=PTS-STARTPTS,aformat=sample_rates=48000:channel_layouts=stereo"
                    _ff(["-i", str(src), "-filter_complex", f"[0:v]{vf}[v];[0:a]{af}[a]", "-map", "[v]", "-map", "[a]", "-t", f"{dur:.3f}", *enc, str(seg)])
                else:
                    _ff(["-i", str(src), "-f", "lavfi", "-t", f"{dur:.3f}", "-i", "anullsrc=r=48000:cl=stereo", "-filter_complex", f"[0:v]{vf}[v]",
                         "-map", "[v]", "-map", "1:a", "-t", f"{dur:.3f}", *enc, str(seg)])
                sources.append({"id": r["id"], "sha12": r["sha12"], "in": a, "out": b, "orig_path": r["orig_path"]})
            else:
                dur = max(0.5, min(60.0, float(cl.get("still") or 3.0)))
                _ff(["-loop", "1", "-t", f"{dur:.3f}", "-i", str(src), "-f", "lavfi", "-t", f"{dur:.3f}", "-i", "anullsrc=r=48000:cl=stereo",
                     "-filter_complex", f"[0:v]{vf_norm}[v]", "-map", "[v]", "-map", "1:a", "-t", f"{dur:.3f}", *enc, str(seg)])
                sources.append({"id": r["id"], "sha12": r["sha12"], "still": dur, "orig_path": r["orig_path"]})
            segs.append((seg, dur))
            cb(0.05 + 0.45 * (i + 1) / n)
        durs = [d for _, d in segs]
        fade = max(0.0, min(5.0, float(spec.get("xfade") or 0.4))) if spec.get("transition") == "fade" and len(segs) > 1 else 0.0
        fade = min(fade, min(durs) / 2.5)
        ends = max(0.0, min(5.0, float(spec.get("fade_ends") or 0)))
        inputs = []
        for seg, _ in segs:
            inputs += ["-i", str(seg)]
        if fade > 0:
            total = sum(durs) - fade * (len(segs) - 1)
            vparts, aparts, acc = [], [], durs[0]
            prev_v, prev_a = "[0:v]", "[0:a]"
            for k in range(1, len(segs)):
                off = acc - fade
                vparts.append(f"{prev_v}[{k}:v]xfade=transition=fade:duration={fade:.3f}:offset={off:.3f}[v{k}]")
                aparts.append(f"{prev_a}[{k}:a]acrossfade=d={fade:.3f}[a{k}]")
                prev_v, prev_a = f"[v{k}]", f"[a{k}]"
                acc = acc + durs[k] - fade
            vout, aout = prev_v, prev_a
            graph = ";".join(vparts + aparts)
        else:
            total = sum(durs)
            if len(segs) > 1:
                graph = "".join(f"[{k}:v][{k}:a]" for k in range(len(segs))) + f"concat=n={len(segs)}:v=1:a=1[vc][ac]"
                vout, aout = "[vc]", "[ac]"
            else:
                graph, vout, aout = "", "[0:v]", "[0:a]"
        ends = min(ends, total / 3)
        if ends > 0:
            tail = f"{vout}fade=t=in:st=0:d={ends:.3f},fade=t=out:st={max(0.0, total - ends):.3f}:d={ends:.3f}[vf];{aout}afade=t=in:st=0:d={ends:.3f},afade=t=out:st={max(0.0, total - ends):.3f}:d={ends:.3f}[af]"
            graph = (graph + ";" if graph else "") + tail
            vout, aout = "[vf]", "[af]"
        if graph == "":
            graph = f"{vout}null[vf];{aout}anull[af]"
            vout, aout = "[vf]", "[af]"
        title = (spec.get("title") or "compile").strip()[:80]
        slug = re.sub(r"[^A-Za-z0-9._-]+", "_", title).strip("_") or "compile"
        out = COMPILES / f"{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}-{slug}.mp4"
        _ff_progress([*inputs, "-filter_complex", graph, "-map", vout, "-map", aout, "-c:v", "libx264", "-preset", "medium", "-crf", "18",
                      "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart", str(out)], total, lambda f: cb(0.5 + 0.5 * f))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    side = {"tool": "spark-media studio", "tier": "compile", "title": title, "spec": spec, "sources": sources, "duration": round(total, 3),
            "width": W, "height": H, "fps": fps, "created": dt.datetime.now().isoformat(timespec="seconds"),
            "prompt": f"Compiled from {len(sources)} clips: " + " + ".join(f"#{x['id']}" for x in sources)}
    (out.parent / (out.name + ".json")).write_text(json.dumps(side, indent=1))
    return out, total, side


def _claim_next_job(lane: str):
    now_s = dt.datetime.now().isoformat(timespec="seconds")
    with _job_claim_lock:
        with contextlib.closing(db()) as c:
            c.execute("BEGIN IMMEDIATE")
            job = c.execute("SELECT * FROM jobs WHERE status='queued' AND coalesce(lane,'cpu')=? AND (run_at IS NULL OR run_at<=?) ORDER BY id LIMIT 1",
                            (lane, now_s)).fetchone()
            if not job:
                c.rollback()
                return None
            c.execute("UPDATE jobs SET status='running', progress=0.02 WHERE id=?", (job["id"],))
            c.commit()
            return dict(job)


def jobs_loop(lane: str = "cpu") -> None:
    """Two lanes: 'h3' = everything that touches the maximus GPU pair (one at a time), 'cpu' = ffmpeg, voices, descriptions.
    A job with run_at waits for that time (night shift)."""
    ev = _lane_wake[lane]
    while True:
        ev.wait(timeout=2.0)
        ev.clear()
        job = _claim_next_job(lane)
        if not job:
            continue
        jid = job["id"]

        def cb(f: float, jid=jid):
            with contextlib.closing(db()) as cj:
                cj.execute("UPDATE jobs SET progress=? WHERE id=?", (round(float(f), 3), jid))
                cj.commit()

        try:
            spec = json.loads(job["spec"])
            kind = job.get("kind") or "compile"
            if kind == "compile":
                out, total, side = compile_spec(jid, spec, cb)
                with contextlib.closing(db()) as c:
                    iid = ingest_file(c, out, project="studio", tier="compile", caption=side["title"], prompt=side["prompt"])
                    c.execute("UPDATE jobs SET status='done', progress=1, output=?, item_id=? WHERE id=?", (str(out), iid, jid))
                    c.commit()
                log(f"job {jid} done: {out} ({total:.1f} s) -> item {iid}")
            else:
                res = JOB_KINDS[kind](jid, spec, cb)
                with contextlib.closing(db()) as c:
                    c.execute("UPDATE jobs SET status='done', progress=1, output=?, item_id=? WHERE id=?", (json.dumps(res), res.get("item_id"), jid))
                    c.commit()
                log(f"job {jid} ({kind}) done: {res}")
        except Exception as e:  # noqa: BLE001
            log(f"job {jid} failed: {e!r}")
            with contextlib.closing(db()) as c:
                c.execute("UPDATE jobs SET status='failed', error=? WHERE id=?", (str(e)[-800:], jid))
                c.commit()


# ----------------------------------------------------------------------------- cast: characters with a look and a voice
CAST_DIR = LIB / "cast"
DRAMA = HOME / "scripts/dgx/drama3.sh"
ENCODE = HOME / "scripts/dgx/drama3-voice-encode.sh"
I2V = HOME / ".hermes/scripts/h3-image2video.sh"
DRAMA_IDLE_STOP_S = 300
DRAMA_MARK = LIB / "cast" / ".drama-started-by-spark-media"   # exists while we own a running Drama; mtime = last use (survives restarts)
_drama_lock = threading.Lock()
_drama_active = 0
REF_TEXT = ("Good evening. This is {name}, speaking for the first time. The two Sparks are warm, the lights are low, and the render "
            "queue is empty. Tell me what you want to make tonight, and I will walk you through it, step by step.")


def sh(cmd: list[str], timeout: int = 900, env: dict | None = None, unset: tuple = ()) -> subprocess.CompletedProcess:
    e = {k: v for k, v in {**os.environ, **(env or {})}.items() if k not in unset}
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=e)
    if r.returncode != 0:
        raise RuntimeError((r.stdout + r.stderr).strip()[-900:] or f"{cmd[0]} failed")
    return r


def drama_touch() -> None:
    DRAMA_MARK.parent.mkdir(parents=True, exist_ok=True)
    DRAMA_MARK.touch()


@contextlib.contextmanager
def _drama_use():
    global _drama_active
    with _drama_lock:
        _drama_active += 1
        drama_touch()
    try:
        yield
    finally:
        with _drama_lock:
            _drama_active = max(0, _drama_active - 1)
            if DRAMA_MARK.exists():
                drama_touch()


def drama_start() -> None:
    with _drama_use():
        sh(["bash", str(DRAMA), "start"], timeout=400)


def drama_say(text: str, voice: str | None, seed: int | None, out: Path) -> Path:
    cmd = ["bash", str(DRAMA), "say", text, "--out", str(out)]
    if voice:
        cmd += ["--voice", validate_cast_name(voice)]
    if seed is not None:
        cmd += ["--seed", str(int(seed))]
    with _drama_use():
        sh(cmd, timeout=900)
    if not out.exists():
        raise RuntimeError("no audio produced")
    return out


def drama_stop() -> None:
    with _drama_lock:
        subprocess.run(["bash", str(DRAMA), "stop"], capture_output=True, text=True, timeout=120)
        DRAMA_MARK.unlink(missing_ok=True)


def drama_idle_loop() -> None:
    """Stop Drama 5 min after the last Cast use. Ownership is the marker file, so a service restart cannot orphan a
    running Drama (it did on 2026-11-03: in-memory flag lost, Drama stayed resident on node4)."""
    while True:
        time.sleep(30)
        try:
            with _drama_lock:
                if _drama_active > 0:
                    continue
                if DRAMA_MARK.exists() and time.time() - DRAMA_MARK.stat().st_mtime > DRAMA_IDLE_STOP_S:
                    subprocess.run(["bash", str(DRAMA), "stop"], capture_output=True, text=True, timeout=120)
                    DRAMA_MARK.unlink(missing_ok=True)
                    log("drama3 stopped after idle")
        except Exception as e:  # noqa: BLE001
            log(f"drama idle stop failed: {e!r}")


def take_quality(wav: Path, words: int) -> tuple[bool, str]:
    """Drama's built-in voice sometimes returns a burst and then silence (seed 23 on 2026-11-03: 0.55 s of sound, 10 s of nothing).
    Measure the take: voiced seconds, the longest gap, and the voiced share; reject before anything is encoded or mixed."""
    try:
        dur = float(subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", str(wav)], capture_output=True, text=True, timeout=30).stdout.strip() or 0)
        out = subprocess.run(["ffmpeg", "-v", "info", "-i", str(wav), "-af", "silencedetect=n=-40dB:d=0.3", "-f", "null", "-"], capture_output=True, text=True, timeout=60).stderr
    except (subprocess.SubprocessError, ValueError) as e:
        return False, f"analysis failed: {e!r}"
    starts = [float(x) for x in re.findall(r"silence_start: ([0-9.]+)", out)]
    ends = [float(x) for x in re.findall(r"silence_end: ([0-9.]+)", out)]
    gaps = [(a, (ends[i] if i < len(ends) else dur)) for i, a in enumerate(starts)]
    silent = sum(max(0.0, b - a) for a, b in gaps)
    voiced, longest = max(0.0, dur - silent), max([b - a for a, b in gaps] or [0.0])
    need = max(0.8, 0.12 * max(1, words))
    ok = dur > 0 and voiced >= need and longest <= 2.0 and voiced / dur >= 0.45
    return ok, f"{dur:.1f}s, voiced {voiced:.1f}s (need {need:.1f}), longest gap {longest:.1f}s, voiced share {voiced / dur if dur else 0:.0%}"


def voice_exists(name: str) -> bool:
    clean = validate_cast_name(name)
    rpath = os.path.join(os.environ.get("SPARK_MEDIA_VOICES_DIR", str(LIB / "voices")), f"{clean}.json")
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "spark4",
                        f"test -s {shlex.quote(rpath)}"], capture_output=True, timeout=30)
    return r.returncode == 0


def reference_frame(c: sqlite3.Connection, item_id: int, name: str) -> Path:
    clean = validate_cast_name(name)
    r = c.execute("SELECT * FROM items WHERE id=?", (item_id,)).fetchone()
    if not r:
        raise ValueError(f"look item {item_id} not in the library")
    CAST_DIR.mkdir(parents=True, exist_ok=True)
    out = CAST_DIR / f"{clean}-ref.png"
    if r["kind"] == "image":
        from PIL import Image
        with Image.open(r["store_path"]) as im:
            im.convert("RGB").save(out)
    else:
        d = float(r["duration"] or 0)
        sh(["ffmpeg", "-y", "-v", "error", "-ss", f"{d * 0.5:.2f}", "-i", r["store_path"], "-frames:v", "1", str(out)], timeout=120)
    return out


def job_voice_create(jid: int, spec: dict, cb) -> dict:
    """Create a character's voice: a reference take from the built-in voice with a seed, encoded as model-invented."""
    name = validate_cast_name(spec["name"])
    seed = int(spec.get("seed") or 7)
    with contextlib.closing(db()) as c:
        row = c.execute("SELECT * FROM cast WHERE name=?", (name,)).fetchone()
    if not row:
        raise ValueError("no such character")
    if spec.get("force"):
        rpath = os.path.join(os.environ.get("SPARK_MEDIA_VOICES_DIR", str(LIB / "voices")), f"{name}.json")
        subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "spark4", f"rm -f {shlex.quote(rpath)}"], capture_output=True, timeout=30)
        with contextlib.closing(db()) as c:
            c.execute("UPDATE cast SET voice_ok=0 WHERE id=?", (row["id"],)); c.commit()
    if voice_exists(name):
        cb(0.9)
    else:
        CAST_DIR.mkdir(parents=True, exist_ok=True)
        ref = CAST_DIR / f"{name}-ref.wav"
        text = (row["ref_text"] or REF_TEXT).format(name=name.capitalize())
        words = len(text.split())
        cb(0.1); drama_start(); cb(0.3)
        tried = []
        for i in range(8):
            take_seed = seed + i
            drama_say(text, None, take_seed, ref)
            ok, why = take_quality(ref, words)
            tried.append(f"seed {take_seed}: {why}")
            log(f"voice-create {name} seed {take_seed}: {'OK' if ok else 'REJECT'} {why}")
            if ok:
                seed = take_seed
                break
            cb(0.3 + 0.03 * i)
        else:
            drama_stop()
            raise RuntimeError("no usable reference take in 8 seeds: " + " | ".join(tried))
        cb(0.6); drama_stop(); cb(0.7)
        sh(["bash", str(ENCODE), name, str(ref), text, "model-invented", f"Drama 3 built-in voice, seed {seed}, Spark Media cast {dt.date.today()}"], timeout=600)
        cb(0.95)
    with contextlib.closing(db()) as c:
        c.execute("UPDATE cast SET voice_ok=1, seed=? WHERE id=?", (seed, row["id"])); c.commit()
    return {"voice": name, "seed": seed}


def job_say(jid: int, spec: dict, cb) -> dict:
    with contextlib.closing(db()) as c:
        ch = c.execute("SELECT * FROM cast WHERE id=?", (int(spec["cast_id"]),)).fetchone()
    if not ch:
        raise ValueError("no such character")
    cname = validate_cast_name(ch["name"])
    text = str(spec["text"]).strip()[:4000]
    seed = int(spec.get("seed") or ch["seed"] or 7)
    out_dir = CAST_DIR / "lines" / cname; out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}-{re.sub(r'[^A-Za-z0-9]+', '_', text)[:40].strip('_')}.wav"
    cb(0.1); drama_start(); cb(0.4)
    words = len(text.split())
    for i in range(4):
        drama_say(text, cname if ch["voice_ok"] else None, seed + i, out)
        ok, why = take_quality(out, words)
        log(f"say {cname} seed {seed + i}: {'OK' if ok else 'REJECT'} {why}")
        if ok:
            seed += i
            break
    else:
        out.unlink(missing_ok=True)
        raise RuntimeError(f"four takes came back mostly silent (last: {why}); re-make this character's voice and try again")
    cb(0.9)
    (out.parent / (out.name + ".json")).write_text(json.dumps({"tool": "spark-media cast", "tier": "voice", "prompt": text, "seed": seed, "cast": cname, "cast_id": ch["id"], "take": why}, indent=1))
    with contextlib.closing(db()) as c:
        iid = ingest_file(c, out, project="cast", tier="voice", caption=f"{cname}: {text}", prompt=text, extra={"cast": cname, "cast_id": ch["id"], "seed": seed}); c.commit()
    return {"item_id": iid, "seed": seed}


def job_mix(jid: int, spec: dict, cb) -> dict:
    """Lay a spoken line over a clip: duck the clip's audio under the line (house recipe), keep the video as is."""
    with contextlib.closing(db()) as c:
        clip = c.execute("SELECT * FROM items WHERE id=?", (int(spec["clip_id"]),)).fetchone()
        line = c.execute("SELECT * FROM items WHERE id=?", (int(spec["line_id"]),)).fetchone()
    if not clip or clip["kind"] != "video" or not line or line["kind"] != "audio":
        raise ValueError("need a video clip and an audio line from the library")
    at = max(0.0, float(spec.get("at") or 0)); ms = int(at * 1000)
    clip_dur = float(clip["duration"] or 0) or float(ffprobe(Path(clip["store_path"])).get("duration") or 0)
    if clip_dur <= 0:
        raise ValueError("could not read the clip's duration")
    lufs = max(-36.0, min(-6.0, float(spec.get("lufs") if spec.get("lufs") is not None else (spec.get("gain") if spec.get("gain") is not None else -16))))
    out_dir = CAST_DIR / "mixed"; out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}-clip{clip['id']}-line{line['id']}.mp4"
    cb(0.2)
    if has_audio(Path(clip["store_path"])):
        graph = (f"[1:a]loudnorm=I={lufs}:TP=-1.5:LRA=11,aformat=sample_rates=48000:channel_layouts=stereo,adelay={ms}|{ms},apad=whole_dur={clip_dur:.3f},atrim=0:{clip_dur:.3f},asplit[l1][l2];"
                 f"[0:a]aformat=sample_rates=48000:channel_layouts=stereo[bed];[bed][l2]sidechaincompress=threshold=0.05:ratio=8:attack=20:release=400[duck];"
                 f"[duck][l1]amix=inputs=2:normalize=0:duration=first[a]")
    else:
        graph = f"[1:a]loudnorm=I={lufs}:TP=-1.5:LRA=11,aformat=sample_rates=48000:channel_layouts=stereo,adelay={ms}|{ms},apad=whole_dur={clip_dur:.3f},atrim=0:{clip_dur:.3f}[a]"
    sh(["ffmpeg", "-y", "-v", "error", "-i", clip["store_path"], "-i", line["store_path"], "-filter_complex", graph, "-map", "0:v", "-map", "[a]",
        "-c:v", "copy", "-c:a", "aac", "-b:a", "192k", "-t", f"{clip_dur:.3f}", "-movflags", "+faststart", str(out)], timeout=900)
    cb(0.9)
    meta = json.loads(line["meta"] or "{}")
    cap = f"{meta.get('cast', 'voice')} over #{clip['id']}: {line['prompt'] or line['caption']}"
    (out.parent / (out.name + ".json")).write_text(json.dumps({"tool": "spark-media cast mix", "tier": "voiced", "prompt": clip["prompt"], "caption": cap, "spec": spec,
                                                               "cast": meta.get("cast"), "cast_id": meta.get("cast_id")}, indent=1))
    with contextlib.closing(db()) as c:
        iid = ingest_file(c, out, project="cast", tier="voiced", caption=cap, prompt=clip["prompt"] or "", extra={"cast": meta.get("cast"), "cast_id": meta.get("cast_id"), "spec": spec}); c.commit()
    return {"item_id": iid}


def job_shot(jid: int, spec: dict, cb) -> dict:
    """A new shot that starts from the character's reference frame (first-frame I2V), so the look carries over."""
    with contextlib.closing(db()) as c:
        ch = c.execute("SELECT * FROM cast WHERE id=?", (int(spec["cast_id"]),)).fetchone()
        if not ch or not ch["look_item"]:
            raise ValueError("this character has no look clip yet")
        cname = validate_cast_name(ch["name"])
        ref = reference_frame(c, int(ch["look_item"]), cname)
    cb(0.1)
    out_dir = CAST_DIR / "shots" / cname; out_dir.mkdir(parents=True, exist_ok=True)
    before = set(out_dir.glob("h3i2v-*.mp4"))
    dur = max(2, min(15, int(spec.get("duration") or 4)))
    w = max(256, min(1920, int(spec.get("width") or 768)))
    h = max(256, min(1920, int(spec.get("height") or 448)))
    env = {"H3_OUT_DIR": str(out_dir), "H3_DURATION": str(dur), "H3_WIDTH": str(w), "H3_HEIGHT": str(h),
           "H3_SEED": str(int(spec.get("seed") or ch["seed"] or 7)), "H3_INGEST": "0"}
    t0 = time.time()
    with episodes._h3_lock:
        episodes.ensure_mode("fl2va", cb)
        r = sh(["bash", str(I2V), str(ref), str(spec["prompt"])], timeout=3600, env=env, unset=("H3_API_BASE", "H3_TURBO", "H3_LORA_REQ", "H3_LORA_FILE"))
    cb(0.9)
    m = re.search(r"^MEDIA:(.+\.mp4)\s*$", r.stdout, re.M) or re.search(r"^OK .*?→ (.+\.mp4)\s*$", r.stdout, re.M)
    if m and Path(m.group(1).strip()).is_file():
        out = Path(m.group(1).strip())
    else:
        new = [p for p in out_dir.glob("h3i2v-*.mp4") if p not in before]
        if not new:
            raise RuntimeError("render finished but no h3i2v-*.mp4 appeared: " + (r.stdout + r.stderr)[-300:])
        out = max(new, key=lambda p: p.stat().st_mtime)
    (out.parent / (out.name + ".json")).write_text(json.dumps({"tool": "spark-media cast shot (first-frame i2v)", "tier": "shot", "prompt": spec["prompt"], "seed": env["H3_SEED"],
                                                               "duration": dur, "elapsed_s": round(time.time() - t0, 1), "cast": cname, "cast_id": ch["id"],
                                                               "reference_frame": str(ref), "look_item": ch["look_item"]}, indent=1))
    with contextlib.closing(db()) as c:
        iid = ingest_file(c, out, project="cast", tier="shot", caption=f"{cname}: {spec['prompt'][:80]}", prompt=str(spec["prompt"]),
                          extra={"cast": cname, "cast_id": ch["id"], "look_item": ch["look_item"]}); c.commit()
    return {"item_id": iid}


JOB_KINDS = {"voice-create": job_voice_create, "say": job_say, "mix": job_mix, "shot": job_shot}
episodes.bind(sys.modules[__name__])
JOB_KINDS.update(episodes.JOB_KINDS)
voice_capture.bind(sys.modules[__name__])
taste_digest.bind(sys.modules[__name__])
JOB_KINDS.update(voice_capture.JOB_KINDS)


def queue_job(kind: str, spec: dict, run_at: str | None = None) -> int:
    lane = "h3" if kind in episodes.H3_LANE else "cpu"
    with contextlib.closing(db()) as c:
        cur = c.execute("INSERT INTO jobs(created_at,status,spec,kind,lane,run_at) VALUES (?,?,?,?,?,?)",
                        (dt.datetime.now().isoformat(timespec="seconds"), "queued", json.dumps(spec), kind, lane, run_at))
        c.commit()
        jid = cur.lastrowid
    _lane_wake[lane].set()
    return jid


def h3_busy_status(c: sqlite3.Connection | None = None) -> dict:
    """Report active or due Spark Media H3-lane jobs for house-switch.py and pairb-idle-switcher.sh."""
    now_s = dt.datetime.now().isoformat(timespec="seconds")
    own = c is None
    if own:
        c = db()
    try:
        running = c.execute("SELECT count(*) FROM jobs WHERE lane='h3' AND status='running'").fetchone()[0]
        queued = c.execute("SELECT count(*) FROM jobs WHERE lane='h3' AND status='queued' AND (run_at IS NULL OR run_at<=?)", (now_s,)).fetchone()[0]
        return {"busy": (running + queued) > 0, "running": running, "queued": queued}
    finally:
        if own:
            c.close()


# ----------------------------------------------------------------------------- web
CSS = """
:root{color-scheme:dark;--bg:#0f1115;--card:#171a21;--fg:#e8e8ea;--mut:#9aa0ad;--acc:#4cc2ff}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:15px/1.4 -apple-system,system-ui,Segoe UI,Roboto,sans-serif}
header{position:sticky;top:0;z-index:20;background:#0f1115ee;backdrop-filter:blur(8px);padding:10px 14px;border-bottom:1px solid #222;display:flex;gap:10px;align-items:center;flex-wrap:wrap}
header h1{font-size:17px;margin:0 8px 0 0}header a{color:var(--fg);text-decoration:none}
input[type=search]{flex:1;min-width:160px;min-height:40px;background:#0b0d11;border:1px solid #2a2f3a;color:var(--fg);padding:8px 10px;border-radius:8px;font-size:16px}
.chips{display:flex;gap:6px;flex-wrap:wrap}.chip{padding:5px 10px;border-radius:999px;background:#1d2130;color:var(--mut);font-size:13px;text-decoration:none}
.chip.on{background:var(--acc);color:#000}select{background:#0b0d11;color:var(--fg);border:1px solid #2a2f3a;border-radius:8px;padding:8px 10px;min-height:40px;font-size:16px}select.on{border-color:var(--acc);color:var(--acc);font-weight:600}
@media(max-width:720px){header{position:static;gap:8px;padding:10px 12px}header h1{order:1;margin:0}header a.home{order:2}header select[name=project]{order:3;flex:1 1 110px;min-width:0}header input[type=search]{order:4;flex:1 1 100%;min-width:0}header select[name=dur],header select[name=sort]{order:5;flex:1 1 calc(50% - 4px);min-width:0;max-width:100%}header .chips{order:6;flex:1 1 100%;flex-wrap:nowrap;overflow-x:auto;scrollbar-width:none;-webkit-overflow-scrolling:touch;padding-bottom:2px}header .chips::-webkit-scrollbar{display:none}header .chips .chip{flex:0 0 auto;min-height:36px;display:inline-flex;align-items:center}}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(170px,1fr));gap:8px;padding:10px}
.card{background:var(--card);border-radius:10px;overflow:hidden;position:relative;display:block;color:var(--fg);text-decoration:none}
.card .media-box{position:relative;aspect-ratio:16/9;background:#000;overflow:hidden}
.card .media-box img{width:100%;height:100%;object-fit:cover;display:block;background:#000}
.card .media-box video{width:100%;height:100%;object-fit:contain;display:block;background:#000}
.card .media-box audio.inline-aud{position:absolute;left:6px;right:6px;bottom:6px;width:calc(100% - 12px);height:36px;z-index:4}
.card .media-box.playing .t,.card .media-box.playing .add,.card .media-box.playing .play-btn,.card .media-box.playing .b{display:none}
.card .play-btn{position:absolute;bottom:8px;left:8px;height:34px;padding:0 11px;border-radius:999px;background:#000d;border:2px solid #fff;color:#fff;font-size:13px;font-weight:700;display:flex;align-items:center;justify-content:center;gap:4px;cursor:pointer;z-index:3;touch-action:manipulation;-webkit-tap-highlight-color:transparent}
.card .play-btn:hover,.card .play-btn.playing{background:var(--acc);border-color:var(--acc);color:#000}
.card .stop-btn{position:absolute;top:8px;left:8px;width:30px;height:30px;border-radius:50%;background:#000d;border:1.5px solid #fff;color:#fff;font-size:14px;display:flex;align-items:center;justify-content:center;cursor:pointer;z-index:5;padding:0}
.card .b{position:absolute;bottom:8px;left:8px;background:#000c;padding:2px 6px;border-radius:6px;font-size:12px;z-index:2}
.card .t{position:absolute;top:6px;left:6px;background:#000a;padding:2px 6px;border-radius:6px;font-size:11px;color:var(--acc);z-index:2}
.card .part-pill{padding:2px 9px 0;font-size:11px;color:var(--acc);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.card .m{padding:7px 9px;font-size:12px;color:var(--mut);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.card .p{color:var(--fg);font-size:13px;height:2.8em;overflow:hidden;padding:0 9px 8px}
.detail{max-width:1100px;margin:0 auto;padding:12px}.detail video,.detail img.full{width:100%;max-height:72vh;background:#000;border-radius:10px}
table.kv{width:100%;border-collapse:collapse;margin-top:10px;font-size:14px}table.kv td{padding:6px 8px;border-bottom:1px solid #22262f;vertical-align:top}table.kv td:first-child{color:var(--mut);width:120px;white-space:nowrap}
.btn{display:inline-block;padding:8px 12px;border-radius:8px;background:#1d2130;color:var(--fg);text-decoration:none;margin:6px 6px 0 0}
.nav{display:flex;gap:8px;flex-wrap:wrap;margin:0 0 10px}.nav .btn{margin:0;font-size:15px;padding:10px 14px}.chip.home{background:#1d2130;color:var(--fg);font-weight:600}
.strip{width:100%;border-radius:8px;margin-top:10px}.pager{display:flex;justify-content:center;gap:10px;padding:16px}.stats{color:var(--mut);font-size:13px;padding:8px 14px 2px}.clear-pill{display:inline-block;padding:2px 9px;border-radius:999px;background:#1d2130;color:var(--acc);text-decoration:none;margin-left:4px;font-weight:500}
pre.prompt{white-space:pre-wrap;background:#0b0d11;padding:10px;border-radius:8px;font:14px/1.45 ui-monospace,Menlo,monospace}
.card .reacts{position:absolute;top:8px;right:8px;display:flex;gap:5px;z-index:4}
.card .heart,.card .dislike,.card .cmt{position:relative;width:32px;height:32px;border-radius:50%;background:#000c;border:2px solid #fff;color:#fff;font-size:15px;line-height:1;display:flex;align-items:center;justify-content:center;cursor:pointer;padding:0;touch-action:manipulation;-webkit-tap-highlight-color:transparent}
.card .heart.on{background:#e63964;border-color:#e63964}.card .dislike.on{background:#b91c1c;border-color:#fca5a5}.card .cmt.on{background:#f59e0b;border-color:#fde047;color:#000}
.has-note::after{content:'';position:absolute;top:-3px;right:-3px;width:10px;height:10px;border-radius:50%;background:#facc15;border:2px solid #0f1115}
.card .fnote{padding:0 9px 7px;font-size:12px;color:#facc15;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;cursor:pointer}
.btn.react-btn{position:relative;cursor:pointer;border:1px solid #2a2f3a;font:inherit;touch-action:manipulation;-webkit-tap-highlight-color:transparent}
.btn.react-btn.heart.on{background:#e63964;border-color:#e63964;color:#fff}.btn.react-btn.dislike.on{background:#b91c1c;border-color:#fca5a5;color:#fff}.btn.react-btn.cmt.on{background:#f59e0b;border-color:#fde047;color:#000}
.cmt-panel{margin-top:12px;padding:12px;background:var(--card);border:1px solid #2a2f3a;border-radius:10px}
.cmt-panel h4{margin:0 0 6px;font-size:14px}
#scrollMore{text-align:center;padding:18px;color:var(--mut);font-size:14px}
#fbModal{position:fixed;inset:0;background:#000b;display:none;align-items:center;justify-content:center;padding:16px;z-index:60}#fbModal.on{display:flex}
#playModal{position:fixed;inset:0;background:#000d;display:none;align-items:center;justify-content:center;padding:10px;z-index:40}#playModal.on{display:flex}
.play-box{background:var(--card);border:1px solid #2a2f3a;border-radius:14px;padding:12px;width:min(96vw,1080px);max-height:94vh;display:flex;flex-direction:column;gap:10px;box-shadow:0 20px 60px #000c;overflow:auto}
.play-stage{position:relative;background:#000;border-radius:10px;overflow:hidden;display:flex;flex-direction:column;align-items:center;justify-content:center}
.play-stage video{width:100%;max-height:70vh;background:#000;display:block}
.play-stage img.aud-art{width:100%;max-height:46vh;object-fit:contain;background:#000;display:block}
.play-stage audio{width:100%;padding:8px;background:#0b0d11}
.play-bar{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
.play-meta{font-size:13px;color:var(--mut);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;flex:1;min-width:140px}
.fb-box{background:var(--card);border:1px solid #2a2f3a;border-radius:14px;padding:16px;width:100%;max-width:440px;box-shadow:0 16px 48px #000a}
.fb-box h3{margin:0 0 4px;font-size:16px}.fb-sub{font-size:12px;color:var(--mut);margin:0 0 10px}
.fb-tags{display:flex;gap:6px;flex-wrap:wrap;margin:0 0 10px}.fb-tag{padding:5px 9px;border-radius:999px;background:#0b0d11;border:1px solid #2a2f3a;color:var(--fg);font-size:12px;cursor:pointer}
.fb-tag:active{background:#1d2130}.fb-actions{display:flex;gap:8px;justify-content:flex-end;margin-top:10px;flex-wrap:wrap}
.card.sel{outline:3px solid var(--acc)}.card .add{position:absolute;bottom:8px;right:8px;width:36px;height:36px;border-radius:50%;background:#000c;border:2px solid #fff;color:#fff;font-size:21px;line-height:1;display:flex;align-items:center;justify-content:center;cursor:pointer;padding:0;z-index:3}.card.sel .add{background:var(--acc);color:#000;border-color:var(--acc);font-weight:700;font-size:17px}
#tray .film{display:flex;gap:6px;overflow-x:auto;padding-bottom:8px}#tray .film img{width:72px;aspect-ratio:16/9;object-fit:cover;border-radius:6px;border:2px solid var(--acc)}#tray .film .f{position:relative;flex:none}#tray .film .f b{position:absolute;top:2px;left:4px;background:var(--acc);color:#000;border-radius:6px;padding:0 5px;font-size:12px}#tray .film .f .x{position:absolute;top:-6px;right:-6px;background:#000;border:1px solid #fff;color:#fff;border-radius:50%;width:20px;height:20px;font-size:12px;display:flex;align-items:center;justify-content:center}
#tray .tb{display:flex;gap:8px;align-items:center;flex-wrap:wrap}.btn.big{font-size:18px;padding:12px 18px}
#tray{position:fixed;left:0;right:0;bottom:0;background:#171a21f2;border-top:1px solid #2a2f3a;padding:10px 14px calc(10px + env(safe-area-inset-bottom));display:none;flex-direction:column;z-index:9}#tray.on{display:flex}#tray .n{flex:1;color:var(--mut);font-size:13px}body.hastray .grid{padding-bottom:170px}
.btn.primary{background:var(--acc);color:#000;font-weight:600}.btn.danger{background:#3a1d1d}
.rows{display:flex;flex-direction:column;gap:8px;padding:0 0 100px}.row{display:grid;grid-template-columns:96px 1fr;gap:10px;background:var(--card);border-radius:10px;padding:8px}.row img{width:96px;aspect-ratio:16/9;object-fit:cover;border-radius:6px;background:#000}
.row .ttl{font-size:13px;color:var(--mut);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.row .ctl{display:flex;gap:6px;flex-wrap:wrap;align-items:center;margin-top:6px}.row input[type=number]{width:72px;background:#0b0d11;color:var(--fg);border:1px solid #2a2f3a;border-radius:6px;padding:6px;font-size:15px}
.sbtn{padding:7px 10px;border-radius:8px;background:#1d2130;color:var(--fg);border:0;font-size:14px}.sbtn:active{background:#2a3044}
.opts{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px;background:var(--card);border-radius:10px;padding:12px;margin:10px 0}.opts label{display:flex;flex-direction:column;gap:4px;font-size:13px;color:var(--mut)}.opts input,.opts select{background:#0b0d11;color:var(--fg);border:1px solid #2a2f3a;border-radius:6px;padding:8px;font-size:15px}
.ccards{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:10px;margin:10px 0}.ccard{background:var(--card);border-radius:10px;overflow:hidden;color:var(--fg);text-decoration:none}.ccard img{width:100%;aspect-ratio:1;object-fit:cover;display:block;background:#000}.ccard div{padding:8px}.noimg{aspect-ratio:1;display:flex;align-items:center;justify-content:center;color:var(--mut)}.mut{color:var(--mut)}textarea{background:#0b0d11;color:var(--fg);border:1px solid #2a2f3a;border-radius:6px;padding:8px;font-size:15px;width:100%}
.bar{height:14px;background:#0b0d11;border-radius:999px;overflow:hidden;margin:10px 0}.bar i{display:block;height:100%;background:var(--acc);width:0;transition:width .4s}
#pv{width:100%;max-height:50vh;background:#000;border-radius:10px;margin-bottom:10px}
"""


TRAY_JS = r"""
const SM={key:'sm.film',get(){try{const a=JSON.parse(localStorage.getItem(this.key)||'[]');return a.filter(x=>x&&Number.isInteger(+x.id)&&/^[0-9a-f]{12}$/.test(String(x.sha||'')))}catch(e){return[]}},set(a){localStorage.setItem(this.key,JSON.stringify(a));this.paint()},
 has(id){return this.get().some(x=>x.id===id)},add(id,sha){if(!this.has(id)){const a=this.get();a.push({id:+id,sha:String(sha)});this.set(a)}},rm(id){this.set(this.get().filter(x=>x.id!==id))},
 toggle(id,sha){this.has(id)?this.rm(id):this.add(id,sha)},ids(){return this.get().map(x=>x.id)},
 paint(){const a=this.get();const t=document.getElementById('tray');if(!t)return;document.getElementById('trayN').textContent=a.length;t.classList.toggle('on',a.length>0);document.body.classList.toggle('hastray',a.length>0);
  document.getElementById('trayGo').href='/studio?ids='+this.ids().join(',');
  const f=document.getElementById('film');f.textContent='';
  a.forEach((x,i)=>{const el=document.createElement('div');el.className='f';el.dataset.id=String(x.id);
   const img=document.createElement('img');img.src='/thumb/'+x.sha+'.jpg';img.alt='';
   const b=document.createElement('b');b.textContent=String(i+1);
   const sp=document.createElement('span');sp.className='x';sp.textContent='✕';
   el.append(img,b,sp);el.onclick=()=>SM.rm(+x.id);f.appendChild(el)});
  document.querySelectorAll('.card[data-id]').forEach(c=>{const id=+c.dataset.id;const i=a.findIndex(x=>x.id===id);c.classList.toggle('sel',i>=0);const b=c.querySelector('.add');if(b)b.textContent=i>=0?String(i+1):'＋'})}};
function smNote(msg){let el=document.getElementById('smBanner');if(!el){el=document.createElement('div');el.id='smBanner';el.style.cssText='background:#3a1d1d;color:#fff;padding:8px 14px;font-size:14px';const h=document.querySelector('header');if(h)h.after(el);else document.body.prepend(el)}el.textContent=msg;el.style.display='block'}
async function makeFilm(){const ids=SM.ids();if(!ids.length)return;const d=new Date();const title='Film '+d.toISOString().slice(0,10)+' '+d.toTimeString().slice(0,5);
 const spec={title,transition:'fade',xfade:0.4,fade_ends:0.3,size:'auto',mute:false,clips:ids.map(id=>({id}))};const b=document.getElementById('trayMake');b.textContent='…';
 try{const r=await fetch('/api/compile',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(spec)});const j=await r.json().catch(()=>({error:'HTTP '+r.status}));if(r.ok&&j.job){SM.set([]);location.href='/job/'+j.job}else{smNote(j.error||'Compile failed');b.textContent='▶ Make film'}}catch(e){smNote('Compile failed: '+e);b.textContent='▶ Make film'}}
const FB_TAGS={liked:['great lighting','great motion','good voice','matches style','sharp detail','keep seed'],disliked:['blurry/warped','bad hands/face','wrong style','static/frozen','bad audio','off-prompt'],comment:['great video, bad audio','great audio, bad video','almost there','good concept, retry','good pacing','too long']};
const FB_TIMERS={};let FB_CUR=null;let ACTIVE_PLAY=null;
function stopActivePlay(){
 const m=document.getElementById('playModal');
 if(ACTIVE_PLAY&&ACTIVE_PLAY.media){
  try{ACTIVE_PLAY.media.pause();ACTIVE_PLAY.media.removeAttribute('src');ACTIVE_PLAY.media.load()}catch(e){}
 }
 const st=document.getElementById('playStage');if(st)st.textContent='';
 ['pmLike','pmDis'].forEach(k=>{const el=document.getElementById(k);if(el){el.dataset.fb='0';el.classList.remove('on','has-note')}});
 const pc=document.getElementById('pmCmt');if(pc){pc.dataset.cmt='0';pc.classList.remove('on')}
 const pn=document.getElementById('pmNote');if(pn){pn.dataset.fnote='0';pn.style.display='none'}
 if(m)m.classList.remove('on');
 ACTIVE_PLAY=null;
}
function startCardPlay(btn){
 const card=btn.closest('.card');const m=document.getElementById('playModal');const st=document.getElementById('playStage');
 if(!card||!m||!st)return;
 const id=+card.dataset.id,src=btn.dataset.src,kind=btn.dataset.kind,poster=btn.dataset.poster||'';
 stopActivePlay();
 let media;
 if(kind==='audio'){
  if(poster){const im=document.createElement('img');im.className='aud-art';im.src=poster;im.alt='';st.appendChild(im)}
  media=document.createElement('audio');media.controls=true;media.autoplay=true;media.src=src;
 }else{
  media=document.createElement('video');media.controls=true;media.autoplay=true;media.playsInline=true;media.src=src;if(poster)media.poster=poster;
 }
 st.appendChild(media);
 const ttl=(card.querySelector('.p')?.textContent||'').trim();
 const meta=(card.querySelector('.m')?.textContent||'').trim();
 document.getElementById('playMeta').textContent=(meta?meta+' · ':'')+ttl;
 document.getElementById('playOpen').href='/item/'+id;
 const rating=currentRatingFor(id);
 const note=card.querySelector('[data-cmt]')?.dataset.note||'';
 const bLike=document.getElementById('pmLike'),bDis=document.getElementById('pmDis'),bCmt=document.getElementById('pmCmt'),nBox=document.getElementById('pmNote');
 bLike.dataset.fb=String(id);bDis.dataset.fb=String(id);bCmt.dataset.cmt=String(id);nBox.dataset.fnote=String(id);
 applyFbUI(id,rating,note);
 const allBtns=[...document.querySelectorAll('.grid [data-play]')];
 const idx=allBtns.indexOf(btn);
 const prev=document.getElementById('pmPrev'),next=document.getElementById('pmNext');
 prev.disabled=idx<=0;next.disabled=idx<0||idx>=allBtns.length-1;
 prev.onclick=()=>{if(idx>0)startCardPlay(allBtns[idx-1])};
 next.onclick=()=>{if(idx>=0&&idx<allBtns.length-1)startCardPlay(allBtns[idx+1])};
 m.classList.add('on');
 ACTIVE_PLAY={id,btn,media};
 media.play().catch(()=>{});
}
function currentRatingFor(id){
 const onBtn=document.querySelector('[data-fb="'+id+'"].on');
 return onBtn?onBtn.dataset.rating:'';
}
function applyFbUI(id,rating,note){
 const n=(note||'').trim();const rNorm=rating||'';
 document.querySelectorAll('[data-fb="'+id+'"]').forEach(b=>{
  const r=b.dataset.rating;const on=(rNorm===r);
  b.classList.toggle('on',on);b.classList.toggle('has-note',on&&!!n);
  b.setAttribute('aria-pressed',on?'true':'false');b.dataset.note=n;
  const lbl=r==='liked'?'♥':'👎';
  b.title=on&&n?(lbl+' '+n):('Tap: '+(r==='liked'?'like':'dislike')+' · Double-tap: add note');
 });
 document.querySelectorAll('[data-cmt="'+id+'"]').forEach(b=>{
  b.classList.toggle('on',!!n);b.dataset.note=n;b.dataset.rating=rNorm;
  b.title=n?('💬 '+n):'Add comment (works with or without ♥/👎)';
 });
 document.querySelectorAll('[data-fnote="'+id+'"]').forEach(el=>{
  if(n){el.textContent='💬 '+n;el.style.display='block';el.dataset.rating=rNorm;el.dataset.note=n}
  else{el.textContent='';el.style.display='none';el.dataset.rating=rNorm;el.dataset.note=''}
 });
 const taItem=document.getElementById('itemCmtText');if(taItem&&+taItem.dataset.id===+id)taItem.value=n;
}
async function sendFb(id,rating,note){
 const payload={id:+id,rating:rating||''};if(note!==undefined)payload.note=note;
 const r=await fetch('/api/feedback',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
 const j=await r.json().catch(()=>({error:'HTTP '+r.status}));
 if(!r.ok)throw new Error(j.error||('HTTP '+r.status));
 applyFbUI(j.id,j.rating,j.note);return j;
}
function openFbModal(id,rating,note){
 const m=document.getElementById('fbModal');if(!m)return;
 const rNorm=rating||'';
 FB_CUR={id:+id,rating:rNorm};
 document.getElementById('fbTitle').textContent=rNorm==='liked'?'♥ Note — why do you like this?':rNorm==='disliked'?'👎 Note — why don\u2019t you like this?':'💬 Comment (neutral / mixed feedback)';
 const ta=document.getElementById('fbText');ta.value=note||'';
 const clr=document.getElementById('fbClear');if(clr)clr.style.display=(note&&note.trim())?'inline-block':'none';
 const tg=document.getElementById('fbTags');tg.textContent='';
 (FB_TAGS[rNorm||'comment']||[]).forEach(t=>{const btn=document.createElement('button');btn.type='button';btn.className='fb-tag';btn.textContent=t;
  btn.onclick=()=>{const v=ta.value.trim();ta.value=v?(v+(v.endsWith(',')?' ':', ')+t):t;ta.focus()};tg.appendChild(btn)});
 m.classList.add('on');setTimeout(()=>{ta.focus();ta.selectionStart=ta.selectionEnd=ta.value.length},40);
}
function closeFbModal(){const m=document.getElementById('fbModal');if(m)m.classList.remove('on');FB_CUR=null}
function bindCards(root){
 root.querySelectorAll('[data-fb]').forEach(b=>{
  if(b.dataset.bound)return;b.dataset.bound='1';
  b.addEventListener('dblclick',e=>{e.preventDefault();e.stopPropagation()});
  b.addEventListener('click',e=>{
   e.preventDefault();e.stopPropagation();
   const id=+b.dataset.fb,rating=b.dataset.rating,key=id+':'+rating;
   if(FB_TIMERS[key]){
    clearTimeout(FB_TIMERS[key]);delete FB_TIMERS[key];
    const curNote=b.dataset.note||'';
    if(!b.classList.contains('on')){sendFb(id,rating,undefined).then(j=>openFbModal(id,rating,j.note||curNote)).catch(err=>smNote('Feedback failed: '+err.message))}
    else{openFbModal(id,rating,curNote)}
   }else{
    FB_TIMERS[key]=setTimeout(async()=>{
     delete FB_TIMERS[key];
     const next=b.classList.contains('on')?'':rating;
     try{await sendFb(id,next,undefined)}catch(err){smNote('Feedback failed: '+err.message)}
    },280);
   }
  });
 });
 root.querySelectorAll('[data-cmt]').forEach(b=>{
  if(b.dataset.bound)return;b.dataset.bound='1';
  b.addEventListener('click',e=>{
   e.preventDefault();e.stopPropagation();
   const id=+b.dataset.cmt;
   openFbModal(id,currentRatingFor(id),b.dataset.note||'');
  });
 });
 root.querySelectorAll('[data-fnote]').forEach(el=>{
  if(el.dataset.bound)return;el.dataset.bound='1';
  el.addEventListener('click',e=>{
   e.preventDefault();e.stopPropagation();
   const id=+el.dataset.fnote;
   openFbModal(id,currentRatingFor(id),el.dataset.note||'');
  });
 });
 root.querySelectorAll('[data-play]').forEach(b=>{
  if(b.dataset.bound)return;b.dataset.bound='1';
  b.addEventListener('click',e=>{e.preventDefault();e.stopPropagation();startCardPlay(b)});
 });
 root.querySelectorAll('.card[data-id] .add').forEach(b=>{
  if(b.dataset.bound)return;b.dataset.bound='1';
  b.addEventListener('click',e=>{e.preventDefault();e.stopPropagation();const c=b.closest('.card');SM.toggle(+c.dataset.id,c.dataset.sha)});
 });
}
document.addEventListener('DOMContentLoaded',()=>{SM.paint();const tc=document.getElementById('trayClear');if(tc)tc.onclick=e=>{e.preventDefault();SM.set([])};const mk=document.getElementById('trayMake');if(mk)mk.onclick=e=>{e.preventDefault();makeFilm()};
 bindCards(document);
 const cmtSave=document.getElementById('itemCmtSave'),cmtText=document.getElementById('itemCmtText'),cmtSt=document.getElementById('itemCmtSt');
 if(cmtSave&&cmtText){
  cmtSave.onclick=async()=>{
   const id=+cmtText.dataset.id;cmtSave.disabled=true;if(cmtSt)cmtSt.textContent='Saving…';
   try{await sendFb(id,currentRatingFor(id),cmtText.value.trim());if(cmtSt)cmtSt.textContent='✓ Saved for AI learning'}
   catch(err){if(cmtSt)cmtSt.textContent='Failed: '+err.message}
   finally{cmtSave.disabled=false}
  };
 }
 const m=document.getElementById('fbModal');
 if(m){
  m.addEventListener('click',e=>{if(e.target===m)closeFbModal()});
  document.getElementById('fbCancel').onclick=closeFbModal;
  document.getElementById('fbSave').onclick=async()=>{if(!FB_CUR)return;const ta=document.getElementById('fbText');try{await sendFb(FB_CUR.id,FB_CUR.rating,ta.value.trim());closeFbModal()}catch(err){smNote('Save note failed: '+err.message)}};
  document.getElementById('fbClear').onclick=async()=>{if(!FB_CUR)return;try{await sendFb(FB_CUR.id,FB_CUR.rating,'');closeFbModal()}catch(err){smNote('Clear note failed: '+err.message)}};
  document.getElementById('fbText').addEventListener('keydown',e=>{if((e.metaKey||e.ctrlKey)&&e.key==='Enter'){e.preventDefault();document.getElementById('fbSave').click()}else if(e.key==='Escape'){closeFbModal()}});
 }
 const pm=document.getElementById('playModal');
 if(pm){
  pm.addEventListener('click',e=>{if(e.target===pm)stopActivePlay()});
  document.getElementById('pmClose').onclick=stopActivePlay;
 }
 document.addEventListener('keydown',e=>{
  if(e.key==='Escape'){if(FB_CUR)closeFbModal();else if(ACTIVE_PLAY)stopActivePlay()}
  else if(ACTIVE_PLAY&&!FB_CUR&&e.key==='ArrowLeft'){const b=document.getElementById('pmPrev');if(b&&!b.disabled)b.click()}
  else if(ACTIVE_PLAY&&!FB_CUR&&e.key==='ArrowRight'){const b=document.getElementById('pmNext');if(b&&!b.disabled)b.click()}
 });
 const more=document.getElementById('scrollMore');const grid=document.getElementById('galGrid');
 if(more&&grid){
  let busy=false;
  const loadNext=async()=>{
   if(busy||more.dataset.done==='1')return;
   const pg=+more.dataset.nextPage;if(!pg)return;
   busy=true;more.textContent='Loading more…';
   try{
    const sep=more.dataset.qs?(more.dataset.qs+'&'):'';
    const r=await fetch('/?'+sep+'page='+pg+'&partial=1');
    const j=await r.json();
    if(j.html){
     const tmp=document.createElement('div');tmp.innerHTML=j.html;
     while(tmp.firstChild)grid.appendChild(tmp.firstChild);
     bindCards(grid);SM.paint();
    }
    if(j.has_more){more.dataset.nextPage=String(pg+1);more.textContent='Scroll for more ('+grid.children.length+' of '+j.total+')'}
    else{more.dataset.done='1';more.textContent='All '+j.total+' items loaded'}
   }catch(e){more.textContent='Tap to retry loading more';more.onclick=()=>{more.onclick=null;loadNext()}}
   finally{busy=false}
  };
  if('IntersectionObserver' in window){
   const io=new IntersectionObserver(es=>{if(es.some(x=>x.isIntersecting))loadNext()},{rootMargin:'700px'});
   io.observe(more);
  }else{more.onclick=loadNext}
 }
 document.querySelectorAll('[data-addsel]').forEach(b=>b.addEventListener('click',e=>{e.preventDefault();const id=+b.dataset.addsel;SM.add(id,b.dataset.sha);b.textContent='✓ In your film ('+SM.get().length+')'}));});
"""


DURATION_PRESETS: tuple[tuple[str, str, float | None, float | None], ...] = (
    ("", "⏱ any length", None, None),
    ("20s+", "⏱ 20s+ (longer)", 20.0, None),
    ("30s+", "⏱ 30s+", 30.0, None),
    ("1m+", "⏱ 1m+ (MVs/songs)", 60.0, None),
    ("2m+", "⏱ 2m+", 120.0, None),
    ("3m+", "⏱ 3m+", 180.0, None),
    ("short", "⏱ under 20s", None, 20.0),
)
DURATION_PRESET_MAP = {code: (label, lo, hi) for code, label, lo, hi in DURATION_PRESETS}
SORT_OPTIONS: tuple[tuple[str, str], ...] = (
    ("", "Sort: newest"),
    ("longest", "Sort: longest first"),
    ("shortest", "Sort: shortest first"),
)
SORT_LABELS = dict(SORT_OPTIONS)


def _parse_opt_dur(val: str) -> float | None:
    if not val:
        return None
    try:
        x = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(x) or x < 0:
        return None
    if x == 0:
        x = 0.0
    return x


def _duration_filter(dur: str = "", min_dur: str = "", max_dur: str = "") -> tuple[list[str], list, str, str, str, str]:
    norm_dur = dur if dur in DURATION_PRESET_MAP else ""
    lo = _parse_opt_dur(min_dur)
    hi = _parse_opt_dur(max_dur)
    where: list[str] = []
    args: list = []
    label_bits: list[str] = []
    if norm_dur:
        lbl, p_lo, p_hi = DURATION_PRESET_MAP[norm_dur]
        where.append("duration IS NOT NULL")
        if p_lo is not None:
            where.append("duration >= ?"); args.append(p_lo)
        if p_hi is not None:
            where.append("duration < ?"); args.append(p_hi)
        label_bits.append(lbl)
    if lo is not None:
        if "duration IS NOT NULL" not in where:
            where.append("duration IS NOT NULL")
        where.append("duration >= ?"); args.append(lo)
        label_bits.append(f"≥ {fmt_dur(lo) if lo else '0s'}")
    if hi is not None:
        if "duration IS NOT NULL" not in where:
            where.append("duration IS NOT NULL")
        where.append("duration <= ?"); args.append(hi)
        label_bits.append(f"≤ {fmt_dur(hi) if hi else '0s'}")
    norm_min = f"{lo:g}" if lo is not None else ""
    norm_max = f"{hi:g}" if hi is not None else ""
    return where, args, norm_dur, norm_min, norm_max, " · ".join(label_bits)


def _sort_clause(sort: str) -> tuple[str, str]:
    if sort == "longest":
        return "longest", "CASE WHEN duration IS NULL THEN 1 ELSE 0 END ASC, duration DESC, created_at DESC, id DESC"
    if sort == "shortest":
        return "shortest", "CASE WHEN duration IS NULL THEN 1 ELSE 0 END ASC, duration ASC, created_at DESC, id DESC"
    return "", "created_at DESC, id DESC"


def page(title: str, body: str, q: str = "", kind: str = "", project: str = "", tier: str = "", projects: list[str] | None = None,
         stats: str = "", tag: str = "", voices: bool = False, clean: bool = False, parts: bool = False,
         dur: str = "", sort: str = "", min_dur: str = "", max_dur: str = "") -> str:
    norm_dur = dur if dur in DURATION_PRESET_MAP else ""
    norm_sort = sort if sort in SORT_LABELS else ""
    base_params = {
        "q": q, "kind": kind, "project": project, "tier": tier, "tag": tag,
        "voices": "1" if voices else "", "clean": "1" if clean else "", "parts": "1" if parts else "",
        "dur": norm_dur, "sort": norm_sort, "min_dur": min_dur, "max_dur": max_dur,
    }

    def qs(**kw):
        d = {**base_params, **kw}
        enc = urllib.parse.urlencode({k: v for k, v in d.items() if v})
        return html.escape(("/?" + enc) if enc else "/", quote=True)

    chips = ""
    for k, lbl in (("", "All"), ("video", "Video"), ("image", "Photos"), ("audio", "Audio / Songs")):
        extra = {"dur": "", "min_dur": "", "max_dur": ""} if k == "image" else {}
        chips += f'<a class="chip{" on" if kind == k and not voices and not parts else ""}" href="{qs(kind=k, voices="", parts="", **extra)}">{lbl}</a>'
    for dcode, dlbl in (("20s+", "⏱ 20s+"), ("1m+", "⏱ 1m+")):
        is_on = norm_dur == dcode and not min_dur and not max_dur
        next_kind = "" if (not is_on and kind == "image") else kind
        chips += f'<a class="chip{" on" if is_on else ""}" href="{qs(dur="" if is_on else dcode, min_dur="", max_dur="", kind=next_kind, parts="")}" title="Filter media by minimum duration">{dlbl}</a>'
    chips += f'<a class="chip{" on" if tag == "liked" else ""}" href="{qs(tag="" if tag == "liked" else "liked", parts="")}">♥ Liked</a>'
    chips += f'<a class="chip{" on" if tag == "disliked" else ""}" href="{qs(tag="" if tag == "disliked" else "disliked", parts="")}">👎 Disliked</a>'
    chips += f'<a class="chip{" on" if tag == "commented" else ""}" href="{qs(tag="" if tag == "commented" else "commented", parts="")}">💬 Comments</a>'
    chips += f'<a class="chip{" on" if parts else ""}" href="{qs(parts="" if parts else "1", tag="", voices="", dur="", min_dur="", max_dur="")}" title="Shorter component clips combined into longer videos">🎞 Source clips</a>'
    chips += '<a class="chip" href="/archived" title="Digested dislikes kept for 30 days before deletion">🗄 Archived</a>'
    chips += '<a class="chip" href="/taste" title="Distilled AI Taste Profile from your ratings & notes">🧠 Taste</a>'
    chips += f'<a class="chip{" on" if voices else ""}" href="{qs(voices="" if voices else "1", kind="" if voices else "audio", project="", parts="")}">🎙 Voice takes</a>'
    chips += f'<a class="chip{" on" if clean else ""}" href="{qs(clean="" if clean else "1")}" title="hide proof/test/ad clips">✨ Creative only</a>'
    chips += "".join(f'<a class="chip{" on" if tier == t else ""}" href="{qs(tier="" if tier == t else t)}">{t}</a>' for t in ("full", "draft", "enhanced", "remix", "chain", "compile", "voiced", "rough", "final", "ab", "proof"))
    chips += '<a class="chip" href="/studio" title="trim and fine-tune">✂ Fine-tune</a><a class="chip" href="/cast">🎭 Cast</a><a class="chip" href="/voice">🎙 Voice</a><a class="chip" href="/shows">🎬 Shows</a>'
    opts = "".join(f'<option value="{html.escape(p)}"{" selected" if p == project else ""}>{html.escape(p)}</option>' for p in (projects or []) if p)
    custom_dur_only = (not norm_dur) and bool(min_dur or max_dur)
    dur_opts = "".join(f'<option value="{html.escape(code)}"{" selected" if (code == norm_dur and not custom_dur_only) else ""}>{html.escape(lbl)}</option>' for code, lbl, _, _ in DURATION_PRESETS)
    if custom_dur_only:
        dur_opts += '<option value="__custom__" selected disabled>⏱ custom range</option>'
    sort_opts = "".join(f'<option value="{html.escape(code)}"{" selected" if code == norm_sort else ""}>{html.escape(lbl)}</option>' for code, lbl in SORT_OPTIONS)
    https_base = (load_config().get("https_base") or "").rstrip("/")
    https_hint = (f'<div id="httpHint" style="display:none;background:#262010;color:#f5d57a;padding:6px 14px;font-size:13px">Read-only on plain HTTP. '
                  f'Open <a id="httpHintLink" href="{html.escape(https_base)}" style="color:#4cc2ff">the secure Tailscale page</a> to like, record, edit, or save to iPhone Photos.</div>'
                  f'<script>if(!window.isSecureContext&&location.hostname!=="127.0.0.1"&&location.hostname!=="localhost"){{const el=document.getElementById("httpHint");const a=document.getElementById("httpHintLink");if(el&&a&&a.getAttribute("href")){{a.href=a.getAttribute("href")+location.pathname+location.search;el.style.display="block"}}}}</script>') if https_base else ""
    dur_onchange = "this.form.min_dur.value='';this.form.max_dur.value='';if(this.value){this.form.parts.value='';if(this.form.kind.value==='image')this.form.kind.value=''}this.form.submit()"
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>{html.escape(title)}</title><style>{CSS}</style></head><body>
<header><h1><a href="/">Spark Media</a></h1><a class="chip home" href="/">⌂ Home</a><form method="get" action="/" style="display:contents">
<input type="search" name="q" placeholder="search prompts, captions, paths" value="{html.escape(q)}">
<select name="project" class="{"on" if project else ""}" onchange="this.form.submit()" aria-label="Filter by project"><option value="">all projects</option>{opts}</select>
<select name="dur" class="{"on" if (norm_dur or min_dur or max_dur) else ""}" onchange="{dur_onchange}" aria-label="Filter by duration" title="Filter by duration">{dur_opts}</select>
<select name="sort" class="{"on" if norm_sort else ""}" onchange="this.form.submit()" aria-label="Sort order" title="Sort order">{sort_opts}</select>
<input type="hidden" name="kind" value="{html.escape(kind)}"><input type="hidden" name="tier" value="{html.escape(tier)}"><input type="hidden" name="tag" value="{html.escape(tag)}"><input type="hidden" name="voices" value="{"1" if voices else ""}"><input type="hidden" name="clean" value="{"1" if clean else ""}"><input type="hidden" name="parts" value="{"1" if parts else ""}"><input type="hidden" name="min_dur" value="{html.escape(min_dur)}"><input type="hidden" name="max_dur" value="{html.escape(max_dur)}"></form>
<div class="chips">{chips}</div></header>{https_hint}<div class="stats">{stats}</div>{body}<div id="tray"><div class="film" id="film"></div><div class="tb"><span class="n">Your film: <b id="trayN">0</b> clips, in the order you tapped</span><a class="btn primary big" id="trayMake" href="#">▶ Make film</a><a class="btn" id="trayGo" href="/studio">Fine-tune</a><a class="btn" href="#" id="trayClear">Clear</a></div></div><div id="playModal" role="dialog" aria-modal="true" aria-label="Media player"><div class="play-box"><div class="play-bar"><span class="play-meta" id="playMeta"></span><button type="button" class="sbtn" id="pmPrev">‹ Prev</button><button type="button" class="sbtn" id="pmNext">Next ›</button><a class="sbtn" id="playOpen" href="#" style="text-decoration:none">Open</a><button type="button" class="sbtn" id="pmClose">✕</button></div><div class="play-stage" id="playStage"></div><div class="play-bar"><button type="button" class="btn react-btn heart" id="pmLike" data-fb="0" data-rating="liked" style="margin:0">♥ Like</button><button type="button" class="btn react-btn dislike" id="pmDis" data-fb="0" data-rating="disliked" style="margin:0">👎 Dislike</button><button type="button" class="btn react-btn cmt" id="pmCmt" data-cmt="0" style="margin:0">💬 Comment</button><div id="pmNote" data-fnote="0" style="display:none;color:#facc15;font-size:13px;cursor:pointer;flex:1;min-width:140px"></div></div></div></div><div id="fbModal" role="dialog" aria-modal="true" aria-labelledby="fbTitle"><div class="fb-box"><h3 id="fbTitle">Note</h3><p class="fb-sub">Your local AI learns what you like and don’t like from these notes.</p><div class="fb-tags" id="fbTags"></div><textarea id="fbText" rows="3" placeholder="e.g. great video but bad audio, face warps at 3s, love the warm lighting…"></textarea><div class="fb-actions"><button type="button" class="sbtn" id="fbClear" style="margin-right:auto;display:none">Clear note</button><button type="button" class="sbtn" id="fbCancel">Cancel</button><button type="button" class="btn primary" id="fbSave" style="margin:0;border:0;cursor:pointer">Save note</button></div></div></div><script>{TRAY_JS}</script></body></html>"""


def fmt_dur(d: float | None) -> str:
    if not d:
        return ""
    return f"{int(d // 60)}:{int(d % 60):02d}" if d >= 60 else f"{d:.1f}s"


def _gallery_query(c: sqlite3.Connection, q: str, kind: str, project: str, tier: str, pg: int,
                   tag: str = "", voices: bool = False, clean: bool = False, parts: bool = False,
                   dur: str = "", sort: str = "", min_dur: str = "", max_dur: str = "", per: int = 120):
    where, args = ["hidden=0"], []
    if voices:
        where.append("kind='audio' AND (tier='voice' OR project IN ('voice','voices'))")
    elif kind:
        where.append("kind=?"); args.append(kind)
    if project:
        where.append("project=?"); args.append(project)
    if tier:
        where.append("tier=?"); args.append(tier)
    if tag == "commented":
        where.append("id IN (SELECT item_id FROM feedback WHERE coalesce(note,'') != '')")
    elif tag:
        where.append("(',' || coalesce(tags,'') || ',') LIKE ?"); args.append(f"%,{tag},%")
    if clean:
        where.append("tier != 'proof' AND project NOT IN ('studio-proofs','song-shop','ref-tests')")
    if parts:
        where.append("coalesce(is_part,0)=1")
    elif not tag and not q and not voices:
        where.append("coalesce(is_part,0)=0")
    dur_where, dur_args, _, _, _, _ = _duration_filter(dur, min_dur, max_dur)
    where.extend(dur_where)
    args.extend(dur_args)
    if q:
        if _FTS_OK:
            fq = " ".join(f'"{t}"' for t in re.findall(r"[\w\-]+", q))
            where.append("id IN (SELECT rowid FROM items_fts WHERE items_fts MATCH ?)"); args.append(fq or '""')
        else:
            where.append("(prompt LIKE ? OR caption LIKE ? OR orig_path LIKE ? OR vision LIKE ?)"); args += [f"%{q}%"] * 4
    w = " AND ".join(where)
    _, order_sql = _sort_clause(sort)
    total = c.execute(f"SELECT count(*) FROM items WHERE {w}", args).fetchone()[0]
    rows = c.execute(f"SELECT id,sha12,kind,ext,project,tier,tags,prompt,caption,orig_path,width,height,duration,created_at,vision,is_part,part_of FROM items WHERE {w} ORDER BY {order_sql} LIMIT ? OFFSET ?", (*args, per, (pg - 1) * per)).fetchall()
    fb_map: dict[int, tuple[str, str]] = {}
    if rows:
        ids = [r["id"] for r in rows]
        ph = ",".join("?" * len(ids))
        for fr in c.execute(f"SELECT item_id, rating, note FROM feedback WHERE item_id IN ({ph})", ids):
            fb_map[fr["item_id"]] = (fr["rating"] or "", fr["note"] or "")
    cards = []
    for r in rows:
        badge = fmt_dur(r["duration"]) if r["kind"] in ("video", "audio") else f'{r["width"] or "?"}×{r["height"] or "?"}'
        vis = (r["vision"] or "") if "vision" in r.keys() else ""
        _tags = (r["tags"] or "").split(",")
        fb_rating, fb_note = fb_map.get(r["id"], ("", ""))
        liked = fb_rating == "liked" or ("liked" in _tags and fb_rating != "disliked")
        disliked = fb_rating == "disliked" or ("disliked" in _tags and fb_rating != "liked")
        note_esc = html.escape(fb_note, quote=True)
        like_title = html.escape(f"♥ {fb_note}" if (liked and fb_note) else "Tap: like · Double-tap: add note", quote=True)
        dis_title = html.escape(f"👎 {fb_note}" if (disliked and fb_note) else "Tap: dislike · Double-tap: add note", quote=True)
        cmt_title = html.escape(f"💬 {fb_note}" if fb_note else "Add comment (works with or without ♥/👎)", quote=True)
        fnote_html = (f'<div class="fnote" data-fnote="{r["id"]}" data-rating="{html.escape(fb_rating, quote=True)}" data-note="{note_esc}">💬 {html.escape(fb_note[:100])}</div>'
                      if fb_note
                      else f'<div class="fnote" data-fnote="{r["id"]}" style="display:none"></div>')
        media_src = f'/media/{r["sha12"]}{r["ext"]}'
        thumb_src = f'/thumb/{r["sha12"]}.jpg'
        play_ctl = (f'<button class="play-btn" type="button" data-play="{r["id"]}" data-kind="{r["kind"]}" data-src="{media_src}" data-poster="{thumb_src}" aria-label="play">▶ {badge or "Play"}</button>'
                    if r["kind"] in ("video", "audio")
                    else f'<span class="b">{badge}</span>')
        part_of_s = (r["part_of"] or "") if "part_of" in r.keys() else ""
        part_html = f'<div class="part-pill">🎞 part of {html.escape(part_of_s)}</div>' if (parts and part_of_s) else ""
        cards.append(f'<a class="card" data-id="{r["id"]}" data-sha="{r["sha12"]}" href="/item/{r["id"]}">'
                     f'<div class="media-box"><img loading="lazy" src="{thumb_src}" alt="">{play_ctl}'
                     f'<span class="reacts">'
                     f'<button class="cmt{" on" if fb_note else ""}" type="button" data-cmt="{r["id"]}" data-rating="{html.escape(fb_rating, quote=True)}" data-note="{note_esc}" aria-label="comment" title="{cmt_title}">💬</button>'
                     f'<button class="dislike{" on" if disliked else ""}{" has-note" if disliked and fb_note else ""}" type="button" data-fb="{r["id"]}" data-rating="disliked" data-note="{note_esc}" aria-label="dislike" aria-pressed="{"true" if disliked else "false"}" title="{dis_title}">👎</button>'
                     f'<button class="heart{" on" if liked else ""}{" has-note" if liked and fb_note else ""}" type="button" data-fb="{r["id"]}" data-rating="liked" data-note="{note_esc}" aria-label="like" aria-pressed="{"true" if liked else "false"}" title="{like_title}">♥</button></span>'
                     f'<button class="add" type="button" aria-label="add to film">＋</button>'
                     f'<span class="t">{html.escape(r["tier"] or "")}</span></div>'
                     f'{part_html}<div class="m">{html.escape((r["created_at"] or "")[:16].replace("T", " "))} · {html.escape(r["project"] or "")}</div>'
                     f'<div class="p" title="{html.escape(vis[:300])}">{html.escape((vis.split(chr(10))[0] if q and vis else r["prompt"] or r["caption"] or r["orig_path"].rsplit("/", 1)[-1])[:140])}</div>{fnote_html}</a>')
    return total, cards, per


def render_gallery_partial(c: sqlite3.Connection, q: str, kind: str, project: str, tier: str, pg: int,
                           tag: str = "", voices: bool = False, clean: bool = False, parts: bool = False,
                           dur: str = "", sort: str = "", min_dur: str = "", max_dur: str = "") -> dict:
    total, cards, per = _gallery_query(c, q, kind, project, tier, pg, tag=tag, voices=voices, clean=clean, parts=parts, dur=dur, sort=sort, min_dur=min_dur, max_dur=max_dur)
    return {"html": "".join(cards), "page": pg, "has_more": (pg * per) < total, "count": len(cards), "total": total}


def render_gallery(c: sqlite3.Connection, q: str, kind: str, project: str, tier: str, pg: int,
                   tag: str = "", voices: bool = False, clean: bool = False, parts: bool = False,
                   dur: str = "", sort: str = "", min_dur: str = "", max_dur: str = "") -> str:
    _, _, norm_dur, norm_min, norm_max, dur_desc = _duration_filter(dur, min_dur, max_dur)
    norm_sort, _ = _sort_clause(sort)
    total, cards, per = _gallery_query(c, q, kind, project, tier, pg, tag=tag, voices=voices, clean=clean, parts=parts, dur=norm_dur, sort=norm_sort, min_dur=norm_min, max_dur=norm_max)
    projects = [r[0] for r in c.execute("SELECT DISTINCT project FROM items WHERE hidden=0 AND coalesce(project,'') != '' ORDER BY project")]
    params = {
        "q": q, "kind": kind, "project": project, "tier": tier, "tag": tag,
        "voices": "1" if voices else "", "clean": "1" if clean else "", "parts": "1" if parts else "",
        "dur": norm_dur, "sort": norm_sort, "min_dur": norm_min, "max_dur": norm_max,
    }
    base = urllib.parse.urlencode({k: v for k, v in params.items() if v})
    sep = (base + "&") if base else ""
    has_more = (pg * per) < total
    scroll_box = (f'<div id="scrollMore" data-next-page="{pg + 1}" data-qs="{html.escape(base, quote=True)}">Scroll for more ({len(cards)} of {total}) · <a class="btn" href="{html.escape(f"/?{sep}page={pg + 1}", quote=True)}">load next</a></div>'
                  if has_more else f'<div id="scrollMore" data-done="1">Showing all {total} items</div>')
    parts_n = c.execute("SELECT count(*) FROM items WHERE hidden=0 AND coalesce(is_part,0)=1").fetchone()[0]
    clear_dur_qs = urllib.parse.urlencode({k: v for k, v in params.items() if v and k not in ("dur", "min_dur", "max_dur")})
    clear_dur_href = html.escape(("/?" + clear_dur_qs) if clear_dur_qs else "/", quote=True)
    stats = (f"{total} items"
             + (f" matching “{html.escape(q)}”" if q else "")
             + (f" · tag {html.escape(tag)}" if tag else "")
             + (f' · {html.escape(dur_desc)} <a class="clear-pill" href="{clear_dur_href}">✕ clear</a>' if dur_desc else "")
             + (f" · {html.escape(SORT_LABELS[norm_sort].lower())}" if norm_sort else "")
             + (" · component source clips combined into longer videos" if parts else (f" · {parts_n} shorter source clips segregated in 🎞 Source clips" if (parts_n and not tag and not q and not voices and not dur_desc) else "")))
    empty_html = "<p style=padding:14px>Nothing here yet.</p>"
    if not cards and dur_desc and kind == "image":
        no_img_qs = html.escape(urllib.parse.urlencode({k: v for k, v in params.items() if v and k != "kind"}), quote=True)
        empty_html = f'<p style="padding:14px">Photos don’t have a duration. <a class="btn" href="/?{no_img_qs}">Show Videos &amp; Audio ({html.escape(dur_desc)})</a></p>'
    digest_bar = ""
    if tag == "disliked":
        ps = taste_digest.pending_stats(c)
        digest_bar = (
            '<div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;padding:8px 14px;margin:6px 10px 0;background:var(--card);border-radius:10px;border:1px solid #2a2f3a">'
            f'<span class="mut" style="font-size:13px"><b>{ps["undigested"]}</b> undigested ratings · <b>{ps["archived"]}</b> in 30-day archive · auto-digests 30 min after your last tap</span>'
            '<button type="button" class="btn primary" id="galDigestBtn" style="margin:0;border:0;cursor:pointer">🧠 Digest &amp; Archive 👎 now</button>'
            '<a class="btn" href="/archived" style="margin:0">🗄 Archived</a>'
            '<a class="btn" href="/taste" style="margin:0">🧠 Taste Profile</a>'
            '<span id="galDigestSt" class="mut" style="font-size:13px"></span>'
            '<script>(()=>{const b=document.getElementById("galDigestBtn"),s=document.getElementById("galDigestSt");if(!b)return;b.onclick=async()=>{b.disabled=true;b.textContent="🧠 Learning…";s.textContent="";try{const r=await fetch("/api/feedback/digest",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({force:true})});const j=await r.json().catch(()=>({error:"HTTP "+r.status}));if(!r.ok||j.ok===false){s.textContent=j.reason||j.error||"Digest failed";b.disabled=false;b.textContent="🧠 Digest & Archive 👎 now";return}s.textContent="✓ Learned ("+(j.model||"local")+") · archived "+(j.archived_now||0);setTimeout(()=>location.reload(),900)}catch(e){s.textContent="Failed: "+e.message;b.disabled=false;b.textContent="🧠 Digest & Archive 👎 now"}}})();</script></div>'
        )
    return page("Spark Media", f'{digest_bar}<div class="grid" id="galGrid">{"".join(cards) or empty_html}</div>{scroll_box}', q, kind, project, tier, projects, stats, tag=tag, voices=voices, clean=clean, parts=parts, dur=norm_dur, sort=norm_sort, min_dur=norm_min, max_dur=norm_max)


def render_item(c: sqlite3.Connection, item_id: int) -> str | None:
    r = c.execute("SELECT * FROM items WHERE id=?", (item_id,)).fetchone()
    if not r:
        return None
    src = f"/media/{r['sha12']}{r['ext']}"
    mime = mimetypes.guess_type("x" + r["ext"])[0] or "application/octet-stream"
    save_lbl = "📲 Save to Photos" if r["kind"] in ("video", "image") else "📲 Save / Share"
    https_base = (load_config().get("https_base") or "").rstrip("/")
    media = (f'<video controls playsinline preload="metadata" poster="/thumb/{r["sha12"]}.jpg" src="{src}"></video>' if r["kind"] == "video"
             else f'<img class="full" src="/thumb/{r["sha12"]}.jpg" alt=""><audio controls preload="metadata" src="{src}" style="width:100%;margin-top:8px"></audio>' if r["kind"] == "audio"
             else f'<img class="full" src="{src}" alt="">')
    meta = json.loads(r["meta"] or "{}")
    fb = c.execute("SELECT rating, note, updated_at FROM feedback WHERE item_id=?", (item_id,)).fetchone()
    _item_tags = (r["tags"] or "").split(",")
    fb_rating = fb["rating"] if fb else ("liked" if "liked" in _item_tags else "disliked" if "disliked" in _item_tags else "")
    fb_note = (fb["note"] or "") if fb else ""
    fps_txt = f' · {r["fps"]:g} fps' if (r["kind"] == "video" and r["fps"] is not None) else ""
    also_html = "<br>".join(html.escape(p) for p in r["also_paths"].splitlines()) if r["also_paths"] else "—"
    fb_summary = (f"{'♥ Liked' if fb_rating == 'liked' else '👎 Disliked' if fb_rating == 'disliked' else '💬 Comment'}" + (f" — {fb_note}" if fb_note else "")) if (fb_rating or fb_note) else "—"
    kv = [("created", (r["created_at"] or "").replace("T", " ")), ("project", r["project"]), ("tier", r["tier"]), ("tags", r["tags"]),
          ("feedback", fb_summary),
          ("size" if r["kind"] != "audio" else "duration",
           (fmt_dur(r["duration"]) or "—") if r["kind"] == "audio"
           else f'{r["width"] or "?"}×{r["height"] or "?"}' + (f' · {fmt_dur(r["duration"])}{fps_txt}' if r["kind"] == "video" else "")),
          ("seed / steps", f'{r["seed"] or "—"} / {r["steps"] or "—"}'), ("render time", f'{r["elapsed_s"]:.0f} s' if r["elapsed_s"] else "—"),
          ("model", r["model"]), ("file", f'{(r["bytes"] or 0) / 1e6:.1f} MB · sha {r["sha12"]}'), ("original", r["orig_path"]),
          ("also at", also_html), ("caption", r["caption"] or "—"),
          ("what's in it", (r["vision"] if "vision" in r.keys() and r["vision"] else "—")),
          ("prompt source", r["prompt_source"] or "—"), ("meta", html.escape(json.dumps(meta)) if meta else "—")]
    rows = "".join(f"<tr><td>{html.escape(k)}</td><td>{v if k in ('also at', 'meta') else html.escape(str(v))}</td></tr>" for k, v in kv)
    strip = f'<img class="strip" src="/strip/{r["sha12"]}.jpg" alt="" onerror="this.remove()">' if r["kind"] == "video" else ""
    ep_id_s = html.escape(str(meta.get("episode_id", "")))
    shot_no_s = html.escape(str(meta.get("shot_no", "")))
    cast_id_s = html.escape(str(meta.get("cast_id", "")))
    body = (f'<div class="detail"><div class="nav"><a class="btn" href="/" onclick="if(history.length>1){{history.back();return false}}">‹ Back</a>'
            f'<a class="btn" href="/">⌂ Home</a><a class="btn" href="/?project={urllib.parse.quote(r["project"] or "")}">{html.escape(r["project"] or "project")}</a></div>'
            f'{media}{strip}<div><a class="btn primary" id="savePh" href="{html.escape(https_base)}/item/{r["id"]}" data-src="{src}" data-name="spark-{r["id"]}-{r["sha12"]}{r["ext"]}" data-type="{mime}" data-bytes="{int(r["bytes"] or 0)}">{save_lbl}</a>'
            f'<button class="btn react-btn heart{" on" if fb_rating == "liked" else ""}{" has-note" if fb_rating == "liked" and fb_note else ""}" type="button" data-fb="{r["id"]}" data-rating="liked" data-note="{html.escape(fb_note, quote=True)}" aria-pressed="{"true" if fb_rating == "liked" else "false"}" title="Tap: like · Double-tap: add note">♥ Like</button>'
            f'<button class="btn react-btn dislike{" on" if fb_rating == "disliked" else ""}{" has-note" if fb_rating == "disliked" and fb_note else ""}" type="button" data-fb="{r["id"]}" data-rating="disliked" data-note="{html.escape(fb_note, quote=True)}" aria-pressed="{"true" if fb_rating == "disliked" else "false"}" title="Tap: dislike · Double-tap: add note">👎 Dislike</button>'
            f'<button class="btn react-btn cmt{" on" if fb_note else ""}" type="button" data-cmt="{r["id"]}" data-rating="{html.escape(fb_rating, quote=True)}" data-note="{html.escape(fb_note, quote=True)}" title="Add comment (works with or without ♥/👎)">💬 Comment</button>'
            f'<a class="btn" href="#" id="copyPr">Copy prompt</a>'
            f'<a class="btn" href="/?project={urllib.parse.quote(r["project"] or "")}">More from {html.escape(r["project"] or "project")}</a>'
            f'<a class="btn primary" href="#" data-addsel="{r["id"]}" data-sha="{r["sha12"]}">＋ Add to film</a>'
            + (f'<a class="btn" href="/studio?from={r["id"]}">✂ Re-edit this compile</a>' if r["tier"] == "compile" and meta.get("spec") else "")
            + (f'<a class="btn" href="/cast/{cast_id_s}">🎭 {html.escape(str(meta.get("cast")))}</a>' if meta.get("cast_id") else "")
            + (f'<a class="btn" href="/cast?look={r["id"]}">🎭 Make a character from this</a>' if r["kind"] in ("video", "image") else "")
            + (f'<a class="btn" href="/episode/{ep_id_s}#shot{shot_no_s}">🎬 Board: shot {shot_no_s}</a>' if meta.get("episode_id") else "")
            + (f'<a class="btn" href="#" id="extend" data-id="{r["id"]}">⏩ Extend</a>'
               + (f'<a class="btn" href="#" id="enhance" data-id="{r["id"]}">✨ Enhance</a><a class="btn" href="#" id="remix" data-id="{r["id"]}">🎲 Remix</a>' if r["kind"] == "video" else '')
               + f'<a class="btn" href="#" id="describe" data-id="{r["id"]}">👁 Describe</a>' if r["kind"] == "video" else
               f'<a class="btn" href="#" id="describe" data-id="{r["id"]}">👁 Describe</a>' if r["kind"] == "image" else '') + '</div>'
            + '<div id="itemStatus" class="mut" style="margin-top:8px;font-size:14px"></div>'
            + f'<div id="itemFbNote" data-fnote="{r["id"]}" data-rating="{html.escape(fb_rating, quote=True)}" data-note="{html.escape(fb_note, quote=True)}" title="Tap to edit comment" style="margin-top:8px;padding:8px 10px;border-radius:8px;background:#1d2130;color:#facc15;font-size:14px;cursor:pointer;display:{"block" if fb_note else "none"}">{"💬 " + html.escape(fb_note) if fb_note else ""}</div>'
            + f'<div class="cmt-panel"><h4>💬 Comment (for local AI learning — works with or without ♥/👎)</h4>'
            + f'<textarea id="itemCmtText" data-id="{r["id"]}" rows="2" placeholder="e.g. great video but terrible audio, love the camera move…">{html.escape(fb_note)}</textarea>'
            + '<div style="margin-top:8px;display:flex;gap:8px;align-items:center"><button type="button" class="btn primary" id="itemCmtSave" style="margin:0;border:0;cursor:pointer">Save comment</button><span id="itemCmtSt" class="mut" style="font-size:13px"></span></div></div>'
            + (f'''<div id="extendPanel" style="display:none;background:var(--card);border-radius:10px;padding:12px;margin-top:10px">
  <b>⏩ Extend</b> — continue from this clip's last frame:<br>
  <label style="display:block;margin-top:8px;font-size:13px;color:var(--mut)">Add seconds (2-15) <input id="extSecs" type="number" min="2" max="15" value="5" style="width:80px"></label>
  <label style="display:block;margin-top:8px;font-size:13px;color:var(--mut)">What happens next? <span class="mut">(empty = clip's own prompt)</span>
  <textarea id="extPrompt" rows="2"></textarea></label>
  <button class="sbtn" id="extGo" style="margin-top:8px;font-size:16px;padding:10px 16px">Run extend</button>
  <span id="extNote" class="mut" style="font-size:13px;margin-left:8px"></span></div>
<div id="enhancePanel" style="display:none;background:var(--card);border-radius:10px;padding:12px;margin-top:10px">
  <b>✨ Enhance</b> — re-render this clip at full 20 steps, one resolution notch up, same look, same prompt, same seed. Nothing else changes.
  <br><button class="sbtn" id="enhanceGo" style="margin-top:8px;font-size:16px;padding:10px 16px">Run enhance</button>
  <span id="enhanceNote" class="mut" style="font-size:13px;margin-left:8px"> Full-quality render — up to ~10-20 min in the queue.</span></div>
<div id="remixPanel" style="display:none;background:var(--card);border-radius:10px;padding:12px;margin-top:10px">
  <b>🎲 Remix</b> — keep this clip's first frame (the look), change the action:<br>
  <label style="display:block;margin-top:8px;font-size:13px;color:var(--mut)">What should happen? <span class="mut">(empty = keep this clip's own prompt)</span>
  <textarea id="remixPrompt" rows="2" placeholder="the dew drop trembles and slides off the grass blade"></textarea></label>
  <label style="display:block;margin-top:8px;font-size:13px;color:var(--mut)">Length in seconds (2-15, empty = same) <input id="remixSecs" type="number" min="2" max="15" style="width:80px"></label>
  <label style="display:block;margin-top:8px;font-size:13px;color:var(--mut)">New seed (empty = same vibe) <input id="remixSeed" type="number" style="width:120px"></label>
  <button class="sbtn" id="remixGo" style="margin-top:8px;font-size:16px;padding:10px 16px">Run remix</button>
  <span id="remixNote" class="mut" style="font-size:13px;margin-left:8px"></span></div>''' if r["kind"] == "video" else '')
            + f'<pre class="prompt" id="pr">{html.escape(r["prompt"] or "(no prompt recorded)")}</pre><table class="kv">{rows}</table></div>')
    return page(f"Spark Media · {r['sha12']}", body + f"<script>{SAVE_JS}{ITEM_JS}</script>")


ITEM_JS = r"""
(()=>{const post=async(u,b)=>{const r=await fetch(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b||{})});const j=await r.json().catch(()=>({error:'HTTP '+r.status}));if(!r.ok&&!j.error)j.error='HTTP '+r.status;return j};
 const st=document.getElementById('itemStatus');
 const cp=document.getElementById('copyPr');if(cp)cp.onclick=async e=>{e.preventDefault();const txt=document.getElementById('pr').innerText;try{await navigator.clipboard.writeText(txt);cp.textContent='✓ Copied';setTimeout(()=>cp.textContent='Copy prompt',1500)}catch(err){if(st)st.textContent='Copy needs HTTPS; select text in the prompt box.'}};
 const ex=document.getElementById('extend');if(ex)ex.onclick=e=>{e.preventDefault();const p=document.getElementById('extendPanel');const show=p.style.display!=='block';p.style.display=show?'block':'none';if(!show)return;
  document.getElementById('extGo').onclick=async()=>{const b=document.getElementById('extGo');const s=+document.getElementById('extSecs').value||5;const pr=document.getElementById('extPrompt').value.trim();
   b.disabled=true;b.textContent='⏳ queued…';const j=await post('/api/items/'+ex.dataset.id+'/extend',{seconds:s,prompt:pr});if(j.job)location.href='/job/'+j.job;else{document.getElementById('extNote').textContent=j.error||'failed';b.disabled=false;b.textContent='Run extend'}}};
 const en=document.getElementById('enhance');if(en)en.onclick=e=>{e.preventDefault();const p=document.getElementById('enhancePanel');const show=p.style.display!=='block';p.style.display=show?'block':'none';if(!show)return;
  document.getElementById('enhanceGo').onclick=async()=>{const b=document.getElementById('enhanceGo');b.disabled=true;b.textContent='⏳ queued…';const j=await post('/api/items/'+en.dataset.id+'/enhance',{});if(j.job)location.href='/job/'+j.job;else{document.getElementById('enhanceNote').textContent=j.error||'failed';b.disabled=false;b.textContent='Run enhance'}}};
 const rx=document.getElementById('remix');if(rx)rx.onclick=e=>{e.preventDefault();const p=document.getElementById('remixPanel');const show=p.style.display!=='block';p.style.display=show?'block':'none';if(!show)return;
  document.getElementById('remixGo').onclick=async()=>{const b=document.getElementById('remixGo');const pr=document.getElementById('remixPrompt').value.trim();const s=document.getElementById('remixSecs').value.trim();const sd=document.getElementById('remixSeed').value.trim();
   if(!pr&&!sd&&!s){document.getElementById('remixNote').textContent='Pick something to change: a prompt, a length, or a seed.';return}
   b.disabled=true;b.textContent='⏳ queued…';const j=await post('/api/items/'+rx.dataset.id+'/remix',{prompt:pr||undefined,seconds:s?+s:undefined,seed:sd?+sd:undefined});if(j.job)location.href='/job/'+j.job;else{document.getElementById('remixNote').textContent=j.error||'failed';b.disabled=false;b.textContent='Run remix'}}};
 const de=document.getElementById('describe');if(de)de.onclick=async e=>{e.preventDefault();de.textContent='👁 looking…';const j=await post('/api/items/'+de.dataset.id+'/describe',{});if(j.vision){if(st)st.textContent='Vision: '+j.vision;setTimeout(()=>location.reload(),900)}else{if(st)st.textContent=j.error||'Describe failed';de.textContent='👁 Describe'}};})();
"""


# Save to Photos: iOS lets a page write to Photos only through the share sheet (navigator.share with a File -> "Save Video"/"Save Image"),
# and only in a secure context. On plain http the button is a link to the same page on the tailnet HTTPS address (config https_base).
# Small files (< 25 MB) prefetch up front so the tap calls share() with the user gesture still live; large files fetch on tap.
SAVE_JS = r"""
(()=>{const b=document.getElementById('savePh');if(!b)return;const lbl=b.textContent;let file=null,busy=null;
 const canFiles=()=>window.isSecureContext&&navigator.canShare&&navigator.share;
 if(!window.isSecureContext){if(!/^https:/.test(b.href)){b.href=b.dataset.src;b.setAttribute('download',b.dataset.name)}return}
 b.removeAttribute('href');b.setAttribute('role','button');b.style.cursor='pointer';
 const prep=()=>busy||(busy=fetch(b.dataset.src).then(r=>{if(!r.ok)throw new Error('HTTP '+r.status);return r.blob()})
  .then(bl=>{file=new File([bl],b.dataset.name,{type:b.dataset.type});return file}).catch(e=>{busy=null;throw e}));
 if(canFiles()&&(+b.dataset.bytes||0)<25*1024*1024)prep().catch(()=>{});
 const plain=()=>{const a=document.createElement('a');a.href=b.dataset.src;a.download=b.dataset.name;document.body.appendChild(a);a.click();a.remove()};
 const share=async f=>{if(!navigator.canShare({files:[f]})){plain();return}try{await navigator.share({files:[f]});b.textContent=lbl}
  catch(e){if(e.name==='AbortError'){b.textContent=lbl}else if(e.name==='NotAllowedError'){b.textContent='✓ Ready — tap again to save'}else{b.textContent=lbl;const st=document.getElementById('itemStatus');if(st)st.textContent='Could not share: '+e.message}}};
 b.addEventListener('click',async e=>{e.preventDefault();if(!canFiles()){plain();return}
  if(file){share(file);return}b.textContent='Getting the file…';try{share(await prep())}catch(err){b.textContent=lbl;const st=document.getElementById('itemStatus');if(st)st.textContent='Could not load the file: '+err.message}});
})();
"""


STUDIO_JS = r"""
const q=new URLSearchParams(location.search);let clips=[];let opts={title:'',transition:'fade',xfade:0.4,fade_ends:0.3,size:'auto',mute:false};
async function load(){let ids=(q.get('ids')||'').split(',').filter(Boolean).map(Number);const from=q.get('from');
 if(from){const r=await fetch('/api/items/by-ids?ids='+from);const it=(await r.json())[0];const sp=it&&it.meta&&it.meta.spec;if(sp){clips=sp.clips.map(c=>({...c}));Object.assign(opts,{title:sp.title||'',transition:sp.transition||'fade',xfade:sp.xfade||0.4,fade_ends:sp.fade_ends||0,size:sp.size||'auto',mute:!!sp.mute});ids=clips.map(c=>c.id)}}
 if(!ids.length)ids=SM.ids();if(!clips.length)clips=ids.map(id=>({id}));
 if(!ids.length){document.getElementById('rows').innerHTML='<p>No clips yet. Go <a href="/">Home</a>, tap <b>＋</b> on clips, then <b>▶ Make film</b> — or <b>Fine-tune</b> to come here.</p>';return}
 const r=await fetch('/api/items/by-ids?ids='+ids.join(','));const items=await r.json();const by={};items.forEach(i=>by[i.id]=i);clips=clips.filter(c=>by[c.id]).map(c=>({...c,item:by[c.id]}));paint()}
function fmt(x){return x==null||x===''?'':(+x).toFixed(1)}
function paint(){const o=document.getElementById('rows');o.textContent='';clips.forEach((c,i)=>{const it=c.item;const vid=it.kind==='video';const d=document.createElement('div');d.className='row';
 const img=document.createElement('img');img.src='/thumb/'+it.sha12+'.jpg';
 const right=document.createElement('div');
 const ttl=document.createElement('div');ttl.className='ttl';ttl.textContent='#'+it.id+' · '+(vid?(it.duration||0).toFixed(1)+' s':'photo')+' · '+(it.prompt||it.caption||'').slice(0,80);
 const ctl=document.createElement('div');ctl.className='ctl';
 ctl.innerHTML=(vid?`in <input type=number step=0.1 min=0 value="${fmt(c.in)}" data-k=in placeholder=0> out <input type=number step=0.1 min=0 value="${fmt(c.out)}" data-k=out placeholder="${(it.duration||0).toFixed(1)}">
 <button class=sbtn data-a=pv>▶ preview</button><button class=sbtn data-a=setin>set in</button><button class=sbtn data-a=setout>set out</button>`:`still <input type=number step=0.5 min=0.5 value="${fmt(c.still||3)}" data-k=still> s`)+
 ' <button class=sbtn data-a=up>↑</button><button class=sbtn data-a=down>↓</button><button class=sbtn data-a=rm>✕</button>';
 right.append(ttl,ctl);d.append(img,right);
 d.querySelectorAll('input').forEach(inp=>inp.onchange=()=>{c[inp.dataset.k]=inp.value===''?null:+inp.value});
 d.querySelectorAll('button').forEach(b=>b.onclick=()=>{const a=b.dataset.a;const pv=document.getElementById('pv');
  if(a==='up'&&i>0){[clips[i-1],clips[i]]=[clips[i],clips[i-1]];paint()}else if(a==='down'&&i<clips.length-1){[clips[i+1],clips[i]]=[clips[i],clips[i+1]];paint()}
  else if(a==='rm'){clips.splice(i,1);paint()}else if(a==='pv'){pv.src='/media/'+it.sha12+it.ext;pv.currentTime=c.in||0;pv.play();pv.dataset.i=i}
  else if(a==='setin'||a==='setout'){if(+pv.dataset.i!==i){pv.src='/media/'+it.sha12+it.ext;pv.dataset.i=i;return}c[a==='setin'?'in':'out']=+pv.currentTime.toFixed(2);paint()}});
 o.appendChild(d)});
 const sum=clips.reduce((s,c)=>s+(c.item.kind==='video'?Math.max(0,(c.out||c.item.duration||0)-(c.in||0)):(c.still||3)),0);
 document.getElementById('total').textContent=clips.length+' clips · ~'+sum.toFixed(1)+' s'+(opts.transition==='fade'&&clips.length>1?' (minus '+((clips.length-1)*opts.xfade).toFixed(1)+' s of crossfades)':'');
 ['title','transition','xfade','fade_ends','size'].forEach(k=>{const e=document.getElementById('o_'+k);if(e)e.value=opts[k]});document.getElementById('o_mute').checked=opts.mute}
document.addEventListener('DOMContentLoaded',()=>{load();['title','transition','xfade','fade_ends','size'].forEach(k=>document.getElementById('o_'+k).onchange=e=>{opts[k]=e.target.value;if(k!=='title'&&k!=='size'&&k!=='transition')opts[k]=+opts[k];paint()});
 document.getElementById('o_mute').onchange=e=>opts.mute=e.target.checked;
 document.getElementById('go').onclick=async e=>{e.preventDefault();if(!clips.length)return;const spec={...opts,clips:clips.map(c=>({id:c.id,in:c.in||null,out:c.out||null,still:c.still||null}))};
  const r=await fetch('/api/compile',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(spec)});const j=await r.json().catch(()=>({error:'HTTP '+r.status}));if(r.ok&&j.job){SM.set([]);location.href='/job/'+j.job}else smNote(j.error||'Compile failed')}});
"""

JOB_JS = r"""
const jid=location.pathname.split('/').pop();const backUrl=document.getElementById('jobMeta')?.dataset.back||'/';const backLbl=document.getElementById('jobMeta')?.dataset.backlbl||'⌂ Home';
async function tick(){try{const r=await fetch('/api/job/'+jid);const j=await r.json();
 document.getElementById('st').textContent=j.status+(j.error?' — '+j.error:'');document.querySelector('.bar i').style.width=Math.round((j.progress||0)*100)+'%';
 document.getElementById('pct').textContent=Math.round((j.progress||0)*100)+'%';
 if(j.status==='done'&&j.item_id){document.getElementById('done').innerHTML='<a class="btn primary big" href="/item/'+j.item_id+'">▶ Open the result</a> <a class="btn" href="/">⌂ Home</a> <a class="btn" href="'+backUrl+'">'+backLbl+'</a>';return}
 if(j.status==='done'){document.getElementById('done').innerHTML='<a class="btn primary big" href="'+backUrl+'">✓ Done — '+backLbl+'</a>';return}
 if(j.status==='failed')return;setTimeout(tick,1000)}catch(e){setTimeout(tick,2500)}}document.addEventListener('DOMContentLoaded',tick);
"""


def render_studio() -> str:
    body = ('<div class="detail"><div class="nav"><a class="btn" href="/">⌂ Home</a><span class="btn" id="total">…</span></div>'
            '<video id="pv" controls playsinline preload="metadata"></video><div class="rows" id="rows">loading…</div>'
            '<div class="opts"><label>Title<input id="o_title" placeholder="my cut"></label>'
            '<label>Transition<select id="o_transition"><option value="fade">crossfade</option><option value="cut">hard cut</option></select></label>'
            '<label>Crossfade (s)<input id="o_xfade" type="number" step="0.1" min="0.1" max="2"></label>'
            '<label>Fade in/out at ends (s)<input id="o_fade_ends" type="number" step="0.1" min="0" max="3"></label>'
            '<label>Output size<select id="o_size"><option value="auto">auto (largest clip)</option><option value="768x448">768×448</option><option value="1280x704">1280×704</option><option value="1920x1080">1920×1080</option></select></label>'
            '<label>Audio<span><input id="o_mute" type="checkbox"> mute all</span></label></div>'
            '<div style="padding-bottom:90px"><a class="btn primary" href="#" id="go" style="font-size:17px;padding:12px 18px">⚙ Compile</a> '
            '<span style="color:var(--mut);font-size:13px">clips are trimmed, scaled to one size at 24 fps, joined, and the result lands in the library (tier compile)</span></div></div>'
            f"<script>{STUDIO_JS}</script>")
    return page("Spark Media · Studio", body)


JOB_TITLES = {
    "compile": ("Making your film…", "/studio", "✂ Studio"),
    "enhance": ("Enhancing clip…", "/", "⌂ Home"),
    "remix": ("Remixing clip…", "/", "⌂ Home"),
    "extend": ("Extending clip…", "/", "⌂ Home"),
    "episode": ("Rendering episode…", "/shows", "🎬 Shows"),
    "retake": ("Rendering retake…", "/shows", "🎬 Shows"),
    "recut": ("Cutting episode…", "/shows", "🎬 Shows"),
    "finish": ("Finishing episode…", "/shows", "🎬 Shows"),
    "turnaround": ("Rendering character turnaround…", "/cast", "🎭 Cast"),
    "plate": ("Rendering place plate…", "/shows", "🎬 Shows"),
    "voice-create": ("Creating character voice…", "/cast", "🎭 Cast"),
    "voice-clone": ("Cloning recorded voice…", "/voice", "🎙 Voice"),
    "voice-adopt": ("Saving house voice…", "/voice", "🎙 Voice"),
    "say": ("Speaking line…", "/cast", "🎭 Cast"),
    "mix": ("Mixing voice over clip…", "/cast", "🎭 Cast"),
    "shot": ("Rendering character shot…", "/cast", "🎭 Cast"),
    "describe": ("Describing library items…", "/", "⌂ Home"),
    "ref-test": ("Running Ref2VA test…", "/shows", "🎬 Shows"),
}


def render_job(c: sqlite3.Connection, jid: int) -> str | None:
    j = c.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
    if not j:
        return None
    spec = json.loads(j["spec"] or "{}")
    kind = (j["kind"] if "kind" in j.keys() and j["kind"] else "compile")
    heading, back_url, back_lbl = JOB_TITLES.get(kind, (f"Running {kind}…", "/", "⌂ Home"))
    if spec.get("episode_id"):
        back_url, back_lbl = f"/episode/{int(spec['episode_id'])}", "🎬 Back to board"
    elif spec.get("cast_id"):
        back_url, back_lbl = f"/cast/{int(spec['cast_id'])}", "🎭 Back to character"
    detail = f"{len(spec.get('clips', []))} clips · {html.escape(str(spec.get('transition', '')))}" if kind == "compile" else f"job #{jid} · {html.escape(kind)} · lane {html.escape(str(j['lane'] if 'lane' in j.keys() else 'cpu'))}"
    body = (f'<div class="detail" id="jobMeta" data-back="{html.escape(back_url)}" data-backlbl="{html.escape(back_lbl)}"><div class="nav"><a class="btn" href="/">⌂ Home</a><a class="btn" href="{html.escape(back_url)}">{html.escape(back_lbl)}</a></div>'
            f'<h2 style="margin:6px 0">{html.escape(heading)}</h2><p style="color:var(--mut)">{html.escape(str(spec.get("title") or spec.get("prompt") or "")[:140])}</p><p>status: <b id="st">{html.escape(j["status"])}</b> · <span id="pct">0%</span></p>'
            f'<div class="bar"><i></i></div><div id="done"></div><p style="color:var(--mut);font-size:13px">{detail}</p></div>'
            f"<script>{JOB_JS}</script>")
    return page(f"Spark Media · {kind} #{jid}", body)



CAST_JS = r"""
async function post(u,b){const r=await fetch(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});const j=await r.json().catch(()=>({error:'HTTP '+r.status}));if(!r.ok&&!j.error)j.error='HTTP '+r.status;return j}
function go(j){if(j.job){location.href='/job/'+j.job}else smNote(j.error||'Request failed')}
document.addEventListener('DOMContentLoaded',()=>{
 const f=document.getElementById('newcast');if(f){const q=new URLSearchParams(location.search);if(q.get('look'))f.look.value=q.get('look');
  const pick=document.getElementById('picklook');if(pick)pick.onclick=e=>{e.preventDefault();const a=SM.get();if(a.length)f.look.value=a[0].id;else smNote('Tap ＋ on a clip in the gallery first, then come back')};
  f.onsubmit=async e=>{e.preventDefault();const j=await post('/api/cast',{name:f.name.value.trim().toLowerCase(),seed:+f.seed.value||7,look:+f.look.value||null,ref_text:f.ref_text.value});go(j)}}
 const say=document.getElementById('say');if(say)say.onsubmit=async e=>{e.preventDefault();go(await post('/api/cast/'+say.dataset.id+'/say',{text:say.text.value,seed:+say.seed.value||null}))};
 const mix=document.getElementById('mix');if(mix){const pick=document.getElementById('pickclip');if(pick)pick.onclick=e=>{e.preventDefault();const a=SM.get();if(a.length)mix.clip.value=a[0].id;else smNote('Tap ＋ on a clip in the gallery first')};
  mix.onsubmit=async e=>{e.preventDefault();go(await post('/api/cast/'+mix.dataset.id+'/mix',{line_id:+mix.line.value,clip_id:+mix.clip.value,at:+mix.at.value||0}))}}
 const rv=document.getElementById('revoice');if(rv)rv.onclick=e=>{e.preventDefault();const p=document.getElementById('revoicePanel');if(p){p.style.display=p.style.display==='block'?'none':'block'}};
 const rvf=document.getElementById('revoiceForm');if(rvf)rvf.onsubmit=async e=>{e.preventDefault();go(await post('/api/cast/'+rvf.dataset.id+'/revoice',{seed:+rvf.seed.value||7}))};
 const shot=document.getElementById('shot');if(shot)shot.onsubmit=async e=>{e.preventDefault();go(await post('/api/cast/'+shot.dataset.id+'/shot',{prompt:shot.prompt.value,duration:+shot.duration.value||4,seed:+shot.seed.value||null}))};
 const ed=document.getElementById('edit');if(ed){ed.onsubmit=async e=>{e.preventDefault();const j=await post('/api/cast/'+ed.dataset.id+'/edit',{look:ed.look.value,voice_desc:ed.voice_desc.value});if(j.ok)location.reload();else smNote(j.error||'Save failed')};
  const t=document.getElementById('turn');if(t)t.onclick=async e=>{e.preventDefault();if(!ed.look.value.trim()){smNote('Write the look first, then save.');return}go(await post('/api/cast/'+ed.dataset.id+'/turnaround',{}))}}
 const pin=document.getElementById('pin');if(pin)pin.onsubmit=async e=>{e.preventDefault();const j=await post('/api/cast/'+pin.dataset.id+'/look',{item_id:+pin.item.value,at:pin.at.value===''?null:+pin.at.value});if(j.ok)location.reload();else smNote(j.error||'Pin failed')};
});
"""


def render_cast(c: sqlite3.Connection) -> str:
    rows = c.execute("SELECT * FROM cast ORDER BY id DESC").fetchall()
    cards = []
    for r in rows:
        ref = CAST_DIR / f"{r['name']}-ref.png"
        img = f'<img src="/castref/{r["id"]}.png" alt="">' if ref.exists() else '<div class="noimg">no look yet</div>'
        cards.append(f'<a class="ccard" href="/cast/{r["id"]}">{img}<div><b>{html.escape(r["name"])}</b><br><span class="mut">voice {"✓ ready" if r["voice_ok"] else "⏳ making"} · seed {r["seed"]}</span></div></a>')
    body = (f'<div class="detail"><div class="nav"><a class="btn" href="/">⌂ Home</a></div><h2 style="margin:6px 0">Cast</h2>'
            f'<p class="mut">A character = a look (one of your clips) + a voice that stays the same in every line. Make one, then speak lines, lay them on clips, or render new shots that start from the character\'s face.</p>'
            f'<div class="ccards">{"".join(cards) or "<p class=mut>No characters yet.</p>"}</div>'
            '<form id="newcast" class="opts"><label>Name<input name="name" required pattern="[A-Za-z0-9_-]{1,40}" placeholder="nova"></label>'
            '<label>Voice seed (any number; same seed = same voice)<input name="seed" type="number" value="7"></label>'
            '<label>Look: library clip # <span><input name="look" type="number" placeholder="e.g. 257" style="width:110px"> <button class="sbtn" id="picklook">use first clip in my film</button></span></label>'
            '<label>What the voice says first (to learn it)<textarea name="ref_text" rows="3" placeholder="leave empty for the default paragraph"></textarea></label>'
            '<div><button class="btn primary big" type="submit">🎭 Create character</button> <span class="mut">takes about a minute: the voice engine starts, speaks a reference, and learns it</span></div></form></div>'
            f"<script>{CAST_JS}</script>")
    return page("Spark Media · Cast", body)


def render_character(c: sqlite3.Connection, cid: int) -> str | None:
    r = c.execute("SELECT * FROM cast WHERE id=?", (cid,)).fetchone()
    if not r:
        return None
    lines = c.execute("SELECT * FROM items WHERE kind='audio' AND json_valid(meta) AND json_extract(meta,'$.cast_id')=? ORDER BY id DESC LIMIT 30", (cid,)).fetchall()
    made = c.execute("SELECT * FROM items WHERE kind='video' AND json_valid(meta) AND json_extract(meta,'$.cast_id')=? ORDER BY id DESC LIMIT 30", (cid,)).fetchall()
    ref = CAST_DIR / f"{r['name']}-ref.png"
    img = f'<img class="full" src="/castref/{cid}.png" alt="" style="max-height:40vh;object-fit:contain">' if ref.exists() else '<p class="mut">No look yet — create the character with a library clip number, or open a clip and tap “Make a character from this”.</p>'
    opts = "".join(f'<option value="{l["id"]}">#{l["id"]} · {html.escape((l["prompt"] or l["caption"] or "")[:60])}</option>' for l in lines)
    line_cards = "".join(f'<div class="row"><img src="/thumb/{l["sha12"]}.jpg"><div><div class="ttl">{html.escape(l["prompt"] or l["caption"] or "")}</div>'
                         f'<audio controls preload="none" src="/media/{l["sha12"]}{l["ext"]}" style="width:100%"></audio></div></div>' for l in lines)
    made_cards = "".join(f'<a class="card" href="/item/{m["id"]}"><img loading="lazy" src="/thumb/{m["sha12"]}.jpg" alt=""><span class="b">{fmt_dur(m["duration"])}</span><span class="t">{html.escape(m["tier"])}</span>'
                         f'<div class="m">{html.escape((m["created_at"] or "")[:16].replace("T", " "))}</div><div class="p">{html.escape((m["caption"] or m["prompt"] or "")[:120])}</div></a>' for m in made)
    sheet = c.execute("SELECT id, sha12 FROM items WHERE id=?", (r["sheet_item"],)).fetchone() if ("sheet_item" in r.keys() and r["sheet_item"]) else None
    look_form = (f'<form id="edit" data-id="{cid}" class="opts"><label>Look (one sentence: age, build, skin, hair, clothes — this is what every prompt says about them)'
                 f'<textarea name="look" rows="3">{html.escape(r["look"] or "")}</textarea></label><label>Voice (a few words)<input name="voice_desc" value="{html.escape(r["voice_desc"] or "")}"></label>'
                 f'<div><button class="btn primary" type="submit">Save</button> <button class="sbtn" id="turn" type="button">🔄 Make a turnaround (reference still + 5 views, ~1 min)</button></div></form>'
                 f'<form id="pin" data-id="{cid}" class="opts"><label>Pin a reference still from a library clip # <span><input name="item" type="number" style="width:110px" placeholder="clip #"> at <input name="at" type="number" step="0.1" style="width:80px" placeholder="s"> s</span></label>'
                 f'<div><button class="btn" type="submit">📌 Pin as reference</button> <span class="mut">the reference still is the picture every final shot gets (Ref2VA), so the face stays the same</span></div></form>'
                 + (f'<p><a class="btn" href="/item/{sheet["id"]}">🪞 Turnaround sheet</a></p>' if sheet else ""))
    body = (f'<div class="detail"><div class="nav"><a class="btn" href="/">⌂ Home</a><a class="btn" href="/cast">🎭 Cast</a>' + (f'<a class="btn" href="/show/{r["show_id"]}">🎬 Show</a>' if r["show_id"] else "") + '</div>'
            f'<h2 style="margin:6px 0">{html.escape(r["name"])}</h2><p class="mut">voice {"✓ ready" if r["voice_ok"] else "⏳ still being made — speaking will use the built-in voice until then"} · seed {r["seed"]} · <a href="#" id="revoice" data-id="{cid}" data-seed="{r["seed"]}">↻ re-make the voice</a></p>'
            f'<div id="revoicePanel" style="display:none;background:var(--card);border-radius:10px;padding:12px;margin:8px 0"><form id="revoiceForm" data-id="{cid}" style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">'
            f'<label style="font-size:13px;color:var(--mut)">New voice seed <input name="seed" type="number" value="{int(r["seed"] or 7) + 1}" style="width:90px;background:#0b0d11;color:var(--fg);border:1px solid #2a2f3a;border-radius:6px;padding:6px"></label>'
            f'<button class="btn primary" type="submit" style="margin:0">↻ Re-make voice</button></form></div>{img}{look_form}'
            f'<form id="say" data-id="{cid}" class="opts"><label>Say a line<textarea name="text" rows="2" required placeholder="Punch it. Warp speed in three, two, one."></textarea></label>'
            f'<label>Take seed (same seed = same take)<input name="seed" type="number" value="{r["seed"]}"></label><div><button class="btn primary big" type="submit">🗣 Speak</button> <span class="mut">~30 s (starts the voice engine if needed)</span></div></form>'
            f'<h3>Lines</h3><div class="rows">{line_cards or "<p class=mut>none yet</p>"}</div>'
            + (f'<form id="mix" data-id="{cid}" class="opts"><label>Put a line on a clip<select name="line">{opts}</select></label>'
               f'<label>Clip # <span><input name="clip" type="number" placeholder="library clip number" style="width:120px"> <button class="sbtn" id="pickclip">first clip in my film</button></span></label>'
               f'<label>Start at (seconds)<input name="at" type="number" step="0.1" value="0.5"></label><div><button class="btn primary" type="submit">🎬 Put it on the clip</button> <span class="mut">the clip\'s own sound ducks under the line</span></div></form>' if lines else "")
            + f'<form id="shot" data-id="{cid}" class="opts"><label>New shot with {html.escape(r["name"])} (starts from the face above)<textarea name="prompt" rows="2" required placeholder="slow push-in, warm light, she looks up and smiles"></textarea></label>'
              f'<label>Seconds<input name="duration" type="number" min="2" max="15" value="4"></label><label>Seed<input name="seed" type="number" value="{r["seed"]}"></label>'
              f'<div><button class="btn primary" type="submit">🎥 Render shot</button> <span class="mut">~2 min for 4 s; the look carries over from the reference frame</span></div></form>'
            f'<h3>Made with {html.escape(r["name"])}</h3><div class="grid" style="padding:0">{made_cards or "<p class=mut>nothing yet</p>"}</div></div><script>{CAST_JS}</script>')
    return page(f"Spark Media · {r['name']}", body)


def _configured_token() -> str:
    env_tok = (os.environ.get("SPARK_MEDIA_TOKEN") or "").strip()
    if env_tok:
        return env_tok
    try:
        if TOKEN_FILE.is_file():
            return TOKEN_FILE.read_text().strip()
    except OSError:
        pass
    return ""


class Handler(BaseHTTPRequestHandler):
    server_version = "SparkMedia/1.1"

    def log_message(self, fmt, *args):  # quieter access log
        req = args[0] if args else ""
        if "/thumb/" in req or "/strip/" in req or "GET /health " in req:
            return
        log("%s %s" % (self.address_string(), fmt % args))

    def _is_loopback_socket(self) -> bool:
        return self.client_address[0] in ("127.0.0.1", "::1")

    def _has_proxy_headers(self) -> bool:
        return any(self.headers.get(h) for h in ("X-Forwarded-For", "Forwarded", "Tailscale-User-Login", "X-Forwarded-Host"))

    def _is_local_direct(self) -> bool:
        return self._is_loopback_socket() and not self._has_proxy_headers()

    def _check_mutation_auth(self) -> tuple[bool, str]:
        if self._is_local_direct():
            return True, "local"
        sfs = (self.headers.get("Sec-Fetch-Site") or "").strip().lower()
        if sfs == "cross-site":
            return False, "cross-site request blocked"
        ts_user = (self.headers.get("Tailscale-User-Login") or "").strip()
        if self._is_loopback_socket() and ts_user:
            allowed = [str(u).strip().lower() for u in (load_config().get("allowed_tailscale_users") or []) if str(u).strip()]
            if ts_user.lower() in allowed:
                return True, f"tailscale:{ts_user}"
            return False, "tailscale user not in allowed_tailscale_users"
        tok = _configured_token()
        if tok:
            hdr = (self.headers.get("X-Spark-Media-Token") or "").strip()
            if hdr and hmac.compare_digest(hdr, tok):
                return True, "token"
            auth = (self.headers.get("Authorization") or "").strip()
            if auth.lower().startswith("bearer ") and hmac.compare_digest(auth[7:].strip(), tok):
                return True, "bearer"
            cookies = self.headers.get("Cookie") or ""
            for part in cookies.split(";"):
                k, _, v = part.strip().partition("=")
                if k == "sm_token" and hmac.compare_digest(v.strip(), tok):
                    return True, "cookie"
        return False, "auth required — use the HTTPS Tailscale page or localhost"

    def _send(self, code: int, body: bytes, ctype: str = "text/html; charset=utf-8", extra: dict | None = None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "same-origin")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_file(self, path: Path, ctype: str, cache: bool = True):
        if not path.is_file():
            return self._send(404, b"not found", "text/plain")
        size = path.stat().st_size
        rng = self.headers.get("Range")
        start, end = 0, size - 1
        code = 200
        if rng and rng.startswith("bytes="):
            a, _, b = rng[6:].partition("-")
            try:
                start = int(a) if a else max(0, size - int(b))
                end = int(b) if (a and b) else end
            except ValueError:
                return self._send(416, b"", "text/plain", {"Content-Range": f"bytes */{size}"})
            if start >= size or start > end:
                return self._send(416, b"", "text/plain", {"Content-Range": f"bytes */{size}"})
            end = min(end, size - 1)
            code = 206
        length = end - start + 1
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("X-Content-Type-Options", "nosniff")
        if cache:
            self.send_header("Cache-Control", "public, max-age=86400")
        if code == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        if self.command == "HEAD":
            return
        with path.open("rb") as f:
            f.seek(start)
            left = length
            while left > 0:
                chunk = f.read(min(1 << 20, left))
                if not chunk:
                    break
                try:
                    self.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    return
                left -= len(chunk)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        u = urllib.parse.urlsplit(self.path)
        qs = urllib.parse.parse_qs(u.query)
        g = lambda k, d="": (qs.get(k) or [d])[0]  # noqa: E731
        p = u.path
        try:
            if p == "/health":
                return self._send(200, b"ok", "text/plain")
            if p.startswith("/thumb/") or p.startswith("/strip/"):
                name = os.path.basename(p)
                if not re.fullmatch(r"[0-9a-f]{12}\.jpg", name):
                    return self._send(404, b"", "text/plain")
                return self._send_file((THUMBS if p.startswith("/thumb/") else STRIPS) / name, "image/jpeg")
            if p.startswith("/media/"):
                name = os.path.basename(p)
                m = re.fullmatch(r"([0-9a-f]{12})(\.[a-z0-9]+)", name)
                if not m:
                    return self._send(404, b"", "text/plain")
                with contextlib.closing(db()) as c:
                    r = c.execute("SELECT store_path, ext FROM items WHERE sha12=?", (m.group(1),)).fetchone()
                if not r:
                    return self._send(404, b"", "text/plain")
                return self._send_file(Path(r["store_path"]), mimetypes.guess_type(r["store_path"])[0] or "application/octet-stream")
            with contextlib.closing(db()) as c:
                if p == "/":
                    try:
                        pg = max(1, int(g("page", "1") or 1))
                    except ValueError:
                        pg = 1
                    tag = g("tag") or ("liked" if g("liked") == "1" else "")
                    voices = g("voices") == "1"
                    clean = g("clean") == "1"
                    parts = g("parts") == "1"
                    dur = g("dur")
                    sort = g("sort")
                    min_dur = g("min_dur")
                    max_dur = g("max_dur")
                    if g("partial") == "1":
                        return self._send(200, json.dumps(render_gallery_partial(c, g("q"), g("kind"), g("project"), g("tier"), pg, tag=tag, voices=voices, clean=clean, parts=parts, dur=dur, sort=sort, min_dur=min_dur, max_dur=max_dur)).encode(), "application/json")
                    return self._send(200, render_gallery(c, g("q"), g("kind"), g("project"), g("tier"), pg, tag=tag, voices=voices, clean=clean, parts=parts, dur=dur, sort=sort, min_dur=min_dur, max_dur=max_dur).encode())
                if p == "/api/h3-busy":
                    return self._send(200, json.dumps(h3_busy_status(c)).encode(), "application/json")
                m = re.fullmatch(r"/item/(\d+)", p)
                if m:
                    out = render_item(c, int(m.group(1)))
                    return self._send(200, out.encode()) if out else self._send(404, b"no such item", "text/plain")
                if p == "/api/items.json":
                    try:
                        lim = max(1, min(1000, int(g("limit", "200") or 200)))
                    except ValueError:
                        lim = 200
                    w_api, a_api = ["hidden=0"], []
                    if g("kind") in ("video", "image", "audio"):
                        w_api.append("kind=?"); a_api.append(g("kind"))
                    dw, da, _, _, _, _ = _duration_filter(g("dur"), g("min_dur"), g("max_dur"))
                    w_api.extend(dw); a_api.extend(da)
                    _, ord_api = _sort_clause(g("sort"))
                    rows = [dict(r) for r in c.execute(f"SELECT id,sha12,kind,ext,project,tier,tags,prompt,caption,seed,steps,width,height,duration,created_at,elapsed_s,orig_path FROM items WHERE {' AND '.join(w_api)} ORDER BY {ord_api} LIMIT ?", (*a_api, lim))]
                    return self._send(200, json.dumps(rows).encode(), "application/json")
                if p == "/api/feedback":
                    try:
                        lim = max(1, min(1000, int(g("limit", "200") or 200)))
                    except ValueError:
                        lim = 200
                    rows = list_feedback(c, rating=g("rating"), kind=g("kind"), project=g("project"), limit=lim)
                    return self._send(200, json.dumps(rows).encode(), "application/json")
                if p == "/api/feedback.md":
                    return self._send(200, render_feedback_md(c).encode(), "text/markdown; charset=utf-8")
                if p == "/api/taste-profile.md":
                    return self._send(200, taste_digest.read_profile().encode(), "text/markdown; charset=utf-8")
                if p == "/api/feedback/stats":
                    return self._send(200, json.dumps(taste_digest.pending_stats(c)).encode(), "application/json")
                if p == "/archived":
                    return self._send(200, taste_digest.render_archived(c).encode())
                if p == "/taste":
                    return self._send(200, taste_digest.render_taste_page(c).encode())
                if p == "/studio":
                    return self._send(200, render_studio().encode())
                if p == "/cast":
                    return self._send(200, render_cast(c).encode())
                if p == "/voice":
                    return self._send(200, voice_capture.render_voice_page(c).encode())
                m = re.fullmatch(r"/cast/(\d+)", p)
                if m:
                    out = render_character(c, int(m.group(1)))
                    return self._send(200, out.encode()) if out else self._send(404, b"no such character", "text/plain")
                m = re.fullmatch(r"/castref/(\d+)\.png", p)
                if m:
                    r = c.execute("SELECT name, ref_path FROM cast WHERE id=?", (int(m.group(1)),)).fetchone()
                    if not r:
                        return self._send(404, b"", "text/plain")
                    try:
                        cname = validate_cast_name(r["name"])
                    except ValueError:
                        return self._send(404, b"", "text/plain")
                    target = (CAST_DIR / f"{cname}-ref.png").resolve()
                    if not target.is_relative_to(CAST_DIR.resolve()):
                        return self._send(403, b"forbidden", "text/plain")
                    return self._send_file(target, "image/png", cache=False)
                if p == "/shows":
                    return self._send(200, episodes.render_shows(c).encode())
                if re.fullmatch(r"/show/\d+", p):
                    out = episodes.render_show(c, int(p[6:]))
                    return self._send(200, out.encode()) if out else self._send(404, b"no such show", "text/plain")
                if re.fullmatch(r"/episode/\d+", p):
                    out = episodes.render_board(c, int(p[9:]))
                    return self._send(200, out.encode()) if out else self._send(404, b"no such episode", "text/plain")
                if re.fullmatch(r"/episode/\d+/notes", p):
                    out = episodes.render_notes(c, int(p.split("/")[2]))
                    return self._send(200, out.encode()) if out else self._send(404, b"no such episode", "text/plain")
                if re.fullmatch(r"/episode/\d+/exports", p):
                    out = episodes.render_exports(c, int(p.split("/")[2]))
                    return self._send(200, out.encode()) if out else self._send(404, b"no such episode", "text/plain")
                m = re.fullmatch(r"/export/(\d+)/([A-Za-z0-9._-]+)", p)
                if m:
                    fname = m.group(2)
                    if fname in (".", "..") or ".." in fname:
                        return self._send(400, b"bad filename", "text/plain")
                    ep = episodes.load_episode(c, int(m.group(1)))
                    if not ep:
                        return self._send(404, b"no such episode", "text/plain")
                    base_exp = episodes.exports_dir(ep).resolve()
                    f = (base_exp / fname).resolve()
                    if not f.is_relative_to(base_exp):
                        return self._send(403, b"forbidden", "text/plain")
                    return self._send_file(f, "application/xml" if f.suffix == ".fcpxml" else "text/plain; charset=utf-8", cache=False)
                if p == "/api/shows":
                    rows = [dict(r) for r in c.execute("SELECT id, slug, name, logline, style, created_at FROM shows ORDER BY id DESC")]
                    return self._send(200, json.dumps(rows).encode(), "application/json")
                if p == "/api/context" or re.fullmatch(r"/api/shows/\d+/context", p):
                    sid = int(p.split("/")[3]) if p.startswith("/api/shows/") else None
                    txt = episodes.show_context(c, show_id=sid, show_query=g("show") or None)
                    return self._send(200, txt.encode(), "text/plain; charset=utf-8") if txt is not None else self._send(404, b"no such show", "text/plain")
                if re.fullmatch(r"/api/shows/\d+/story", p):
                    st_data = episodes.show_story(c, int(p.split("/")[3]))
                    return self._send(200, json.dumps(st_data).encode(), "application/json") if st_data is not None else self._send(404, b"no such show", "text/plain")
                if p == "/api/episodes":
                    rows = [dict(r) for r in c.execute("SELECT e.id, e.show_id, e.code, e.name, e.status, e.size, e.final_size, e.cut_item, e.final_item, e.finish_item, e.updated_at, s.name AS show FROM episodes e JOIN shows s ON s.id=e.show_id ORDER BY e.id DESC")]
                    return self._send(200, json.dumps(rows).encode(), "application/json")
                if re.fullmatch(r"/api/episodes/\d+/status", p):
                    return self._send(200, json.dumps(episodes.episode_status(c, int(p.split("/")[3]))).encode(), "application/json")
                if re.fullmatch(r"/api/episodes/\d+", p):
                    ep = episodes.load_episode(c, int(p.rsplit("/", 1)[1]))
                    return self._send(200, json.dumps(ep or {"error": "no such episode"}, default=str).encode(), "application/json")
                m = re.fullmatch(r"/job/(\d+)", p)
                if m:
                    out = render_job(c, int(m.group(1)))
                    return self._send(200, out.encode()) if out else self._send(404, b"no such job", "text/plain")
                m = re.fullmatch(r"/api/job/(\d+)", p)
                if m:
                    j = c.execute("SELECT id,kind,lane,status,progress,output,item_id,error,created_at FROM jobs WHERE id=?", (int(m.group(1)),)).fetchone()
                    return self._send(200, json.dumps(dict(j) if j else {"error": "no such job"}).encode(), "application/json")
                if p == "/api/items/by-ids":
                    ids = [int(x) for x in re.findall(r"\d+", g("ids"))][:200]
                    rows = []
                    for i in ids:
                        r = c.execute("SELECT id,sha12,kind,ext,project,tier,prompt,caption,width,height,duration,created_at,meta FROM items WHERE id=?", (i,)).fetchone()
                        if r:
                            d = dict(r); d["meta"] = json.loads(d.get("meta") or "{}"); rows.append(d)
                    return self._send(200, json.dumps(rows).encode(), "application/json")
                if p == "/api/stats":
                    st = {k: v for k, v in c.execute("SELECT kind, count(*) FROM items GROUP BY kind")}
                    st["bytes"] = c.execute("SELECT coalesce(sum(bytes),0) FROM items").fetchone()[0]
                    st["projects"] = c.execute("SELECT count(DISTINCT project) FROM items").fetchone()[0]
                    return self._send(200, json.dumps(st).encode(), "application/json")
            return self._send(404, b"not found", "text/plain")
        except Exception as e:  # noqa: BLE001
            log(f"500 {p}: {e!r}")
            return self._send(500, b"internal server error", "text/plain")

    def do_POST(self):
        u = urllib.parse.urlsplit(self.path)
        if u.path in ("/api/ingest", "/api/scan"):
            if not self._is_local_direct():
                return self._send(403, json.dumps({"error": "local only"}).encode(), "application/json")
        else:
            ok_auth, why_auth = self._check_mutation_auth()
            if not ok_auth:
                return self._send(403, json.dumps({"error": why_auth}).encode(), "application/json")
        if u.path == "/api/voice-sample":  # raw audio body, not JSON
            try:
                return voice_capture.handle_upload(self)
            except Exception as e:  # noqa: BLE001
                log(f"500 POST {u.path}: {e!r}")
                return self._send(500, json.dumps({"error": "internal server error"}).encode(), "application/json")
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return self._send(400, json.dumps({"error": "invalid Content-Length"}).encode(), "application/json")
        if n < 0:
            return self._send(400, json.dumps({"error": "negative Content-Length"}).encode(), "application/json")
        if n > (1 << 20):
            return self._send(413, json.dumps({"error": "request body too large"}).encode(), "application/json")
        try:
            body = json.loads(self.rfile.read(n) or b"{}") if n else {}
            if not isinstance(body, dict):
                return self._send(400, json.dumps({"error": "json object expected"}).encode(), "application/json")
        except json.JSONDecodeError:
            return self._send(400, json.dumps({"error": "bad json"}).encode(), "application/json")
        if (u.path.startswith("/api/episodes") or u.path.startswith("/api/shots/") or u.path.startswith("/api/takes/")
                or u.path.startswith("/api/shows/") or u.path in ("/api/describe", "/api/ref-test", "/api/quick")
                or re.fullmatch(r"/api/items/\d+/(extend|describe|enhance|remix)", u.path)
                or re.fullmatch(r"/api/cast/\d+/(turnaround|look|edit)", u.path)):
            try:
                return self._send(200, json.dumps(episodes.api_post(u.path, body)).encode(), "application/json")
            except ValueError as e:
                return self._send(400, json.dumps({"error": str(e)}).encode(), "application/json")
            except Exception as e:  # noqa: BLE001
                log(f"500 POST {u.path}: {e!r}")
                return self._send(500, json.dumps({"error": "internal server error"}).encode(), "application/json")
        if u.path in ("/api/voice-pick", "/api/voice-default"):
            try:
                return (voice_capture.handle_pick if u.path == "/api/voice-pick" else voice_capture.handle_default)(self, body)
            except Exception as e:  # noqa: BLE001
                log(f"500 POST {u.path}: {e!r}")
                return self._send(500, json.dumps({"error": "internal server error"}).encode(), "application/json")
        if u.path == "/api/cast" or re.fullmatch(r"/api/cast/\d+/(say|mix|shot|revoice)", u.path):
            try:
                if u.path == "/api/cast":
                    name = validate_cast_name(body.get("name") or "")
                    with contextlib.closing(db()) as c:
                        try:
                            cur = c.execute("INSERT INTO cast(name,created_at,seed,look_item,ref_text) VALUES (?,?,?,?,?)",
                                            (name, dt.datetime.now().isoformat(timespec="seconds"), int(body.get("seed") or 7), body.get("look") or None, str(body.get("ref_text") or "")[:2000]))
                            c.commit(); cid = cur.lastrowid
                        except sqlite3.IntegrityError:
                            return self._send(400, json.dumps({"error": "that name exists"}).encode(), "application/json")
                    if body.get("look"):
                        try:
                            with contextlib.closing(db()) as cc:
                                reference_frame(cc, int(body["look"]), name)
                        except Exception as e:  # noqa: BLE001
                            log(f"reference frame failed for {name}: {e!r}")
                    jid = queue_job("voice-create", {"name": name, "seed": int(body.get("seed") or 7)})
                    return self._send(200, json.dumps({"cast_id": cid, "job": jid}).encode(), "application/json")
                cid, action = int(u.path.split("/")[3]), u.path.rsplit("/", 1)[-1]
                if action == "revoice":
                    with contextlib.closing(db()) as c:
                        ch = c.execute("SELECT name, seed FROM cast WHERE id=?", (cid,)).fetchone()
                    if not ch:
                        return self._send(404, json.dumps({"error": "no such character"}).encode(), "application/json")
                    cname = validate_cast_name(ch["name"])
                    return self._send(200, json.dumps({"job": queue_job("voice-create", {"name": cname, "seed": int(body.get("seed") or ch["seed"] or 7), "force": True})}).encode(), "application/json")
                spec = {"cast_id": cid, **{k: body.get(k) for k in ("text", "seed", "line_id", "clip_id", "at", "lufs", "gain", "prompt", "duration", "width", "height")}}
                if action == "say" and not str(spec.get("text") or "").strip():
                    return self._send(400, json.dumps({"error": "text?"}).encode(), "application/json")
                if action == "shot" and not str(spec.get("prompt") or "").strip():
                    return self._send(400, json.dumps({"error": "prompt?"}).encode(), "application/json")
                return self._send(200, json.dumps({"job": queue_job(action, spec)}).encode(), "application/json")
            except ValueError as e:
                return self._send(400, json.dumps({"error": str(e)}).encode(), "application/json")
            except Exception as e:  # noqa: BLE001
                log(f"500 POST {u.path}: {e!r}")
                return self._send(500, json.dumps({"error": "internal server error"}).encode(), "application/json")
        if u.path == "/api/compile":
            try:
                clips = [c for c in body.get("clips", []) if isinstance(c, dict) and str(c.get("id", "")).isdigit()]
                if not clips or len(clips) > 60:
                    return self._send(400, json.dumps({"error": "1-60 clips"}).encode(), "application/json")
                spec = {"title": str(body.get("title") or "")[:80], "clips": [{"id": int(c["id"]), "in": c.get("in"), "out": c.get("out"), "still": c.get("still")} for c in clips],
                        "transition": "fade" if body.get("transition") == "fade" else "cut", "xfade": float(body.get("xfade") or 0.4),
                        "fade_ends": float(body.get("fade_ends") or 0), "size": str(body.get("size") or "auto")[:12], "mute": bool(body.get("mute"))}
                jid = queue_job("compile", spec)
                return self._send(200, json.dumps({"job": jid}).encode(), "application/json")
            except (TypeError, ValueError) as e:
                return self._send(400, json.dumps({"error": str(e)}).encode(), "application/json")
            except Exception as e:  # noqa: BLE001
                log(f"500 POST {u.path}: {e!r}")
                return self._send(500, json.dumps({"error": "internal server error"}).encode(), "application/json")
        try:
            if u.path == "/api/feedback/digest":
                with contextlib.closing(db()) as c:
                    res = taste_digest.run_digest(
                        c,
                        force=bool(body.get("force", True)),
                        archive_disliked=bool(body.get("archive_disliked", True)),
                        allow_fallback=bool(body.get("allow_fallback", False)),
                    )
                code = 200 if res.get("ok") else 503
                return self._send(code, json.dumps(res).encode(), "application/json")
            if u.path == "/api/feedback/restore":
                try:
                    iid = int(body["id"])
                except (KeyError, TypeError, ValueError):
                    return self._send(400, json.dumps({"error": "valid id required"}).encode(), "application/json")
                with contextlib.closing(db()) as c:
                    res = taste_digest.restore_item(c, iid)
                if res is None:
                    return self._send(404, json.dumps({"error": "no such item"}).encode(), "application/json")
                return self._send(200, json.dumps(res).encode(), "application/json")
            if u.path == "/api/feedback/purge-one":
                try:
                    iid = int(body["id"])
                except (KeyError, TypeError, ValueError):
                    return self._send(400, json.dumps({"error": "valid id required"}).encode(), "application/json")
                with contextlib.closing(db()) as c:
                    res = taste_digest.purge_item(c, iid)
                if res is None:
                    return self._send(404, json.dumps({"error": "no such item"}).encode(), "application/json")
                return self._send(200, json.dumps(res).encode(), "application/json")
            if u.path == "/api/feedback/purge-expired":
                days = body.get("days")
                with contextlib.closing(db()) as c:
                    res = taste_digest.purge_expired_archives(c, days=int(days) if days is not None else None)
                return self._send(200, json.dumps(res).encode(), "application/json")
            if u.path == "/api/feedback":
                try:
                    iid = int(body["id"])
                except (KeyError, TypeError, ValueError):
                    return self._send(400, json.dumps({"error": "valid id required"}).encode(), "application/json")
                note_val = body["note"] if "note" in body else None
                try:
                    with contextlib.closing(db()) as c:
                        res = set_feedback(c, iid, body.get("rating"), note=note_val)
                except ValueError as e:
                    return self._send(400, json.dumps({"error": str(e)}).encode(), "application/json")
                if res is None:
                    return self._send(404, json.dumps({"error": "no such item"}).encode(), "application/json")
                return self._send(200, json.dumps(res).encode(), "application/json")
            if u.path == "/api/like":
                try:
                    iid = int(body["id"])
                except (KeyError, TypeError, ValueError):
                    return self._send(400, json.dumps({"error": "valid id required"}).encode(), "application/json")
                note_val = body["note"] if "note" in body else None
                with contextlib.closing(db()) as c:
                    if body.get("liked"):
                        res = set_feedback(c, iid, "liked", note=note_val)
                    else:
                        prev = c.execute("SELECT rating FROM feedback WHERE item_id=?", (iid,)).fetchone()
                        if prev and prev["rating"] == "disliked":
                            res = {"id": iid, "liked": False}
                        else:
                            res = set_feedback(c, iid, "")
                if res is None:
                    return self._send(404, json.dumps({"error": "no such item"}).encode(), "application/json")
                return self._send(200, json.dumps({"id": iid, "liked": bool(body.get("liked"))}).encode(), "application/json")
            if u.path == "/api/ingest":
                with contextlib.closing(db()) as c:
                    iid = ingest_file(c, Path(body["path"]), project=body.get("project", ""), tier=body.get("tier", ""), tags=body.get("tags", ""),
                                      caption=body.get("caption", ""), prompt=body.get("prompt", ""), force_meta=bool(body.get("force")))
                    c.commit()
                return self._send(200, json.dumps({"id": iid}).encode(), "application/json")
            if u.path == "/api/scan":
                return self._send(200, json.dumps(scan(full=bool(body.get("full")))).encode(), "application/json")
        except Exception as e:  # noqa: BLE001
            log(f"500 POST {u.path}: {e!r}")
            return self._send(500, json.dumps({"error": "internal server error"}).encode(), "application/json")
        return self._send(404, b"not found", "text/plain")


def _auto_describe_batch() -> None:
    cfg = load_config()
    if not cfg.get("auto_describe"):
        return
    batch = max(1, min(20, int(cfg.get("auto_describe_batch") or 5)))
    if not episodes.detect_vision_model(timeout=2.0):
        return
    try:
        res = episodes.job_describe(0, {"limit": batch}, lambda f: None)
        if res.get("described"):
            log(f"auto-describe: {res['described']} of {res['of']} items described")
    except Exception as e:  # noqa: BLE001
        log(f"auto-describe skipped: {e!r}")


def serve(port: int) -> None:
    def loop():
        while True:
            try:
                scan()
                _auto_describe_batch()
                taste_digest.periodic_housekeeping()
            except Exception as e:  # noqa: BLE001
                log(f"periodic scan failed: {e!r}")
            time.sleep(SCAN_EVERY_S)
    threading.Thread(target=loop, daemon=True, name="scan").start()
    threading.Thread(target=jobs_loop, args=("cpu",), daemon=True, name="jobs-cpu").start()
    threading.Thread(target=jobs_loop, args=("h3",), daemon=True, name="jobs-h3").start()
    with contextlib.closing(db()) as c:  # a job that was running when the service stopped goes back to the queue
        n = c.execute("UPDATE jobs SET status='queued', progress=0 WHERE status='running'").rowcount
        c.commit()
    if n:
        log(f"re-queued {n} job(s) that were running at the last stop")
    threading.Thread(target=drama_idle_loop, daemon=True, name="drama-idle").start()
    host = os.environ.get("SPARK_MEDIA_HOST", "0.0.0.0")
    srv = ThreadingHTTPServer((host, port), Handler)
    srv.daemon_threads = True
    log(f"serving on {host}:{port}, library {LIB}")
    srv.serve_forever()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("serve")
    s = sub.add_parser("scan"); s.add_argument("--full", action="store_true")
    i = sub.add_parser("ingest"); i.add_argument("file"); i.add_argument("--caption", default=""); i.add_argument("--prompt", default="")
    i.add_argument("--project", default=""); i.add_argument("--tier", default=""); i.add_argument("--tags", default=""); i.add_argument("--force", action="store_true")
    sub.add_parser("import-discord-log"); sub.add_parser("stats")
    im = sub.add_parser("import-manifest", help="load an episode_rough.py run (plan.json + manifest.json [+ cut mp4]) into the board")
    im.add_argument("plan"); im.add_argument("manifest"); im.add_argument("--cut", default="")
    ep = sub.add_parser("episode", help="create an episode from a plan JSON (show + shots); --start queues the render")
    ep.add_argument("plan"); ep.add_argument("--start", action="store_true"); ep.add_argument("--tier", default="rough"); ep.add_argument("--telegram", default="")
    de = sub.add_parser("describe", help="describe clips with the local vision model (what is in them → search)")
    de.add_argument("--limit", type=int, default=50); de.add_argument("--item", type=int, default=0)
    dg = sub.add_parser("digest", help="distill ♥/👎 ratings + notes into the AI Taste Profile and archive digested 👎 items for 30 days")
    dg.add_argument("--force", action="store_true"); dg.add_argument("--no-archive", action="store_true"); dg.add_argument("--fallback", action="store_true")
    pe = sub.add_parser("purge-expired", help="permanently delete archived 👎 items older than retention window (default 30 days)")
    pe.add_argument("--days", type=int, default=0)
    a = ap.parse_args()
    if a.cmd == "serve":
        serve(int(os.environ.get("SPARK_MEDIA_PORT", "8120")))
    elif a.cmd == "scan":
        print(json.dumps(scan(full=a.full)))
    elif a.cmd == "ingest":
        c = db()
        iid = ingest_file(c, Path(a.file), project=a.project, tier=a.tier, tags=a.tags, caption=a.caption, prompt=a.prompt, force_meta=a.force)
        c.commit(); c.close()
        print(json.dumps({"id": iid}))
    elif a.cmd == "import-discord-log":
        print(json.dumps({"touched": import_discord_log()}))
    elif a.cmd == "import-manifest":
        c = db()
        ep_id = episodes.import_manifest(c, Path(a.plan), Path(a.manifest), Path(a.cut) if a.cut else None)
        c.close()
        print(json.dumps({"episode_id": ep_id, "board": episodes.board_url(ep_id)}))
    elif a.cmd == "episode":
        c = db()
        show_id, ep_id = episodes.create_from_plan(c, json.loads(Path(a.plan).read_text()))
        c.close()
        res = {"show_id": show_id, "episode_id": ep_id, "board": episodes.board_url(ep_id)}
        if a.start:
            res["job"] = queue_job("episode", {"episode_id": ep_id, "tier": a.tier, "telegram": a.telegram})
        print(json.dumps(res))
    elif a.cmd == "describe":
        print(json.dumps(episodes.job_describe(0, {"item_id": a.item} if a.item else {"limit": a.limit}, lambda f: None)))
    elif a.cmd == "digest":
        with contextlib.closing(db()) as c:
            print(json.dumps(taste_digest.run_digest(c, force=a.force, archive_disliked=not a.no_archive, allow_fallback=a.fallback), indent=2))
    elif a.cmd == "purge-expired":
        with contextlib.closing(db()) as c:
            print(json.dumps(taste_digest.purge_expired_archives(c, days=a.days or None), indent=2))
    elif a.cmd == "stats":
        c = db()
        print(json.dumps({k: v for k, v in c.execute("SELECT kind, count(*) FROM items GROUP BY kind")} | {"bytes": c.execute("SELECT coalesce(sum(bytes),0) FROM items").fetchone()[0]}))


if __name__ == "__main__":
    main()
