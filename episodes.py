#!/usr/bin/env python3
"""Spark Media productions — shows, episodes, shots and takes, rendered on maximus H3.

A show has a style, places, sounds and a cast. An episode is a list of shots; a shot is rendered as takes (one seed
each). Every take goes through the QA gate (streams, sound, a frozen-picture check, and the spoken line checked by
speech-to-text against the script); a failed take is rendered again at the next seed. The best take of each shot
(circled, else good, else newest not no-good) is cut in order. A rough tier (Turbo 4-step, small) proves the whole
episode in about an hour; the final tier renders at full quality with the cast's reference pictures (Ref2VA) so the
same faces come back in every shot. Loaded by spark_media.py (bind(module)); the H3 lane serialises everything that
touches the GPU pair.
"""
from __future__ import annotations

import base64
import contextlib
import datetime as dt
import difflib
import fcntl
import html
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

import story_bible

sm = None  # bound to the spark_media module (db, ingest_file, log, LIB, CAST_DIR, page, fmt_dur, queue_job)

HOME = Path.home()
H3_GEN = HOME / ".hermes/scripts/h3-video-gen.sh"
H3_I2V = HOME / ".hermes/scripts/h3-image2video.sh"
H3_MODE = HOME / ".hermes/scripts/h3-mode.sh"
H3_ENDPOINT = HOME / ".hermes/scripts/h3-endpoint.sh"
H3_DELIVER = HOME / ".hermes/scripts/h3-deliver-clip.sh"
PAIRB_MODE = HOME / "scripts/dgx/pairb-mode.sh"
H3_LANE_LOCK = Path("/tmp/h3-lane.lock")
TURBO_PEFT = HOME / "models/lora/turbo-v1.2-peft"
REF_TURBO_PEFT = HOME / "models/lora/ref2v-turbo-v1.0-peft"
VISION_BASE = "http://127.0.0.1:8888/v1"
VISION_URL = VISION_BASE + "/chat/completions"
VISION_MODEL = ""  # auto-detected from :8888/v1/models (never hardcoded)
FONT = next((p for p in (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
) if Path(p).exists()), "")
SCHEMA = """
CREATE TABLE IF NOT EXISTS shows (id INTEGER PRIMARY KEY, slug TEXT UNIQUE NOT NULL, name TEXT NOT NULL, dir TEXT DEFAULT '', style TEXT DEFAULT '',
  places TEXT DEFAULT '{}', sound TEXT DEFAULT '{}', created_at TEXT);
CREATE TABLE IF NOT EXISTS episodes (id INTEGER PRIMARY KEY, show_id INTEGER NOT NULL, code TEXT DEFAULT '', name TEXT NOT NULL, size TEXT DEFAULT '768x448',
  final_size TEXT DEFAULT '1280x704', seed_base INTEGER DEFAULT 1000, turbo INTEGER DEFAULT 1, retakes INTEGER DEFAULT 1, status TEXT DEFAULT 'planned',
  cut_item INTEGER, final_item INTEGER, reel_item INTEGER, finish_item INTEGER, notes TEXT DEFAULT '', job_id INTEGER, created_at TEXT, updated_at TEXT);
CREATE TABLE IF NOT EXISTS shots (id INTEGER PRIMARY KEY, episode_id INTEGER NOT NULL, no INTEGER NOT NULL, place TEXT DEFAULT '', action TEXT DEFAULT '',
  props TEXT DEFAULT '', cast TEXT DEFAULT '[]', lines TEXT DEFAULT '[]', seconds INTEGER DEFAULT 5, still TEXT DEFAULT '', prompt_override TEXT DEFAULT '',
  UNIQUE(episode_id, no));
CREATE TABLE IF NOT EXISTS takes (id INTEGER PRIMARY KEY, shot_id INTEGER NOT NULL, tier TEXT DEFAULT 'rough', seed INTEGER, item_id INTEGER, path TEXT DEFAULT '',
  prompt TEXT DEFAULT '', mode TEXT DEFAULT 't2va', elapsed REAL, qa TEXT DEFAULT '{}', verdict TEXT DEFAULT '', created_at TEXT);
CREATE TABLE IF NOT EXISTS continuity (id INTEGER PRIMARY KEY, show_id INTEGER NOT NULL, episode_id INTEGER, kind TEXT DEFAULT 'fact',
  text TEXT NOT NULL, visual INTEGER DEFAULT 0, cast_id INTEGER, active INTEGER DEFAULT 1, created_at TEXT);
CREATE INDEX IF NOT EXISTS takes_shot ON takes(shot_id);
CREATE INDEX IF NOT EXISTS continuity_show ON continuity(show_id, active);
"""
EXTRA_COLUMNS = {
    "cast": ["show_id INTEGER", "look TEXT DEFAULT ''", "voice_desc TEXT DEFAULT ''", "ref_path TEXT DEFAULT ''", "sheet_item INTEGER", "turn_item INTEGER"],
    "shows": [
        "plates TEXT DEFAULT '{}'", "logline TEXT DEFAULT ''", "render_notes TEXT DEFAULT ''", "palette TEXT DEFAULT ''",
        "camera_style TEXT DEFAULT ''", "music_bible TEXT DEFAULT ''", "soundscape_base TEXT DEFAULT ''",
        "avoid TEXT DEFAULT ''", "style_seed INTEGER", "matte_color TEXT DEFAULT '0x101418'",
    ],
    "episodes": ["rough_steps INTEGER", "final_steps INTEGER", "continuity INTEGER DEFAULT 1"],
    "shots": ["shot_size TEXT DEFAULT ''", "camera TEXT DEFAULT ''", "scene_id TEXT DEFAULT ''", "block_id TEXT DEFAULT ''"],
    "jobs": ["lane TEXT DEFAULT 'cpu'", "run_at TEXT"],
    "items": ["vision TEXT DEFAULT ''"],
}
H3_LANE = {"episode", "retake", "final-take", "extend", "turnaround", "shot", "ref-test", "plate", "enhance", "remix", "quick-render"}
TURBO8_PEFT = HOME / "models/lora/turbo-8step-peft"
LINE_MATCH_MIN = 0.85      # share of the script's words heard back (whisper small, language auto)
MAX_STRAY_WORDS = 2        # a shot with no lines may not produce speech
JUDGE_MIN = 0.5            # vision judge: same characters / same style vs the reference sheet (0-1)
_whisper = None
_whisper_lock = threading.Lock()
_h3_lock = threading.Lock()


def bind(module) -> None:
    global sm
    sm = module


def now() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def log(msg: str) -> None:
    sm.log("[episodes] " + msg)


def _migrate_cast_uniqueness(c) -> None:
    """Scope cast uniqueness to (show_id, name) instead of global name UNIQUE, preserving all rows/IDs."""
    row = c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='cast'").fetchone()
    if not row:
        return
    if "name TEXT UNIQUE" in (row[0] or ""):
        cols = [r[1] for r in c.execute("PRAGMA table_info(cast)")]
        col_list = ", ".join(cols)
        c.execute("PRAGMA foreign_keys=OFF")
        try:
            c.executescript(f"""
            BEGIN;
            CREATE TABLE cast_new (
              id INTEGER PRIMARY KEY, name TEXT NOT NULL, created_at TEXT, seed INTEGER, look_item INTEGER,
              ref_text TEXT DEFAULT '', voice_ok INTEGER DEFAULT 0, notes TEXT DEFAULT '', show_id INTEGER,
              look TEXT DEFAULT '', voice_desc TEXT DEFAULT '', ref_path TEXT DEFAULT '', sheet_item INTEGER, turn_item INTEGER,
              UNIQUE(show_id, name)
            );
            INSERT INTO cast_new({col_list}) SELECT {col_list} FROM cast;
            DROP TABLE cast;
            ALTER TABLE cast_new RENAME TO cast;
            CREATE UNIQUE INDEX IF NOT EXISTS cast_global_name ON cast(name) WHERE show_id IS NULL;
            COMMIT;
            """)
        finally:
            c.execute("PRAGMA foreign_keys=ON")
    # Fresh DBs start without legacy `name TEXT UNIQUE`, so ensure both uniqueness scopes exist always.
    c.execute("CREATE UNIQUE INDEX IF NOT EXISTS cast_show_name ON cast(show_id, name) WHERE show_id IS NOT NULL")
    c.execute("CREATE UNIQUE INDEX IF NOT EXISTS cast_global_name ON cast(name) WHERE show_id IS NULL")


def ensure_schema(c) -> None:
    c.executescript(SCHEMA)
    for table, cols in EXTRA_COLUMNS.items():
        for col in cols:
            try:
                c.execute(f"ALTER TABLE {table} ADD COLUMN {col}")
            except Exception:  # noqa: BLE001  (already there)
                pass
    _migrate_cast_uniqueness(c)


# ----------------------------------------------------------------------------- shows and episodes
def slugify(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")[:60] or "show"


def _validate_name(name: str) -> str:
    if sm and hasattr(sm, "validate_cast_name"):
        return sm.validate_cast_name(name)
    clean = str(name or "").strip().lower()
    if not re.fullmatch(r"[a-z0-9_-]{1,40}", clean):
        raise ValueError("name: letters, digits, - or _ (1-40)")
    return clean


def create_from_plan(c, plan: dict, allow_raw_still: bool = True) -> tuple[int, int]:
    """plan = {show:{name, style, places, sound, cast:{name:{look, voice}}, ...}, episode:{...}, shots:[...]}."""
    show = plan.get("show") or {"name": plan.get("name", "Untitled show"), "style": plan.get("style", ""), "places": plan.get("places", {}),
                                "sound": plan.get("sound", {}), "cast": plan.get("cast", {})}
    slug = slugify(show.get("slug") or show["name"])
    row = c.execute("SELECT * FROM shows WHERE slug=?", (slug,)).fetchone()
    if row:
        show_id = row["id"]
        merged_places = {**json.loads(row["places"] or "{}"), **(show.get("places") or {})}
        merged_sound = {**json.loads(row["sound"] or "{}"), **(show.get("sound") or {})}
        c.execute("""UPDATE shows SET style=COALESCE(NULLIF(?,''),style), places=?, sound=?,
                     logline=COALESCE(NULLIF(?,''),logline), render_notes=COALESCE(NULLIF(?,''),render_notes),
                     palette=COALESCE(NULLIF(?,''),palette), camera_style=COALESCE(NULLIF(?,''),camera_style),
                     music_bible=COALESCE(NULLIF(?,''),music_bible), soundscape_base=COALESCE(NULLIF(?,''),soundscape_base),
                     avoid=COALESCE(NULLIF(?,''),avoid), style_seed=COALESCE(?,style_seed),
                     matte_color=COALESCE(NULLIF(?,''),matte_color) WHERE id=?""",
                  (show.get("style", ""), json.dumps(merged_places), json.dumps(merged_sound),
                   show.get("logline", ""), show.get("render_notes", ""), show.get("palette", ""),
                   show.get("camera_style", ""), show.get("music_bible", ""), show.get("soundscape_base", ""),
                   show.get("avoid", ""), show.get("style_seed"), show.get("matte_color", ""), show_id))
    else:
        show_id = c.execute("""INSERT INTO shows(slug,name,dir,style,places,sound,created_at,logline,render_notes,palette,
                               camera_style,music_bible,soundscape_base,avoid,style_seed,matte_color)
                               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                            (slug, show["name"], show.get("dir", ""), show.get("style", ""), json.dumps(show.get("places", {})),
                             json.dumps(show.get("sound", {})), now(), show.get("logline", ""), show.get("render_notes", ""),
                             show.get("palette", ""), show.get("camera_style", ""), show.get("music_bible", ""),
                             show.get("soundscape_base", ""), show.get("avoid", ""), show.get("style_seed"),
                             show.get("matte_color") or "0x101418")).lastrowid
    cast_ids: dict[str, int] = {}
    for raw_name, spec in (show.get("cast") or {}).items():
        name = _validate_name(raw_name)
        look = spec.get("look", "") if isinstance(spec, dict) else str(spec)
        voice = spec.get("voice", "") if isinstance(spec, dict) else ""
        r = c.execute("SELECT id FROM cast WHERE show_id=? AND name=?", (show_id, name)).fetchone()
        if not r:
            r = c.execute("SELECT id FROM cast WHERE show_id IS NULL AND name=?", (name,)).fetchone()
        if r:
            c.execute("UPDATE cast SET show_id=?, look=COALESCE(NULLIF(?,''),look), voice_desc=COALESCE(NULLIF(?,''),voice_desc) WHERE id=?",
                      (show_id, look, voice, r["id"]))
            cast_ids[name] = r["id"]
        else:
            cid = c.execute("INSERT INTO cast(name,created_at,seed,show_id,look,voice_desc) VALUES (?,?,?,?,?,?)",
                            (name, now(), 7, show_id, look, voice)).lastrowid
            cast_ids[name] = cid
    for mem in (show.get("continuity") or []):
        if isinstance(mem, dict) and str(mem.get("text") or "").strip():
            cname = str(mem.get("character") or "").strip().lower()
            c.execute("INSERT INTO continuity(show_id,kind,text,visual,cast_id,active,created_at) VALUES (?,?,?,?,?,1,?)",
                      (show_id, str(mem.get("kind") or "fact")[:30], str(mem["text"]).strip()[:500],
                       1 if mem.get("visual") else 0, cast_ids.get(cname), now()))
    ep = plan.get("episode") or {}
    name = ep.get("name") or plan.get("episode_name") or plan.get("name", "Episode")
    rough_steps = int(ep.get("rough_steps") or plan.get("rough_steps") or (4 if ep.get("turbo", plan.get("turbo", False)) else 20))
    ep_id = c.execute("INSERT INTO episodes(show_id,code,name,size,final_size,seed_base,turbo,retakes,status,created_at,updated_at,rough_steps,final_steps,continuity) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      (show_id, ep.get("code", ""), name, ep.get("size") or plan.get("size", "768x448"), ep.get("final_size") or plan.get("final_size", "1344x768"),
                       int(ep.get("seed_base") or plan.get("seed_base", 1000)), 1 if rough_steps == 4 else 0,
                       int(ep.get("retakes", plan.get("retakes", 1))), "planned", now(), now(), rough_steps, int(ep.get("final_steps") or plan.get("final_steps") or 20),
                       1 if ep.get("continuity", plan.get("continuity", True)) else 0)).lastrowid
    for i, s in enumerate(plan.get("shots", []), 1):
        secs = max(2, min(15, int(s.get("seconds") or round(float(s.get("dur") or 5)))))
        still_val = ""
        if s.get("still_item"):
            it = c.execute("SELECT store_path FROM items WHERE id=? AND kind='image'", (int(s["still_item"]),)).fetchone()
            if not it:
                raise ValueError(f"still_item {s['still_item']} is not an image in the library")
            still_val = it["store_path"]
        elif s.get("still"):
            if not allow_raw_still:
                raise ValueError("use still_item (library image id) instead of a raw filesystem still path")
            still_val = str(s["still"])
        c.execute("INSERT INTO shots(episode_id,no,place,action,props,cast,lines,seconds,still,shot_size,camera,scene_id,block_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (ep_id, int(s.get("no") or s.get("id") or i), s.get("place", s.get("bg", "")), s.get("action", ""), s.get("props", ""),
                   json.dumps([str(x).lower() for x in s.get("cast", [])]),
                   json.dumps([{"who": str(l.get("who", "")).lower(), "text": str(l.get("text", ""))} for l in s.get("lines", [])]),
                   int(secs), still_val, str(s.get("shot_size") or "")[:60], str(s.get("camera") or "")[:200],
                   str(s.get("scene_id") or "")[:60], str(s.get("block_id") or "")[:60]))
    c.commit()
    return show_id, ep_id


def load_episode(c, ep_id: int) -> dict | None:
    ep = c.execute("SELECT * FROM episodes WHERE id=?", (ep_id,)).fetchone()
    if not ep:
        return None
    show = c.execute("SELECT * FROM shows WHERE id=?", (ep["show_id"],)).fetchone()
    cast = {r["name"]: dict(r) for r in c.execute("SELECT * FROM cast WHERE show_id=? OR show_id IS NULL ORDER BY CASE WHEN show_id=? THEN 1 ELSE 0 END", (show["id"], show["id"]))}
    shots = [dict(r) for r in c.execute("SELECT * FROM shots WHERE episode_id=? ORDER BY no", (ep_id,))]
    for s in shots:
        s["cast"] = json.loads(s["cast"] or "[]"); s["lines"] = json.loads(s["lines"] or "[]")
        s["takes"] = [dict(t) for t in c.execute("SELECT * FROM takes WHERE shot_id=? ORDER BY id", (s["id"],))]
        for t in s["takes"]:
            t["qa"] = json.loads(t["qa"] or "{}")
    cont = [dict(r) for r in c.execute("SELECT * FROM continuity WHERE show_id=? AND active=1 ORDER BY id", (show["id"],))]
    e = dict(ep)
    e["rough_steps"] = int(e.get("rough_steps") or (4 if e.get("turbo") else 20))
    e["final_steps"] = int(e.get("final_steps") or 20)
    sh_d = dict(show)
    sh_d["places"] = json.loads(show["places"] or "{}")
    sh_d["sound"] = json.loads(show["sound"] or "{}")
    sh_d["plates"] = json.loads((show["plates"] if "plates" in show.keys() else None) or "{}")
    return {"episode": e, "show": sh_d, "cast": cast, "shots": shots, "continuity": cont}


MAX_FAILED_TAKES = 3   # 2026-11-19 (peer report fix 3): 1 take + 2 re-rolls, then fix the shot (text / still / cast sheet), not the seed


def needs_upstream(shot: dict, tier: str) -> bool:
    """True when this shot already has MAX_FAILED_TAKES rendered takes at this tier and none is good or circled.
    Infrastructure errors (empty path) do not count against the shot."""
    takes = [t for t in shot.get("takes", []) if t.get("tier") == tier and t.get("path")]
    if any(t.get("verdict") in ("good", "circled") for t in takes):
        return False
    return len(takes) >= MAX_FAILED_TAKES


def _qa(take: dict) -> dict:
    q = take.get("qa")       # load_episode parses it to a dict; a raw row still has the JSON text
    return json.loads(q) if isinstance(q, str) and q else (q if isinstance(q, dict) else {})


def chosen_take(shot: dict, tier: str | None = None) -> dict | None:
    """Circled, else good, else the newest take that is not no-good (Imagination Studio's rule)."""
    takes = [t for t in shot["takes"] if t.get("path") and (tier is None or t["tier"] == tier)]
    for t in takes:
        if t["verdict"] == "circled":
            return t
    good = [t for t in takes if t["verdict"] == "good"]
    if good:
        return good[-1]
    rest = [t for t in takes if t["verdict"] != "no_good"]
    return rest[-1] if rest else None


# ----------------------------------------------------------------------------- prompts
def _cast_name(look: str, fallback: str) -> str:
    return (look.split(",")[0].split(" (")[0].strip() or fallback).strip()


def _visual_continuity(ep: dict, shot: dict) -> list[str]:
    cast_ids = {ep["cast"][n]["id"] for n in shot.get("cast", []) if n in ep["cast"] and ep["cast"][n].get("id")}
    out = []
    for r in ep.get("continuity") or []:
        if not r.get("visual") or not r.get("active", 1):
            continue
        if not r.get("cast_id") or r["cast_id"] in cast_ids:
            out.append(str(r["text"]).strip().rstrip("."))
    return out


def _style_header(show: dict, style_override: str | None = None) -> str:
    bits = [
        (style_override or show.get("style") or "Cinematic live-action").strip().rstrip("."),
        (show.get("render_notes") or "").strip().rstrip("."),
        (f"Color palette: {show['palette'].strip().rstrip('.')}" if show.get("palette") else ""),
    ]
    return ". ".join(b for b in bits if b)


def _camera_phrase(show: dict, shot: dict) -> str:
    size = (shot.get("shot_size") or "").strip().rstrip(".")
    cam = (shot.get("camera") or show.get("camera_style") or "").strip().rstrip(".")
    if size and cam:
        return f"{size}, {cam}"
    return size or cam or "a medium shot"


def t2va_prompt(ep: dict, shot: dict) -> str:
    """Plain prompt (generic across live-action, animation, drama, and comedy)."""
    if shot.get("prompt_override"):
        return shot["prompt_override"]
    show, cast = ep["show"], ep["cast"]
    who = [cast[n]["look"] for n in shot["cast"] if n in cast and cast[n].get("look")]
    p = [_style_header(show) + ".", f"Setting: {show['places'].get(shot['place'], shot['place'])}."]
    if who:
        p.append("In the shot: " + "; ".join(x.rstrip(".") for x in who) + ".")
    vis = _visual_continuity(ep, shot)
    if vis:
        p.append("Continuity: " + "; ".join(vis) + ".")
    if shot.get("props"):
        p.append("Props: " + shot["props"].replace(",", ", ") + ".")
    p.append(shot["action"])
    for i, ln in enumerate(shot["lines"]):
        if ln["who"] == "all":
            p.append(f'{"Then e" if i else "E"}veryone in the frame speaks together: "{ln["text"]}"')
            continue
        ch = cast.get(ln["who"], {})
        name = _cast_name(ch.get("look", ""), ln["who"].capitalize())
        voice = ch.get("voice_desc") or "a clear natural voice"
        p.append(f'{"Then " if i else ""}{name} says in {voice}: "{ln["text"]}"')
    p.append("Mouth movements follow the speech. No other dialogue." if shot["lines"] else "Nobody speaks.")
    sound_parts = [show["sound"].get(shot["place"]), show.get("soundscape_base")]
    sound = "; ".join(x.strip().rstrip(".") for x in sound_parts if x and x.strip()) or "natural ambience"
    avoid = (show.get("avoid") or "No music, no on-screen text, no subtitles").strip().rstrip(".")
    p.append(f"Sound: {sound}. {avoid}.")
    return " ".join(p)


def official_prompt(ep: dict, shot: dict, first_frame: bool = False, style: str | None = None) -> str:
    """MiniMax's official T2VA / I2VA form with structured style bible, camera grammar, visual continuity, and <d>[English] tags."""
    if shot.get("prompt_override"):
        return shot["prompt_override"]
    show, cast = ep["show"], ep["cast"]
    style_txt = _style_header(show, style)
    place = show["places"].get(shot["place"], shot["place"]).rstrip(".")
    who = [n for n in shot["cast"] if cast.get(n, {}).get("look")]
    cam = _camera_phrase(show, shot)
    action = shot["action"].strip()
    shot_prefix = "" if action.startswith("[Shot ") else "[Shot 1] "
    desc = [f"{shot_prefix}{style_txt}, {cam} frames {place}."]
    if who:
        desc.append("In the frame: " + "; ".join(cast[n]["look"].rstrip(".") for n in who) + ".")
    vis = _visual_continuity(ep, shot)
    if vis:
        desc.append("Visual continuity: " + "; ".join(vis) + ".")
    if shot.get("props"):
        desc.append("Props: " + shot["props"].replace(",", ", ") + ".")
    desc.append(action.rstrip(".") + ".")
    speakers: dict[str, str] = {}
    for ln in shot["lines"]:
        if ln["who"] == "all":
            ids = []
            for n in who:
                speakers.setdefault(n, f"S{len(speakers) + 1}"); ids.append(speakers[n])
            desc.append(f"Everyone together ({','.join(ids) or 'S1'}) speaks in unison: <d>[English] {ln['text'].strip()}</d>")
            continue
        n = ln["who"]
        speakers.setdefault(n, f"S{len(speakers) + 1}")
        ch = cast.get(n, {})
        name = _cast_name(ch.get("look", ""), n.capitalize())
        voice = ch.get("voice_desc") or "a clear natural voice"
        desc.append(f"{name}, speaking in {voice} ({speakers[n]}), says: <d>[English] {ln['text'].strip()}</d> {name}'s mouth moves with the words.")
    if shot["lines"]:
        desc.append("Nobody else speaks.")
    else:
        desc.append("No one speaks and there is no voice-over; mouths stay closed.")
    avoid = (show.get("avoid") or "No on-screen text, captions or subtitles").strip().rstrip(".")
    desc.append(avoid + ".")
    head = "For the target video, at 0.00 seconds into the target video, <Picture 1> (from [Shot 1]) is fully referenced.\n\n" if first_frame else ""
    sound_parts = [show["sound"].get(shot["place"]), show.get("soundscape_base")]
    sound = ("; ".join(x.strip().rstrip(".") for x in sound_parts if x and x.strip()) or "Natural ambience") + ". No voices."
    music = (show.get("music_bible") or "N/A").strip()
    return head + "integrated_multimodal_description: " + " ".join(desc) + "\n\noverall_soundscape: " + sound + "\n\nnon_diegetic_music: " + music


def ref_prompt(ep: dict, shot: dict, ref_names: list[str]) -> str:
    """MiniMax's full-reference form: one <Picture 1> holding the shot's cast left to right. Honors prompt_override."""
    if shot.get("prompt_override"):
        return shot["prompt_override"]
    show, cast = ep["show"], ep["cast"]
    place = show["places"].get(shot["place"], shot["place"])
    subj = {}
    defs, ret = [], []
    has_place = "__place__" in ref_names
    people = [n for n in ref_names if n != "__place__"]
    for i, n in enumerate(people, 1):
        look = cast.get(n, {}).get("look", n)
        pos = {1: "the leftmost figure", 2: "the second figure from the left", 3: "the third figure from the left", 4: "the fourth figure from the left"}.get(i, f"figure {i}")
        pos = ("the only figure" if not has_place else "the figure on the left") if len(people) == 1 else pos
        subj[n] = f"<Subject {i}>"
        defs.append(f"<Subject {i}> is {_cast_name(look, n)}, {look.split(',', 1)[1].strip().rstrip('.') if ',' in look else look.rstrip('.')}, {pos} in <Picture 1>.")
        ret.append(f"<Subject {i}> (appears in [Shot 1]): fully_preserved - the identity, face, hair, build and clothing of {pos} in <Picture 1> are retained.")
    if has_place:
        k = len(people) + 1
        subj["__place__"] = f"<Subject {k}>"
        defs.append(f"<Subject {k}> is the setting, {place}, shown in the rightmost panel of <Picture 1>; its style, colors and layout set the look of the shot.")
        ret.append(f"<Subject {k}> (appears in [Shot 1]): fully_preserved - the setting's layout, colors and visual style from the rightmost panel of <Picture 1> are retained.")
    ref_names = people
    others = [cast[n]["look"] for n in shot["cast"] if n not in subj and cast.get(n, {}).get("look")]
    labels = " and ".join(subj[n] for n in ref_names) if len(ref_names) <= 2 else ", ".join(subj[n] for n in ref_names[:-1]) + f" and {subj[ref_names[-1]]}"
    cam = _camera_phrase(show, shot)
    vis = _visual_continuity(ep, shot)
    desc = [f"The target video is in {_style_header(show)}.",
            f"[Shot 1] {cam.capitalize()} establishes {place}" + (f", {subj['__place__']}" if has_place else "") + ". "
            + " ".join(f"{subj[n]}, {cast[n]['look'].rstrip('.')}, is in the frame." for n in ref_names)
            + (" Also present: " + "; ".join(x.rstrip('.') for x in others) + "." if others else "")
            + (" Visual continuity: " + "; ".join(vis) + "." if vis else "")
            + (" Props: " + shot["props"].replace(",", ", ") + "." if shot.get("props") else "")
            + " " + shot["action"].rstrip(".") + "."]
    speakers, sx = {}, 0
    for ln in shot["lines"]:
        if ln["who"] == "all":
            desc.append(f'Everyone speaks together in unison, <d>[English] {ln["text"]}</d>')
            continue
        if ln["who"] not in speakers:
            sx += 1; speakers[ln["who"]] = f"S{sx}"
        ch = cast.get(ln["who"], {})
        tag = f"{subj[ln['who']]} ({speakers[ln['who']]})" if ln["who"] in subj else f"{_cast_name(ch.get('look', ''), ln['who'].capitalize())} ({speakers[ln['who']]})"
        voice = ch.get("voice_desc") or "a clear natural voice"
        desc.append(f"{tag} says in {voice}, <d>[English] {ln['text']}</d> The mouth movements follow the speech.")
    desc.append("Nobody else speaks." if shot["lines"] else "Nobody speaks.")
    avoid = (show.get("avoid") or "No on-screen text or subtitles appear").strip().rstrip(".")
    desc.append(avoid + ".")
    sound_parts = [show["sound"].get(shot["place"]), show.get("soundscape_base")]
    sound = "; ".join(x.strip().rstrip(".") for x in sound_parts if x and x.strip()) or "Natural ambience."
    music = (show.get("music_bible") or "N/A").strip()
    return ("subject_definitions:\n" + "\n".join(defs) + "\n\nsummary:\n[reference generation] The target video shows " + (labels or "the scene")
            + f" in {place}. {shot['action'].rstrip('.')}." + "\n\nretention_analysis:\n" + "\n".join(ret)
            + "\n\ndetailed_description:\n" + " ".join(desc) + "\n\noverall_soundscape:\n" + sound
            + "\n\nnon_diegetic_music:\n" + music)


def compile_shot_prompt(ep: dict, shot: dict, mode: str = "t2va", ref_names: list[str] | None = None) -> tuple[str, dict]:
    """Compile prompt + Showrunner-style provenance dict showing what bible/cast/continuity inputs went in."""
    if mode == "ref" and ref_names:
        prompt = ref_prompt(ep, shot, ref_names)
    else:
        prompt = official_prompt(ep, shot, first_frame=mode.startswith("i2v"))
    parts = {
        "show": ep["show"]["name"],
        "style": _style_header(ep["show"]),
        "camera": _camera_phrase(ep["show"], shot),
        "place": ep["show"]["places"].get(shot["place"], shot["place"]),
        "cast": [n for n in shot.get("cast", []) if n in ep["cast"]],
        "visual_continuity": _visual_continuity(ep, shot),
        "override": bool(shot.get("prompt_override")),
    }
    return prompt, parts


def shot_reference(c, ep: dict, shot: dict) -> tuple[Path | None, list[str]]:
    """One reference picture for the shot: up to 3 on-screen cast members with a reference still left-to-right + optional place plate.
    When >2 panels are combined, tall full-body portraits are upper-body cropped so faces stay crisp inside Ref2VA."""
    from PIL import Image
    # Prioritize speaking cast first so faces that need lip-sync/identity lock never get dropped
    speakers = [ln.get("who", "") for ln in shot.get("lines", []) if isinstance(ln, dict)]
    ordered_cast = sorted(shot["cast"], key=lambda n: 0 if n in speakers else 1)
    names = [n for n in ordered_cast if ep["cast"].get(n, {}).get("ref_path") and Path(ep["cast"][n]["ref_path"]).exists()][:3]
    plate = ep["show"].get("plates", {}).get(shot["place"])
    plate = plate if plate and Path(plate).exists() else None
    if not names and not plate:
        return None, []
    out_dir = sm.CAST_DIR / "refs"; out_dir.mkdir(parents=True, exist_ok=True)
    parts = [ep["cast"][n]["ref_path"] for n in names] + ([plate] if plate else [])
    key = "+".join(names) + ("+place" if plate else "") + f"-n{len(parts)}-" + "-".join(str(int(Path(x).stat().st_mtime)) for x in parts)
    out = out_dir / (re.sub(r"[^a-z0-9+-]", "", key)[:120] + ".png")
    if out.exists():
        return out, names + (["__place__"] if plate else [])
    ims = []
    H = 832
    for idx, x in enumerate(parts):
        im = Image.open(x).convert("RGB")
        is_char = idx < len(names)
        # Upper-body crop tall portraits on multi-panel sheets to keep face resolution high
        if is_char and len(parts) >= 3 and im.height > im.width * 1.25:
            im = im.crop((0, 0, im.width, int(im.width * 1.15)))
        ims.append(im.resize((max(1, round(im.width * H / im.height)), H), Image.Resampling.LANCZOS))
    gap = 24
    W = sum(im.width for im in ims) + gap * (len(ims) + 1)
    sheet = Image.new("RGB", (W, H + 2 * gap), (236, 236, 232))
    x = gap
    for im in ims:
        sheet.paste(im, (x, gap)); x += im.width + gap
    sheet.save(out)
    return out, names + (["__place__"] if plate else [])


# ----------------------------------------------------------------------------- H3
def sh(cmd: list[str], timeout: int = 3600, env: dict | None = None) -> subprocess.CompletedProcess:
    e = dict(os.environ)
    for k in ("H3_API_BASE", "H3_TURBO", "H3_LORA_REQ", "H3_LORA_FILE", "H3_TG_TARGET"):
        e.pop(k, None)
    e.update(env or {})
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=e)


@contextlib.contextmanager
def h3_lane_lock(wait_s: int = 7200):
    """Host-wide H3 GPU lock shared with h3-video-gen.sh, h3-image2video.sh, h3-first-last.sh, and mv_h3.py."""
    H3_LANE_LOCK.parent.mkdir(parents=True, exist_ok=True)
    f = H3_LANE_LOCK.open("a+")
    deadline = time.time() + wait_s
    try:
        while True:
            try:
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.time() >= deadline:
                    raise RuntimeError(f"H3 lane lock {H3_LANE_LOCK} busy for {wait_s} s")
                time.sleep(2.0)
        yield
    finally:
        try:
            fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        finally:
            f.close()


def h3_base() -> str:
    try:
        return subprocess.run(["bash", str(H3_ENDPOINT)], capture_output=True, text=True, timeout=20).stdout.strip() or "http://127.0.0.1:8810"
    except Exception:  # noqa: BLE001
        return "http://127.0.0.1:8810"


def h3_model() -> str:
    try:
        with urllib.request.urlopen(h3_base() + "/v1/models", timeout=5) as r:
            return (json.load(r).get("data") or [{}])[0].get("id", "")
    except Exception:  # noqa: BLE001
        return ""


def h3_mode() -> str:
    m = h3_model()
    return "ref2va" if "Ref2VA" in m else "fl2va" if "FL2VA" in m else ("" if not m else "unknown")


def h3_other_users() -> str:
    """Other sessions' render batches, MV Studio queue worker, or TP4/TP1 cluster occupants on Pair B."""
    owners: list[str] = []
    try:
        out = subprocess.run(["systemctl", "--user", "list-units", "--state=running", "--no-pager", "--plain", "--no-legend"], capture_output=True, text=True, timeout=15).stdout
        for ln in out.splitlines():
            if not ln.strip():
                continue
            unit = ln.split()[0]
            if re.search(r"(h3-batch|studio-h3|h3-render|h3-job|mv-queue-pairB)", unit) and "maximus-h3-tunnel" not in unit:
                owners.append(unit)
    except Exception:  # noqa: BLE001
        pass
    try:
        if PAIRB_MODE.exists():
            st = json.loads(subprocess.run(["bash", str(PAIRB_MODE), "status"], capture_output=True, text=True, timeout=15).stdout or "{}")
            if st.get("mode") in ("tp4", "tp1", "glm", "ds41"):
                owners.append(f"pairB:{st['mode']}")
            elif st.get("worker_pid"):
                owners.append("mv-queue-pairB")
    except Exception:  # noqa: BLE001
        pass
    return ", ".join(dict.fromkeys(owners))


def ensure_mode(mode: str, cb=None) -> None:
    """Switch the maximus pair to FL2VA (text + first frame) or Ref2VA (reference picture). ~6-12 min; chat is untouched."""
    if h3_mode() == mode:
        return
    busy = h3_other_users()
    if busy:
        raise RuntimeError(f"Pair B / H3 is owned by {busy}; not switching the engine to {mode} under them")
    if not h3_model():  # down: never start the engine from here — house-switch.py / owner handles fleet mode switches
        raise RuntimeError("H3 is down; queue waits for Pair B (house-switch.py split or pairb-mode.sh video)")
    log(f"switching H3 to {mode} (was {h3_mode() or 'down'})")
    r = subprocess.run(["bash", str(H3_MODE), mode], capture_output=True, text=True, timeout=1500)
    if h3_mode() != mode:
        raise RuntimeError(f"H3 did not come up in {mode}: {(r.stdout + r.stderr)[-400:]}")
    log(f"H3 is in {mode}")


def h3_has_lora_mount() -> bool:
    """An engine started without LORA_HOST_DIR has no /lora and dies on any LoRA request (2026-11-03 22:08, 2026-11-04 09:27)."""
    try:
        out = subprocess.run(["ssh", "-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "spark3", "docker inspect minimax-h3-2x-api --format '{{json .Mounts}}'"], capture_output=True, text=True, timeout=20).stdout
        return '"Destination":"/lora"' in out
    except Exception:  # noqa: BLE001
        return False


def h3_queue_empty() -> bool:
    """True when no other H3-lane job is waiting (then a job may hand the pair back to FL2VA, the house default)."""
    with contextlib.closing(sm.db()) as c:
        return c.execute("SELECT count(*) FROM jobs WHERE status='queued' AND lane='h3' AND (run_at IS NULL OR run_at<=?)", (now(),)).fetchone()[0] == 0


def _sidecar(path: Path, **meta) -> None:
    (path.parent / (path.name + ".json")).write_text(json.dumps({"tool": "spark-media episodes", **meta}, indent=1, ensure_ascii=False))


def steps_env(steps: int) -> dict:
    if steps <= 4:
        return {"H3_TURBO": "1"}
    if steps <= 8 and (TURBO8_PEFT / "adapter_config.json").exists():
        return {"H3_TURBO": "1", "H3_TURBO_PEFT_DIR": str(TURBO8_PEFT), "H3_TURBO_STEPS": "8"}
    return {"H3_TURBO": "0", "H3_STEPS": str(max(8, steps))}


def render_t2va(prompt: str, secs: int, seed: int, w: int, h: int, turbo, out_dir: Path) -> tuple[Path, float]:
    steps = (4 if turbo is True else 20 if turbo is False else int(turbo))
    env = {"H3_WIDTH": str(w), "H3_HEIGHT": str(h), "H3_DURATION": str(secs), "H3_SEED": str(seed), "H3_OUT_DIR": str(out_dir), "H3_DELIVER": "0", "H3_INGEST": "0", **steps_env(steps)}
    t0 = time.time()
    r = sh(["bash", str(H3_GEN), prompt], env=env)
    m = re.search(r"^OK .*?→ (.+\.mp4)\s*$", r.stdout, re.M) or re.search(r"^MEDIA:(.+\.mp4)\s*$", r.stdout, re.M)
    if not m:
        raise RuntimeError(f"h3-video-gen rc={r.returncode}: {(r.stdout + r.stderr)[-500:]}")
    return Path(m.group(1).strip()), round(time.time() - t0, 1)


def render_i2v(image: Path, prompt: str, secs: int, seed: int, w: int, h: int, out_dir: Path, trim_head: int = 1, steps: int | None = None) -> tuple[Path, float]:
    out_dir.mkdir(parents=True, exist_ok=True)
    before = set(out_dir.glob("h3i2v-*.mp4"))
    env = {"H3_WIDTH": str(w), "H3_HEIGHT": str(h), "H3_DURATION": str(secs), "H3_SEED": str(seed), "H3_OUT_DIR": str(out_dir),
           "H3_TRIM_HEAD": str(trim_head), "H3_INGEST": "0"}
    if steps is not None:
        env.update(steps_env(int(steps)))
    t0 = time.time()
    r = sh(["bash", str(H3_I2V), str(image), prompt], env=env)
    m = re.search(r"^MEDIA:(.+\.mp4)\s*$", r.stdout, re.M) or re.search(r"^OK .*?→ (.+\.mp4)\s*$", r.stdout, re.M)
    if r.returncode == 0 and m and Path(m.group(1).strip()).is_file():
        return Path(m.group(1).strip()), round(time.time() - t0, 1)
    new = [p for p in out_dir.glob("h3i2v-*.mp4") if p not in before]
    if r.returncode != 0 or not new:
        raise RuntimeError(f"h3-image2video rc={r.returncode}: {(r.stdout + r.stderr)[-500:]}")
    return max(new, key=lambda p: p.stat().st_mtime), round(time.time() - t0, 1)


def ref_audio_default() -> Path:
    """4 s quiet brown noise under the cast dir: fallback audio reference when no character voice WAV exists."""
    return sm.CAST_DIR / "ref-audio-roomtone.wav"


def character_voice_wav(shot: dict) -> Path | None:
    """Return a real reference voice WAV for the primary speaker in this shot (Drama 3 / cloned /voice), if present."""
    if not sm:
        return None
    for ln in shot.get("lines") or []:
        who = str(ln.get("who") or "").strip().lower()
        if not who or who == "all" or not re.fullmatch(r"[a-z0-9_-]{1,40}", who):
            continue
        direct = sm.CAST_DIR / f"{who}-ref.wav"
        if direct.is_file() and direct.stat().st_size > 4000:
            return direct
        vdir = sm.LIB / "voices" / who
        if vdir.is_dir():
            wavs = sorted([p for p in vdir.glob(f"{who}-*.wav") if "-test-" not in p.name and p.stat().st_size > 4000], key=lambda p: p.stat().st_mtime, reverse=True)
            if wavs:
                return wavs[0]
    return None


def ref_audio_field(audio: Path | None = None) -> str:
    """The `audio_reference` form field (JSON with a data URL). Every image Ref2VA post carries an audio reference."""
    audio = Path(audio) if audio else ref_audio_default()
    if audio == ref_audio_default() and not audio.exists():
        audio.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["ffmpeg", "-y", "-v", "error", "-f", "lavfi", "-i", "anoisesrc=color=brown:amplitude=0.03:duration=4:sample_rate=48000", "-ac", "1", str(audio)], check=True, timeout=60)
    if not audio.exists():
        raise RuntimeError(f"Ref2VA audio reference missing: {audio}")
    b64 = base64.b64encode(audio.read_bytes()).decode()
    ext = audio.suffix.lower()
    mime = "audio/wav" if ext == ".wav" else "audio/mp4" if ext == ".m4a" else "audio/mpeg"
    return json.dumps({"audio_url": f"data:{mime};base64,{b64}"})


def render_ref(image: Path, prompt: str, secs: int, seed: int, w: int, h: int, turbo, out_dir: Path, name: str = "ref", audio: Path | None = None) -> tuple[Path, float]:
    """Ref2VA with one reference picture + real character voice WAV (or room-tone fallback), serialized on /tmp/h3-lane.lock."""
    out_dir.mkdir(parents=True, exist_ok=True)
    base = h3_base()
    audio_field = ref_audio_field(audio)
    req_steps = 4 if turbo is True else 20 if turbo is False else int(turbo or 20)
    use_turbo = bool(req_steps <= 4 and (REF_TURBO_PEFT / "adapter_config.json").exists() and (REF_TURBO_PEFT / "adapter_model.safetensors").exists() and h3_has_lora_mount())
    steps, flow = (4, 6) if use_turbo else (max(8, req_steps), 12)
    img_ext = image.suffix.lower()
    img_mime = "image/jpeg" if img_ext in (".jpg", ".jpeg") else "image/webp" if img_ext == ".webp" else "image/png"
    out = out_dir / f"h3ref-{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}-{re.sub(r'[^A-Za-z0-9._-]+', '_', name)[:40]}-{seed}.mp4"
    tmp = out.with_name(out.name + ".partial")
    pf = out_dir / (out.name + ".prompt.txt")
    af = out_dir / (out.name + ".audio_reference.json")
    pf.write_text(prompt)
    af.write_text(audio_field)
    args = ["curl", "-sS", "-w", "%{http_code}", "-o", str(tmp), "-X", "POST", f"{base}/v1/videos/sync", "-F", f"prompt=<{pf}",
            "-F", f"input_reference=@{image};type={img_mime};filename=reference{img_ext or '.png'}", "-F", f"width={w}", "-F", f"height={h}", "-F", "fps=24",
            "-F", f"num_inference_steps={steps}", "-F", f"flow_shift={flow}", "-F", f"seed={seed}",
            "-F", f"audio_reference=<{af}",
            "-F", "extra_params=" + json.dumps({"task": "ref2va", "duration": secs, "audio_flow_shift": 3.0})]
    if use_turbo:
        args += ["-F", "lora=" + json.dumps({"name": "h3-ref2v-turbo-v1.0-peft", "path": f"/lora/{REF_TURBO_PEFT.name}", "scale": 1.0})]
    try:
        with h3_lane_lock():
            t0 = time.time()
            r = subprocess.run(args, capture_output=True, text=True, timeout=3600)
            el = round(time.time() - t0, 1)
    finally:
        pf.unlink(missing_ok=True); af.unlink(missing_ok=True)
    if r.stdout.strip()[-3:] != "200":
        err = tmp.read_text(errors="replace")[:400] if tmp.exists() else r.stderr[-400:]
        tmp.unlink(missing_ok=True)
        raise RuntimeError(f"ref2va HTTP {r.stdout.strip()[-3:]}: {err}")
    if "video" not in subprocess.run(["ffprobe", "-v", "error", "-show_entries", "stream=codec_type", "-of", "csv=p=0", str(tmp)], capture_output=True, text=True).stdout:
        tmp.unlink(missing_ok=True)
        raise RuntimeError("ref2va reply is not a video")
    tmp.rename(out)
    _sidecar(out, prompt=prompt, width=w, height=h, duration=secs, fps=24, steps=steps, flow_shift=flow, seed=seed, elapsed_s=el,
             tier="draft" if use_turbo else "full", turbo=use_turbo, task="ref2va", reference=str(image), audio_reference=str(audio or ref_audio_default()), model="minimax-h3-ref2va")
    return out, el


# ----------------------------------------------------------------------------- QA gate
def words(s: str) -> list[str]:
    return re.findall(r"[a-z0-9']+", s.lower().replace("’", "'"))


def _get_whisper():
    """Unified faster-whisper singleton ('small', CPU int8) shared by QA and finish captions."""
    global _whisper
    with _whisper_lock:
        if _whisper is None:
            from faster_whisper import WhisperModel
            _whisper = WhisperModel("small", device="cpu", compute_type="int8", cpu_threads=3)
        return _whisper


def detect_vision_model(timeout: float = 5.0) -> str:
    """Auto-detect the live served chat/vision model on :8888/v1/models (works across DS4.1 TP4 and GLM SPLIT)."""
    cfg_m = (sm.load_config().get("vision_model") or "").strip() if sm else ""
    if cfg_m:
        return cfg_m
    if VISION_MODEL:
        return VISION_MODEL
    try:
        with urllib.request.urlopen(VISION_BASE + "/models", timeout=timeout) as r:
            data = json.load(r).get("data") or []
            if data and data[0].get("id"):
                return str(data[0]["id"])
    except Exception:  # noqa: BLE001
        pass
    return ""


def probe(path: Path) -> dict:
    r = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "stream=codec_type:format=duration", "-of", "json", str(path)], capture_output=True, text=True)
    j = json.loads(r.stdout or "{}")
    kinds = [st.get("codec_type") for st in j.get("streams", [])]
    vol = subprocess.run(["ffmpeg", "-v", "info", "-i", str(path), "-af", "volumedetect", "-vn", "-f", "null", "-"], capture_output=True, text=True).stderr
    mv = re.search(r"mean_volume: (-?[\d.]+) dB", vol)
    return {"duration": round(float(j.get("format", {}).get("duration") or 0), 2), "video": "video" in kinds, "audio": "audio" in kinds,
            "mean_db": float(mv.group(1)) if mv else -99.0}


def motion_score(path: Path, duration: float) -> float:
    """Max mean absolute difference across 3 frames (first lit frame, 50%, 85%; 0 = frozen picture)."""
    try:
        from PIL import Image, ImageChops, ImageStat
        t0 = min(max(0.0, story_bible.first_lit_frame(path)), max(0.0, duration * 0.25))
        times = [t0, duration * 0.5, duration * 0.85]
        with tempfile.TemporaryDirectory() as td:
            fr = []
            for idx, ts in enumerate(times):
                p = Path(td) / f"{idx}.png"
                subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", f"{ts:.2f}", "-i", str(path), "-frames:v", "1", "-vf", "scale=160:-1", str(p)], capture_output=True, timeout=60)
                if p.exists():
                    fr.append(Image.open(p).convert("L"))
            if len(fr) < 2:
                return -1.0
            diffs = [ImageStat.Stat(ImageChops.difference(fr[i], fr[i + 1])).mean[0] for i in range(len(fr) - 1)]
            diffs.append(ImageStat.Stat(ImageChops.difference(fr[0], fr[-1])).mean[0])
            return round(max(diffs), 2)
    except Exception:  # noqa: BLE001
        return -1.0


def transcribe(path: Path, detect: bool = True) -> tuple[str, str, float]:
    """whisper small, CPU int8, language auto-detected: (text, language, probability)."""
    m = _get_whisper()
    with _whisper_lock:
        segs, info = m.transcribe(str(path), language=None if detect else "en", beam_size=2, vad_filter=True)
        return " ".join(x.text.strip() for x in segs).strip(), info.language, round(float(info.language_probability), 2)


def vision_judge(frames: list[Path] | Path, sheet: Path, action: str = "") -> dict:
    """Local vision model scores take frame(s) against the reference sheet: characters, style, and action (0-1 each).
    Returns error on VLM failure so QA fails closed ('needs review') instead of silent pass."""
    flist = [frames] if isinstance(frames, Path) else list(frames)
    act_clause = f" Expected action/props: {action[:200]}." if action else ""
    q = ("Image 1 is a reference sheet (characters left to right, and optional setting in the rightmost panel). The remaining image(s) are frames from a new shot."
         + act_clause + " Reply with JSON only: {\"same_characters\": 0-1, \"same_style\": 0-1, \"matches_action\": 0-1, \"notes\": \"<15 words\"}.")
    try:
        txt = vision_describe([sheet, *flist], q, max_tokens=140)
        m = re.search(r"\{.*\}", txt, re.S)
        if not m:
            return {"same_characters": -1, "same_style": -1, "matches_action": -1, "error": "non-JSON reply", "notes": txt[:120]}
        j = json.loads(m.group(0))
        return {"same_characters": float(j.get("same_characters", -1)), "same_style": float(j.get("same_style", -1)),
                "matches_action": float(j.get("matches_action", 1.0)), "notes": str(j.get("notes", ""))[:120]}
    except Exception as e:  # noqa: BLE001
        return {"same_characters": -1, "same_style": -1, "matches_action": -1, "error": repr(e)[:120], "notes": f"judge failed: {e!r}"[:120]}


def qa_take(path: Path, shot: dict, ref_sheet: Path | None = None) -> dict:
    q = probe(path)
    q["motion"] = motion_score(path, q["duration"]) if q["video"] else -1
    reasons = []
    if not q["video"]:
        reasons.append("no video stream")
    if not q["audio"]:
        reasons.append("no audio stream")
    if q["duration"] < max(1.0, shot["seconds"] - 1.5):
        reasons.append(f"short: {q['duration']} s for a {shot['seconds']} s shot")
    if q["audio"] and q["mean_db"] < -50:
        reasons.append("silent")
    if 0 <= q["motion"] < 1.0:
        reasons.append("frozen picture")
    q["score"] = 1.0
    if q["video"] and q["audio"]:
        try:
            heard, lang, lp = transcribe(path)
            q["heard"], q["lang"], q["lang_p"] = heard, lang, lp
            got_words = words(heard)
            n_words = len(got_words)
            if shot["lines"]:
                want = [w for ln in shot["lines"] for w in words(ln["text"])]
                got_set = set(got_words)
                recall = sum(1 for w in want if w in got_set) / max(1, len(want))
                seq_ratio = difflib.SequenceMatcher(None, want, got_words).ratio() if want else 1.0
                q["score"] = round(min(recall, seq_ratio) if len(want) >= 4 else recall, 2)
                q["seq_score"] = round(seq_ratio, 2)
                if lang != "en" and n_words > 2:
                    reasons.append(f"speech not English ({lang} {lp})")
                if q["score"] < LINE_MATCH_MIN:
                    reasons.append(f"line match {q['score']} (seq {q['seq_score']})")
                if want and n_words > max(len(want) * 1.8 + 4, 10):
                    reasons.append(f"extra chatter ({n_words} words for {len(want)} scripted)")
            elif n_words > MAX_STRAY_WORDS:
                reasons.append(f"invented speech ({n_words} words)")
        except Exception as e:  # noqa: BLE001
            q["stt_error"] = repr(e)[:160]
            reasons.append("STT unavailable (needs review)")
    if ref_sheet and q["video"]:
        with tempfile.TemporaryDirectory() as td:
            t_lit = min(max(0.0, story_bible.first_lit_frame(path)), max(0.0, q["duration"] * 0.3))
            frs = []
            for idx, ts in enumerate((t_lit, q["duration"] * 0.55)):
                fr = Path(td) / f"f{idx}.jpg"
                subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", f"{ts:.2f}", "-i", str(path), "-frames:v", "1", "-vf", "scale=640:-2", "-q:v", "4", str(fr)], capture_output=True, timeout=60)
                if fr.exists():
                    frs.append(fr)
            if frs:
                j = vision_judge(frs, Path(ref_sheet), action=shot.get("action", ""))
                q["judge"] = j
                if j.get("error"):
                    reasons.append("vision judge unavailable (needs review)")
                else:
                    if 0 <= j["same_characters"] < JUDGE_MIN:
                        reasons.append(f"not the same characters ({j['same_characters']:.2f})")
                    if 0 <= j["same_style"] < JUDGE_MIN:
                        reasons.append(f"not the same style ({j['same_style']:.2f})")
                    if 0 <= j.get("matches_action", 1.0) < JUDGE_MIN:
                        reasons.append(f"wrong action/props ({j['matches_action']:.2f})")
    q["reasons"] = reasons
    q["ok"] = not reasons
    return q


# ----------------------------------------------------------------------------- takes
def take_dir(ep: dict, tier: str) -> Path:
    d = sm.LIB / "productions" / ep["show"]["slug"] / (ep["episode"]["code"] or f"ep{ep['episode']['id']}") / tier
    d.mkdir(parents=True, exist_ok=True)
    return d


def add_take(c, shot: dict, tier: str, seed: int | None, path: Path | None, prompt: str, mode: str, elapsed: float, qa: dict, ep: dict) -> int:
    item = None
    if path and path.exists():
        item = sm.ingest_file(c, path, project=ep["show"]["slug"], tier=tier, caption=f"{ep['episode']['code'] or ep['episode']['name']} shot {shot['no']}: {shot['action'][:80]}",
                              prompt=prompt, extra={"episode_id": ep["episode"]["id"], "shot_id": shot["id"], "shot_no": shot["no"], "seed": seed, "mode": mode, "qa": qa})
    verdict = "" if not path else ("good" if qa.get("ok") else "no_good")
    tid = c.execute("INSERT INTO takes(shot_id,tier,seed,item_id,path,prompt,mode,elapsed,qa,verdict,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (shot["id"], tier, seed, item, str(path) if path else "", prompt, mode, elapsed, json.dumps(qa), verdict, now())).lastrowid
    c.commit()
    return tid


def still_clip(img: str, secs: int, w: int, h: int, out: Path, matte_color: str = "0x101418") -> None:
    col = matte_color if re.fullmatch(r"0x[0-9A-Fa-f]{6}", str(matte_color or "")) else "0x101418"
    vf = f"scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2:color={col},fps=24,format=yuv420p,setsar=1"
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-loop", "1", "-i", img, "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo", "-t", str(secs), "-vf", vf,
                    "-c:v", "libx264", "-crf", "18", "-c:a", "aac", "-shortest", str(out)], check=True)


def render_shot(c, ep: dict, shot: dict, tier: str, mode: str, seed: int, prompt: str | None = None, cb=None) -> dict:
    """One take: t2va (text), ref (reference picture + character voice WAV, Ref2VA) or i2v/i2v-last."""
    size = ep["episode"]["size"] if tier == "rough" else ep["episode"]["final_size"]
    w, h = (int(x) for x in size.split("x"))
    steps = int(ep["episode"]["rough_steps"] if tier == "rough" else ep["episode"]["final_steps"])
    out_dir = take_dir(ep, tier)
    if shot.get("still"):
        out = out_dir / f"{shot['no']:03d}-still.mp4"
        still_clip(shot["still"], shot["seconds"], w, h, out, matte_color=ep["show"].get("matte_color") or "0x101418")
        q = probe(out); q["ok"] = True; q["score"] = 1.0; q["reasons"] = []
        return {"take": add_take(c, shot, tier, None, out, "(still) " + shot["still"], "still", 0, q, ep), "qa": q, "path": str(out)}
    ref_img, ref_names = (shot_reference(c, ep, shot) if mode == "ref" else (None, []))
    if mode == "ref" and not ref_img:
        mode = "t2va"
    if mode == "ref":
        prompt = prompt or ref_prompt(ep, shot, ref_names)
        ensure_mode("ref2va", cb)
        voice_wav = character_voice_wav(shot)
        path, el = render_ref(ref_img, prompt, shot["seconds"], seed, w, h, steps, out_dir, name=f"{shot['no']:03d}", audio=voice_wav)
    elif mode.startswith("i2v:") or mode.startswith("i2v-last:"):
        prompt = prompt or official_prompt(ep, shot, first_frame=True)
        ensure_mode("fl2va", cb)
        src = Path(mode.split(":", 1)[1])
        frame = (last_frame(src, out_dir / f"{shot['no']:03d}-prev-last.png") if mode.startswith("i2v-last:") else first_frame(src, out_dir / f"{shot['no']:03d}-first.png", w, h))
        path, el = render_i2v(frame, prompt, shot["seconds"], seed, w, h, out_dir, steps=steps)
    else:
        prompt = prompt or official_prompt(ep, shot)
        ensure_mode("fl2va", cb)
        path, el = render_t2va(prompt, shot["seconds"], seed, w, h, steps, out_dir)
    sheet = ref_img if mode == "ref" else (shot_reference(c, ep, shot)[0] if ep["show"].get("plates") or any(ep["cast"].get(n, {}).get("ref_path") for n in shot["cast"]) else None)
    q = qa_take(path, shot, sheet)
    if not shot["lines"] and q["reasons"] and all(r.startswith("invented speech") for r in q["reasons"]):
        try:
            path = quiet_variant(path, shot, ep)
            q2 = qa_take(path, shot, None)
            q.update({k: q2[k] for k in ("heard", "lang", "lang_p", "mean_db") if k in q2})
            q["reasons"] = [r for r in q2["reasons"] if not r.startswith("invented speech")]
            q["ok"] = not q["reasons"]; q["voice_muted"] = True
        except Exception as e:  # noqa: BLE001
            q["reasons"].append(f"quiet variant failed: {e!r}"[:120])
    tid = add_take(c, shot, tier, seed, path, prompt, mode.split(":")[0], el, q, ep)
    log(f"ep{ep['episode']['id']} shot {shot['no']} {tier}/{mode.split(':')[0]} seed {seed}: {shot['seconds']} s in {el} s · {'OK' if q['ok'] else 'FAIL ' + ', '.join(q['reasons'])}"
        + (f" · heard: {q.get('heard', '')[:70]}" if shot["lines"] else ""))
    return {"take": tid, "qa": q, "path": str(path)}


def ambience_bank(ep: dict, place: str) -> Path | None:
    """A take at this place whose sound carried no words (QA heard ≤ 2) — its audio is reusable ambience."""
    for s in ep["shots"]:
        if s["place"] != place:
            continue
        for t in s["takes"]:
            q = t.get("qa") or {}
            if t.get("path") and Path(t["path"]).exists() and q.get("audio") and len(words(q.get("heard", ""))) <= 2 and not q.get("voice_muted"):
                return Path(t["path"])
    return None


def quiet_variant(src: Path, shot: dict, ep: dict) -> Path:
    """Same picture, no invented voice: the audio becomes an ambience bed from the bank (looped to length, -6 dB) or, failing that,
    the take's own sound low-passed at 500 Hz and -12 dB (a murmur, not words)."""
    out = src.with_name(src.stem + "-quiet.mp4")
    dur = probe(src)["duration"]
    bank = ambience_bank(ep, shot["place"])
    if bank and bank != src:
        cmd = ["ffmpeg", "-v", "error", "-y", "-i", str(src), "-stream_loop", "-1", "-i", str(bank), "-map", "0:v", "-map", "1:a",
               "-af", f"atrim=0:{dur:.3f},asetpts=PTS-STARTPTS,volume=-6dB,afade=t=in:st=0:d=0.3,afade=t=out:st={max(0, dur - 0.3):.3f}:d=0.3",
               "-c:v", "copy", "-c:a", "aac", "-b:a", "160k", "-t", f"{dur:.3f}", "-movflags", "+faststart", str(out)]
        note = f"ambience from {bank.name}"
    else:
        cmd = ["ffmpeg", "-v", "error", "-y", "-i", str(src), "-af", "lowpass=f=500,volume=-12dB", "-c:v", "copy", "-c:a", "aac", "-b:a", "160k", "-movflags", "+faststart", str(out)]
        note = "own sound low-passed (no ambience bank yet)"
    subprocess.run(cmd, check=True, timeout=600)
    side = src.with_name(src.name + ".json")
    meta = json.loads(side.read_text()) if side.exists() else {}
    meta.update({"voice_muted": True, "quiet_note": note, "source": str(src)})
    out.with_name(out.name + ".json").write_text(json.dumps(meta, indent=1, ensure_ascii=False))
    return out


def first_frame(src: Path, out: Path, w: int, h: int) -> Path:
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", str(src), "-frames:v", "1", "-vf", f"scale={w}:{h}:flags=lanczos", str(out)], check=True, timeout=120)
    return out


def last_frame(src: Path, out: Path) -> Path:
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-sseof", "-1", "-i", str(src), "-map", "0:v:0", "-update", "1", str(out)], check=True, timeout=120)
    if not out.exists() or out.stat().st_size == 0:
        raise RuntimeError("could not read the last frame")
    return out


# ----------------------------------------------------------------------------- assembling
def _concat_line(p: Path) -> str:
    return "file '" + str(p).replace("'", "'\\''") + "'\n"


def _measure_lufs(path: Path) -> float | None:
    try:
        out = subprocess.run(["ffmpeg", "-nostdin", "-v", "info", "-i", str(path), "-vn", "-af", "ebur128=framelog=quiet", "-f", "null", "-"],
                             capture_output=True, text=True, timeout=120).stderr
        m = re.findall(r"I:\s+(-?[0-9.]+) LUFS", out)
        if m and float(m[-1]) > -70:
            return float(m[-1])
    except Exception:  # noqa: BLE001
        pass
    return None


def _audio_check(path: Path) -> dict:
    """Post-mix verification inspired by audio-pass.sh: integrated LUFS, true peak, and >50ms dropout count."""
    res: dict = {"lufs": None, "true_peak_db": None, "dropouts": 0}
    try:
        eb = subprocess.run(["ffmpeg", "-nostdin", "-v", "info", "-i", str(path), "-vn", "-af", "ebur128=peak=true:framelog=quiet", "-f", "null", "-"],
                            capture_output=True, text=True, timeout=180).stderr
        lm = re.findall(r"I:\s+(-?[0-9.]+) LUFS", eb)
        pm = re.findall(r"Peak:\s+(-?[0-9.]+) dBFS", eb)
        if lm:
            res["lufs"] = float(lm[-1])
        if pm:
            res["true_peak_db"] = float(pm[-1])
        sd = subprocess.run(["ffmpeg", "-nostdin", "-v", "info", "-i", str(path), "-vn", "-af", "silencedetect=n=-50dB:d=0.05", "-f", "null", "-"],
                            capture_output=True, text=True, timeout=120).stderr
        res["dropouts"] = len(re.findall(r"silence_start:", sd))
    except Exception as e:  # noqa: BLE001
        res["error"] = repr(e)[:120]
    return res


def normalise(src: Path, w: int, h: int, out: Path, drop_first_frame: bool = False, gain_db: float = 0.0) -> float:
    vf = (("select=gte(n\\,1),setpts=PTS-STARTPTS," if drop_first_frame else "")
          + f"scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2,fps=24,format=yuv420p,setsar=1")
    src_has_audio = probe(src)["audio"]
    cmd = ["ffmpeg", "-v", "error", "-y", "-i", str(src)]
    if not src_has_audio:
        cmd += ["-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo", "-shortest"]
    gain_f = f",volume={gain_db:.2f}dB" if (src_has_audio and abs(gain_db) >= 0.1) else ""
    af = ("atrim=start=" + f"{1/24:.5f}," if drop_first_frame and src_has_audio else "") + f"asetpts=PTS-STARTPTS,aresample=48000{gain_f}"
    cmd += ["-vf", vf, "-af", af, "-ac", "2", "-c:v", "libx264", "-preset", "veryfast", "-crf", "18", "-c:a", "aac", "-b:a", "160k", "-ar", "48000", "-f", "mpegts", str(out)]
    subprocess.run(cmd, check=True, timeout=1800)
    return probe(out)["duration"]


def assemble(c, ep: dict, tier: str, cb=None, xfade: float = 0.15, hard_cut: bool = False) -> dict:
    """Cut chosen takes in shot order. Level-matches clips to -20 LUFS and applies a 0.15s audio/video micro-crossfade
    (film-compile.sh recipe) by default to prevent H3 clip-edge dropouts and 7 dB jumps; hard_cut=True uses lossless concat."""
    w, h = (int(x) for x in (ep["episode"]["size"] if tier == "rough" else ep["episode"]["final_size"]).split("x"))
    d = take_dir(ep, tier) / "cut"; d.mkdir(exist_ok=True)
    order, durs, missing, used = [], [], [], []
    for s in ep["shots"]:
        t = chosen_take(s, tier) or (chosen_take(s, "rough") if tier == "final" else None)
        if not t:  # every take failed the check: keep the episode continuous with the best failed take (the board shows it as no good)
            failed = [x for x in s["takes"] if x.get("path") and (tier is None or x["tier"] in (tier, "rough"))]
            t = max(failed, key=lambda x: x["qa"].get("score", 0)) if failed else None
        if not t:
            missing.append(s["no"]); continue
        seg = d / f"{s['no']:03d}-{t['id']}-{w}x{h}.ts"
        if not seg.exists():
            lufs = _measure_lufs(Path(t["path"]))
            gain = round(max(-12.0, min(12.0, -20.0 - lufs)), 2) if lufs is not None else 0.0
            dur = normalise(Path(t["path"]), w, h, seg, gain_db=gain)
        else:
            dur = probe(seg)["duration"]
        order.append(seg); durs.append(dur); used.append((s, t))
        if cb:
            cb(0.9 + 0.08 * len(order) / max(1, len(ep["shots"])))
    if not order:
        raise RuntimeError("no takes to cut")
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    out = d / f"{ep['show']['slug']}-{ep['episode']['code'] or ep['episode']['id']}-{tier}-{stamp}.mp4"
    xf = 0.0 if (hard_cut or len(order) < 2) else max(0.0, min(float(xfade), 0.4 * min(durs)))
    if xf > 0 and len(order) <= 30:
        inputs = []
        for p in order:
            inputs += ["-i", str(p)]
        parts = [f"[{i}:v]settb=AVTB[nv{i}];[{i}:a]aresample=48000,aformat=sample_rates=48000:channel_layouts=stereo[na{i}]" for i in range(len(order))]
        pv, pa, acc = "[nv0]", "[na0]", durs[0]
        for k in range(1, len(order)):
            off = max(0.0, acc - xf)
            parts.append(f"{pv}[nv{k}]xfade=transition=fade:duration={xf:.3f}:offset={off:.3f}[v{k}]")
            parts.append(f"{pa}[na{k}]acrossfade=d={xf:.3f}:c1=tri:c2=tri[a{k}]")
            pv, pa = f"[v{k}]", f"[a{k}]"
            acc = acc + durs[k] - xf
        subprocess.run(["ffmpeg", "-v", "error", "-y", *inputs, "-filter_complex", ";".join(parts), "-map", pv, "-map", pa,
                        "-c:v", "libx264", "-preset", "medium", "-crf", "18", "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "192k", "-ar", "48000",
                        "-movflags", "+faststart", str(out)], check=True, timeout=3600)
    else:
        lst = d / "concat.txt"; lst.write_text("".join(_concat_line(p) for p in order))
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy", "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", str(out)], check=True, timeout=1800)
    total = probe(out)["duration"]
    t = 0.0; cuts = []
    for (s, tk), dur in zip(used, durs):
        cuts.append({"shot": s["no"], "shot_id": s["id"], "take": tk["id"], "item": tk["item_id"], "path": tk["path"], "at": round(t, 3), "dur": round(dur, 3), "tier": tk["tier"]})
        t += max(0.0, dur - (xf if len(order) > 1 and len(order) <= 30 else 0.0))
    _sidecar(out, tier=tier + "-cut", prompt=f"{ep['episode']['name']}: {len(used)} shots, {tier} cut", caption=ep["episode"]["name"], cuts=cuts, missing=missing, duration=total, width=w, height=h, xfade=xf)
    item = sm.ingest_file(c, out, project=ep["show"]["slug"], tier=tier + "-cut", caption=f"{ep['episode']['name']} — {tier} cut ({len(used)} shots, {sm.fmt_dur(total)})",
                          prompt=f"{tier} cut of {ep['episode']['name']}: {len(used)} shots", extra={"episode_id": ep["episode"]["id"], "cuts": cuts, "missing": missing, "xfade": xf})
    col = "cut_item" if tier == "rough" else "final_item"
    c.execute(f"UPDATE episodes SET {col}=?, updated_at=? WHERE id=?", (item, now(), ep["episode"]["id"])); c.commit()
    write_exports(ep, tier, cuts, out)
    log(f"cut {tier} ep{ep['episode']['id']}: {out} {sm.fmt_dur(total)} · {len(used)} shots · missing {missing} → item {item}")
    return {"item_id": item, "path": str(out), "duration": total, "missing": missing, "cuts": cuts}


def exports_dir(ep: dict) -> Path:
    d = sm.LIB / "productions" / ep["show"]["slug"] / (ep["episode"]["code"] or f"ep{ep['episode']['id']}") / "exports"
    d.mkdir(parents=True, exist_ok=True)
    return d


def write_exports(ep: dict, tier: str, cuts: list[dict], cut_path: Path) -> dict:
    """FCPXML 1.9 (DaVinci Resolve / Final Cut) and a CMX3600 EDL starting at 01:00:00:00, 24 fps."""
    d = exports_dir(ep)
    w, h = (int(x) for x in (ep["episode"]["size"] if tier == "rough" else ep["episode"]["final_size"]).split("x"))
    name = f"{ep['show']['slug']}-{ep['episode']['code'] or ep['episode']['id']}-{tier}"
    fr = lambda s: max(1, int(round(s * 24)))  # noqa: E731
    assets, clips, t = [], [], 0
    for i, ck in enumerate(cuts, 1):
        p = Path(ck["path"]).resolve()
        frames = fr(ck["dur"])
        has_a = 1 if (p.is_file() and probe(p).get("audio")) else 0
        audio_attrs = ' hasAudio="1" audioSources="1" audioChannels="2" audioRate="48000"' if has_a else ' hasAudio="0"'
        assets.append(f'<asset id="r{i+1}" name="{html.escape(p.name)}" src="{html.escape(p.as_uri())}" start="0s" duration="{frames}/24s" hasVideo="1"{audio_attrs} format="r1"/>')
        clips.append(f'<asset-clip name="Shot {ck["shot"]}" ref="r{i+1}" offset="{t}/24s" start="0s" duration="{frames}/24s" tcFormat="NDF" audioRole="dialogue"/>')
        t += frames
    fcp = (f'<?xml version="1.0" encoding="UTF-8"?>\n<!DOCTYPE fcpxml>\n<fcpxml version="1.9"><resources><format id="r1" name="FFVideoFormat{h}p24" frameDuration="1/24s" width="{w}" height="{h}"/>'
           + "".join(assets) + f'</resources><library><event name="{html.escape(ep["show"]["name"])}"><project name="{html.escape(ep["episode"]["name"])} ({tier})">'
           f'<sequence format="r1" duration="{t}/24s" tcStart="0s" tcFormat="NDF" audioLayout="stereo" audioRate="48k"><spine>' + "".join(clips) + "</spine></sequence></project></event></library></fcpxml>\n")
    (d / f"{name}.fcpxml").write_text(fcp)
    tc = lambda f: f"{f // 86400:02d}:{(f // 1440) % 60:02d}:{(f // 24) % 60:02d}:{f % 24:02d}"  # noqa: E731
    edl = [f"TITLE: {ep['episode']['name']} ({tier})", "FCM: NON-DROP FRAME", ""]
    rec_start = 86400  # 01:00:00:00 standard CMX3600 timeline start at 24 fps
    t = 0
    for i, ck in enumerate(cuts, 1):
        frames = fr(ck["dur"]); reel = f"SH{ck['shot']:03d}"[:8]
        edl.append(f"{i:03d}  {reel:<8} AA/V  C        {tc(0)} {tc(frames)} {tc(rec_start + t)} {tc(rec_start + t + frames)}")
        edl.append(f"* FROM CLIP NAME: {Path(ck['path']).name}"); edl.append("")
        t += frames
    (d / f"{name}.edl").write_text("\n".join(edl) + "\n")
    (d / f"{name}.cuts.json").write_text(json.dumps({"cut": str(cut_path), "cuts": cuts}, indent=1))
    return {"fcpxml": str(d / f"{name}.fcpxml"), "edl": str(d / f"{name}.edl")}


# ----------------------------------------------------------------------------- dailies
def dailies(c, ep: dict, tier: str, run_log: list[str]) -> dict:
    """Reel: every shot's best take (including failed/no_good takes flagged LOOK), plus notes.md: what to look at first."""
    w, h = (int(x) for x in (ep["episode"]["size"] if tier == "rough" else ep["episode"]["final_size"]).split("x"))
    d = take_dir(ep, tier) / "dailies"; d.mkdir(exist_ok=True)
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    segs, rows, look = [], [], []
    for s in ep["shots"]:
        t = chosen_take(s, tier)
        if not t:
            failed = [x for x in s["takes"] if x.get("path") and x.get("tier") == tier]
            t = max(failed, key=lambda x: (_qa(x).get("score", 0), x.get("id", 0))) if failed else None
        if not t or not t["path"] or s.get("still"):
            continue
        q = _qa(t)
        verdict = "passed" if q.get("ok") else "LOOK: " + ", ".join(q.get("reasons", []))[:60]
        card = d / f"card-{s['no']:03d}-{w}x{h}.ts"
        txt_file = d / f"card-{s['no']:03d}.txt"
        txt_file.write_text(f"Shot {s['no']} · seed {t['seed']} · {verdict}")
        draw = f"drawtext=fontfile={FONT}:textfile={txt_file}:expansion=none:fontcolor=white:fontsize={max(18, h // 16)}:x=(w-text_w)/2:y=(h-text_h)/2" if FONT else "null"
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-i", f"color=c=black:s={w}x{h}:r=24:d=1.5", "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo", "-t", "1.5",
                        "-vf", draw + ",format=yuv420p", "-c:v", "libx264", "-crf", "18", "-c:a", "aac", "-ar", "48000", "-ac", "2", "-f", "mpegts", str(card)], check=True, timeout=120)
        seg = d / f"take-{t['id']}-{w}x{h}.ts"
        if not seg.exists():
            normalise(Path(t["path"]), w, h, seg)
        segs += [card, seg]
        rows.append(f"| {s['no']} | {t['seed']} | {'ok' if q.get('ok') else 'LOOK'} | {q.get('score', '')} | {', '.join(q.get('reasons', []))} | {(q.get('heard') or '')[:80].replace('|', '/')} |")
        if not q.get("ok"):
            look.append(f"- shot {s['no']}: {s['action'][:70]} — {', '.join(q.get('reasons', []))}")
    reel_item = None
    if segs:
        lst = d / "concat.txt"; lst.write_text("".join(_concat_line(p) for p in segs))
        reel = d / f"dailies-{ep['episode']['code'] or ep['episode']['id']}-{tier}-{stamp}.mp4"
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy", "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", str(reel)], check=True, timeout=1800)
        _sidecar(reel, tier="dailies", prompt=f"Dailies reel, {len(rows)} takes", caption=f"{ep['episode']['name']} dailies ({tier})")
        reel_item = sm.ingest_file(c, reel, project=ep["show"]["slug"], tier="dailies", caption=f"{ep['episode']['name']} — dailies ({tier}, {len(rows)} takes)", extra={"episode_id": ep["episode"]["id"]})
    n_ok = sum(1 for r in rows if "| ok |" in r)
    notes = [f"# {ep['episode']['name']} — {tier} dailies {stamp}", "", f"{len(rows)} takes, {n_ok} passed the check, {len(rows) - n_ok} to look at.", "",
             "## Look at these first", ""] + (look or ["- none: every take passed"]) + ["", "## Every shot", "", "| shot | seed | check | line match | why | heard |", "|---|---|---|---|---|---|"] + rows
    if run_log:
        notes += ["", "## Run log", ""] + [f"- {x}" for x in run_log[-40:]]
    (d / f"notes-{stamp}.md").write_text("\n".join(notes) + "\n")
    c.execute("UPDATE episodes SET reel_item=COALESCE(?,reel_item), notes=? WHERE id=?", (reel_item, "\n".join(notes), ep["episode"]["id"])); c.commit()
    return {"reel_item": reel_item, "ok": n_ok, "total": len(rows), "look": look}


def deliver(path: Path, label: str, target: str = "") -> str:
    """House delivery: the library first, then Discord #media; Telegram when a target is given (e.g. telegram:<chat id>)."""
    env = dict(os.environ, H3_TG_TARGET=target) if target else dict(os.environ)
    try:
        r = subprocess.run(["bash", str(H3_DELIVER), label, str(path)], capture_output=True, text=True, timeout=600, env=env)
        return (r.stdout + r.stderr).strip()[-400:]
    except Exception as e:  # noqa: BLE001
        return f"delivery failed: {e!r}"


# ----------------------------------------------------------------------------- jobs (H3 lane unless noted)
def _ep(c, ep_id: int) -> dict:
    ep = load_episode(c, ep_id)
    if not ep:
        raise ValueError(f"no episode {ep_id}")
    return ep


def job_episode(jid: int, spec: dict, cb) -> dict:
    """Render every shot of an episode that lacks a usable take at this tier, then cut, dailies, deliver. Resumable: rerun = carries on."""
    tier = spec.get("tier", "rough")
    mode = spec.get("mode") or ("ref" if tier == "final" else "t2va")
    c = sm.db(); ep = _ep(c, int(spec["episode_id"]))
    c.execute("UPDATE episodes SET status=?, job_id=?, updated_at=? WHERE id=?", (f"rendering {tier}", jid, now(), ep["episode"]["id"])); c.commit()
    only = {int(x) for x in spec.get("only") or []}
    todo = [s for s in ep["shots"] if (not only or s["no"] in only) and (s["no"] in only or not chosen_take(s, tier) or not (chosen_take(s, tier)["verdict"] in ("good", "circled")))]
    # a shot without a reference picture renders as text (FL2VA); group so the engine switches at most twice, not per shot
    modes = {s["id"]: ("ref" if mode == "ref" and not s.get("still") and shot_reference(c, ep, s)[0] else "t2va") for s in todo}
    todo.sort(key=lambda s: 0 if modes[s["id"]] == "ref" else 1)
    continuity = bool(spec.get("continuity", ep["episode"].get("continuity", 1)))
    run_log = [f"{now()} start {tier} ({mode}): {len(todo)} of {len(ep['shots'])} shots to render, {sum(1 for v in modes.values() if v == 'ref')} with reference pictures"]
    t0 = time.time(); done = 0
    mode_before = h3_mode()
    try:
        with _h3_lock:
            for s in todo:
                if not spec.get("reseed") and needs_upstream(s, tier):
                    why = "; ".join(sorted({r for t in s["takes"] if t["tier"] == tier for r in (_qa(t).get("reasons") or [])}))[:300]
                    run_log.append(f"shot {s['no']}: {MAX_FAILED_TAKES}+ takes failed QA ({why or 'no reasons logged'}) — fix its "
                                   f"text/still/cast sheet, then rerun with \"reseed\": true")
                    log(f"shot {s['no']}: needs an upstream fix, not another seed")
                    continue
                seed0 = int(ep["episode"]["seed_base"]) + s["no"] + int(spec.get("seed_offset") or 0)
                tried = {t["seed"] for t in s["takes"] if t["tier"] == tier}
                fresh = [seed0 + 500 * k for k in range(40) if seed0 + 500 * k not in tried][:1 + int(ep["episode"]["retakes"])]
                for seed in fresh:  # always 1 + retakes NEW seeds, whatever was tried before
                    m_ = modes[s["id"]]
                    if m_ == "t2va" and continuity and not s.get("still"):
                        prev = next((x for x in ep["shots"] if x["no"] == s["no"] - 1), None)
                        pt = chosen_take(prev, tier) if prev and prev["place"] == s["place"] and not prev.get("still") else None
                        if pt and pt.get("path") and Path(pt["path"]).exists() and pt["verdict"] in ("good", "circled"):
                            m_ = "i2v-last:" + pt["path"]
                    try:
                        res = render_shot(c, ep, s, tier, m_, seed, cb=cb)
                    except Exception as e:  # noqa: BLE001  one failed render is logged and retried at the next seed
                        run_log.append(f"shot {s['no']} seed {seed}: ERROR {str(e)[-200:]}")
                        log(f"shot {s['no']} seed {seed}: {e!r}")
                        add_take(c, s, tier, seed, None, "", modes[s["id"]], 0, {"ok": False, "reasons": [str(e)[-200:]], "score": 0}, ep)
                        if not h3_model():
                            raise RuntimeError("H3 went down mid-run; rerun the episode to carry on") from e
                        continue
                    run_log.append(f"shot {s['no']} seed {seed}: {'ok' if res['qa']['ok'] else 'fail ' + ', '.join(res['qa']['reasons'])}")
                    if res["qa"]["ok"]:
                        break
                ep = _ep(c, ep["episode"]["id"])
                s = next(x for x in ep["shots"] if x["id"] == s["id"])
                done += 1
                rate = (time.time() - t0) / done
                c.execute("UPDATE episodes SET notes=?, updated_at=? WHERE id=?", (json.dumps({"progress": done, "total": len(todo), "eta_min": round((len(todo) - done) * rate / 60, 1), "shot": s["no"]}), now(), ep["episode"]["id"])); c.commit()
                cb(0.02 + 0.86 * done / max(1, len(todo)))
            ep = _ep(c, ep["episode"]["id"])
            cut = assemble(c, ep, tier, cb, xfade=float(spec.get("xfade", 0.15)), hard_cut=bool(spec.get("hard_cut", False))) if spec.get("assemble", True) else {}
            cb(0.98)
            ep = _ep(c, ep["episode"]["id"])
            dl = dailies(c, ep, tier, run_log)
            # the house default is FL2VA (plain H3 VIDEO from Telegram); an episode job always hands the pair back that way
            if h3_mode() != "fl2va" and spec.get("restore_mode", True) and h3_queue_empty():
                try:
                    ensure_mode("fl2va")
                except Exception as e:  # noqa: BLE001
                    log(f"could not restore H3 mode fl2va (was {mode_before}): {e!r}")
    except Exception:
        c.execute("UPDATE episodes SET status=?, updated_at=? WHERE id=?", (f"{tier} failed", now(), ep["episode"]["id"])); c.commit(); c.close()
        raise
    c.execute("UPDATE episodes SET status=?, updated_at=? WHERE id=?", (f"{tier} done", now(), ep["episode"]["id"])); c.commit(); c.close()
    res = {"item_id": cut.get("item_id"), "episode_id": ep["episode"]["id"], "tier": tier, "rendered": done, "missing": cut.get("missing"), "dailies": dl}
    if cut.get("path") and spec.get("deliver", True):
        res["delivery"] = deliver(Path(cut["path"]), f"{ep['episode']['name']} — {tier} cut, {len(ep['shots']) - len(cut.get('missing') or [])} shots, {sm.fmt_dur(cut['duration'])}. "
                                  f"{dl['ok']} of {dl['total']} takes passed the check. Board: {board_url(ep['episode']['id'])}", spec.get("telegram") or "")
    return res


def job_retake(jid: int, spec: dict, cb) -> dict:
    """One shot, one new take: {shot_id, tier, seed?, prompt?, mode?}; mode = t2va | ref | i2v:<take id> | i2v-last:<take id>."""
    with contextlib.closing(sm.db()) as c:
        sh_ = c.execute("SELECT episode_id FROM shots WHERE id=?", (int(spec["shot_id"]),)).fetchone()
        if not sh_:
            raise ValueError("no such shot")
        ep = _ep(c, sh_["episode_id"]); shot = next(s for s in ep["shots"] if s["id"] == int(spec["shot_id"]))
        tier = spec.get("tier", "rough")
        mode = str(spec.get("mode") or ("ref" if tier == "final" else "t2va")).strip()
        if mode in ("t2va", "ref"):
            pass
        elif re.fullmatch(r"(i2v|i2v-last):\d+", mode):
            pfx, tid_s = mode.split(":", 1)
            t = c.execute("SELECT path FROM takes WHERE id=?", (int(tid_s),)).fetchone()
            if not t or not t["path"]:
                raise ValueError("that take has no file")
            mode = f"{pfx}:{t['path']}"
        else:
            raise ValueError("mode must be t2va, ref, i2v:<take_id>, or i2v-last:<take_id>")
        used = {t["seed"] for t in shot["takes"] if t["tier"] == tier and t["seed"] is not None}
        seed = int(spec["seed"]) if spec.get("seed") else next(s for s in (int(ep["episode"]["seed_base"]) + shot["no"] + 500 * k for k in range(1, 50)) if s not in used)
        if spec.get("prompt"):
            c.execute("UPDATE shots SET prompt_override=? WHERE id=?", (str(spec["prompt"])[:6000], shot["id"])); c.commit()
            shot["prompt_override"] = str(spec["prompt"])[:6000]
        with _h3_lock:
            res = render_shot(c, ep, shot, tier, mode, seed, cb=cb)
            if spec.get("restore_mode", True) and h3_mode() != "fl2va" and h3_queue_empty():
                ensure_mode("fl2va")
        t = c.execute("SELECT item_id FROM takes WHERE id=?", (res["take"],)).fetchone()
        return {"item_id": t["item_id"] if t else None, "take": res["take"], "qa": res["qa"], "episode_id": ep["episode"]["id"]}


def job_recut(jid: int, spec: dict, cb) -> dict:  # cpu lane
    with contextlib.closing(sm.db()) as c:
        ep = _ep(c, int(spec["episode_id"]))
        res = assemble(c, ep, spec.get("tier", "rough"), cb, xfade=float(spec.get("xfade", 0.15)), hard_cut=bool(spec.get("hard_cut", False)))
        return {"item_id": res["item_id"], "episode_id": ep["episode"]["id"], "missing": res["missing"], "duration": res["duration"]}


def job_extend(jid: int, spec: dict, cb) -> dict:
    """Carry a clip on: a new clip opens on its last frame (first-frame I2V), then both are joined with the repeated frame dropped."""
    with contextlib.closing(sm.db()) as c:
        it = c.execute("SELECT * FROM items WHERE id=?", (int(spec["item_id"]),)).fetchone()
    if not it or it["kind"] != "video":
        raise ValueError("need a video from the library")
    secs = max(2, min(15, int(spec.get("seconds") or 5)))
    prompt = str(spec.get("prompt") or it["prompt"] or "the scene continues naturally").strip()
    w, h = int(it["width"] or 768), int(it["height"] or 448)
    d = sm.LIB / "extended"; d.mkdir(exist_ok=True)
    src = Path(it["store_path"])
    with _h3_lock:
        ensure_mode("fl2va", cb)
        frame = last_frame(src, d / f"{it['sha12']}-last.png")
        cb(0.1)
        part, el = render_i2v(frame, prompt, secs, int(spec.get("seed") or it["seed"] or 7), w, h, d / "parts", trim_head=0)
    cb(0.8)
    a, b = d / f"{it['sha12']}-a.ts", d / f"{it['sha12']}-b.ts"
    normalise(src, w, h, a); normalise(part, w, h, b, drop_first_frame=True)
    lst = d / f"{it['sha12']}-concat.txt"; lst.write_text(_concat_line(a) + _concat_line(b))
    out = d / f"{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}-extended-{it['sha12']}-{secs}s.mp4"
    try:
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy", "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", str(out)], check=True, timeout=1800)
    finally:
        for p in (a, b, lst):
            p.unlink(missing_ok=True)
    total = probe(out)["duration"]
    _sidecar(out, tier="extended", prompt=prompt, caption=f"#{it['id']} extended by {secs} s", source_item=it["id"], part=str(part), elapsed_s=el, duration=total)
    with contextlib.closing(sm.db()) as c:
        iid = sm.ingest_file(c, out, project=it["project"] or "extended", tier="extended", caption=f"#{it['id']} + {secs} s: {prompt[:80]}", prompt=prompt, extra={"source_item": it["id"], "part": str(part)})
        c.commit()
    return {"item_id": iid, "duration": total, "elapsed": el}


def vision_describe(images: list[Path], question: str, max_tokens: int = 160) -> str:
    model = detect_vision_model()
    if not model:
        raise RuntimeError("no local vision model available on :8888/v1/models")
    content = [{"type": "text", "text": question}]
    for p in images:
        ext = p.suffix.lower()
        mime = "image/png" if ext == ".png" else "image/webp" if ext == ".webp" else "image/jpeg"
        content.append({"type": "image_url", "image_url": {"url": f"data:{mime};base64," + base64.b64encode(p.read_bytes()).decode()}})
    body = {"model": model, "max_tokens": max_tokens, "temperature": 0.2, "chat_template_kwargs": {"enable_thinking": False, "thinking": False}, "reasoning_effort": "none",
            "messages": [{"role": "user", "content": content}]}
    req = urllib.request.Request(VISION_URL, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=180) as r:
        return json.load(r)["choices"][0]["message"]["content"].strip()


def describe_item(c, it) -> str:
    """Local vision (DeepSeek-V4.1-Flash on :8888, the chat pair): one sentence + tags for a clip (3 frames) or a picture. Nothing leaves the house."""
    with tempfile.TemporaryDirectory() as td:
        imgs = []
        if it["kind"] == "video":
            d = float(it["duration"] or 0)
            for i, f in enumerate((0.1, 0.5, 0.9)):
                p = Path(td) / f"{i}.jpg"
                subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", f"{d * f:.2f}", "-i", it["store_path"], "-frames:v", "1", "-vf", "scale=448:-2", "-q:v", "5", str(p)], capture_output=True, timeout=120)
                if p.exists():
                    imgs.append(p)
            q = "These are three frames (start, middle, end) of one short video clip. In one sentence say what happens, then on a second line give 6 comma-separated search tags (objects, people, setting, mood, camera)."
        elif it["kind"] == "image":
            p = Path(td) / "0.jpg"
            subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", it["store_path"], "-vf", "scale=640:-2", "-q:v", "5", str(p)], capture_output=True, timeout=60)
            imgs.append(p)
            q = "Describe this picture in one sentence, then on a second line give 6 comma-separated search tags."
        else:
            return ""
        if not imgs:
            return ""
        text = vision_describe(imgs, q)
    text = re.sub(r"\s+", " ", text).strip()[:600]
    c.execute("UPDATE items SET vision=? WHERE id=?", (text, it["id"])); c.commit()
    return text


def job_describe(jid: int, spec: dict, cb) -> dict:  # cpu lane; the model lives on the chat pair
    c = sm.db()
    if spec.get("item_id"):
        rows = [c.execute("SELECT * FROM items WHERE id=?", (int(spec["item_id"]),)).fetchone()]
    else:
        rows = c.execute("SELECT * FROM items WHERE hidden=0 AND kind IN ('video','image') AND (vision='' OR vision IS NULL) ORDER BY id DESC LIMIT ?", (int(spec.get("limit") or 50),)).fetchall()
    n = 0
    for i, it in enumerate([r for r in rows if r]):
        try:
            if describe_item(c, it):
                n += 1
        except Exception as e:  # noqa: BLE001
            log(f"describe #{it['id']} failed: {e!r}")
            if "Connection refused" in str(e) or "timed out" in str(e):
                break
        cb((i + 1) / max(1, len(rows)))
    c.close()
    return {"described": n, "of": len(rows)}


def job_turnaround(jid: int, spec: dict, cb) -> dict:
    """A character's look sheet from H3 itself: a short clip of the character turning on a plain background → front view as the
    reference still (Ref2VA picture) + a five-view turnaround sheet in the library."""
    c = sm.db(); ch = c.execute("SELECT * FROM cast WHERE id=?", (int(spec["cast_id"]),)).fetchone()
    if not ch:
        raise ValueError("no such character")
    look = (spec.get("look") or ch["look"] or "").strip()
    if not look:
        raise ValueError("this character has no look text yet (set it on the Cast page)")
    show = c.execute("SELECT style FROM shows WHERE id=?", (ch["show_id"],)).fetchone() if ch["show_id"] else None
    style = (show["style"] if show else "") or "Cinematic, soft studio light"
    prompt = (f"integrated_multimodal_description: [Shot 1] {style.rstrip('.')}, a character turnaround sheet: a full-body medium shot frames {look.rstrip('.')}, "
              "standing on a plain light grey studio background, feet to head visible, arms relaxed, a neutral friendly expression. The character slowly turns in place "
              "a full circle with small amplitude at slow speed: facing the camera at the start, then the left side, the back, the right side, and facing the camera again "
              "at the end. Nobody else is in the frame. No one speaks; the mouth stays closed. No on-screen text.\n\n"
              "overall_soundscape: Quiet studio room tone. No voices.\n\nnon_diegetic_music: N/A")
    d = sm.CAST_DIR / "turnarounds"; d.mkdir(parents=True, exist_ok=True)
    with _h3_lock:
        ensure_mode("fl2va", cb)
        clip, el = render_t2va(prompt, int(spec.get("seconds") or 4), int(spec.get("seed") or ch["seed"] or 7), 768, 448, int(spec.get("steps") or 20), d)
    cb(0.8)
    from PIL import Image
    dur = probe(clip)["duration"]
    frames = []
    for i, f in enumerate((0.04, 0.27, 0.5, 0.73, 0.96)):
        p = d / f"{ch['name']}-view{i}.png"
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", f"{dur * f:.2f}", "-i", str(clip), "-frames:v", "1", str(p)], check=True, timeout=120)
        frames.append(Image.open(p).convert("RGB"))
    sheet = Image.new("RGB", (sum(f.width for f in frames) + 16 * 6, frames[0].height + 32), (236, 236, 232))
    x = 16
    for f in frames:
        sheet.paste(f, (x, 16)); x += f.width + 16
    sheet_path = d / f"{ch['name']}-turnaround-{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}.png"
    sheet.save(sheet_path)
    ref = sm.CAST_DIR / f"{ch['name']}-ref.png"
    frames[0].save(ref)
    sheet_item = sm.ingest_file(c, sheet_path, project="cast", tier="turnaround", caption=f"{ch['name']} turnaround (front, left, back, right, front)", prompt=prompt, extra={"cast": ch["name"], "cast_id": ch["id"], "clip": str(clip)})
    turn_item = sm.ingest_file(c, clip, project="cast", tier="turnaround", caption=f"{ch['name']} turnaround clip", prompt=prompt, extra={"cast": ch["name"], "cast_id": ch["id"]})
    c.execute("UPDATE cast SET ref_path=?, sheet_item=?, turn_item=?, look_item=COALESCE(look_item,?) WHERE id=?", (str(ref), sheet_item, turn_item, turn_item, ch["id"])); c.commit(); c.close()
    return {"item_id": sheet_item, "ref": str(ref), "clip_item": turn_item, "elapsed": el}


def job_plate(jid: int, spec: dict, cb) -> dict:
    """An establishing still of a place in the show's style (H3, full steps): the rightmost panel of every reference picture there."""
    c = sm.db(); show = c.execute("SELECT * FROM shows WHERE id=?", (int(spec["show_id"]),)).fetchone()
    if not show:
        raise ValueError("no such show")
    places = json.loads(show["places"] or "{}"); plates = json.loads((show["plates"] if "plates" in show.keys() else None) or "{}")
    key = str(spec["place"]); desc = places.get(key, key)
    prompt = (f"integrated_multimodal_description: [Shot 1] {(show['style'] or '2D-animated').rstrip('.')}, a wide establishing shot frames {desc.rstrip('.')}. "
              "Nobody is in the frame. The camera holds still. No one speaks. No on-screen text.\n\noverall_soundscape: "
              + (json.loads(show["sound"] or "{}").get(key) or "Natural ambience").rstrip(".") + ". No voices.\n\nnon_diegetic_music: N/A")
    d = sm.CAST_DIR / "plates" / show["slug"]; d.mkdir(parents=True, exist_ok=True)
    with _h3_lock:
        ensure_mode("fl2va", cb)
        clip, el = render_t2va(prompt, int(spec.get("seconds") or 2), int(spec.get("seed") or 7), 768, 448, int(spec.get("steps") or 20), d)
    out = d / f"{re.sub(r'[^a-z0-9]+', '-', key.lower())}-plate.png"
    dur = probe(clip)["duration"]
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", f"{dur * 0.5:.2f}", "-i", str(clip), "-frames:v", "1", str(out)], check=True, timeout=120)
    plates[key] = str(out)
    item = sm.ingest_file(c, out, project=show["slug"], tier="plate", caption=f"{show['name']}: plate of {key}", prompt=prompt, extra={"show_id": show["id"], "place": key})
    c.execute("UPDATE shows SET plates=? WHERE id=?", (json.dumps(plates), show["id"])); c.commit(); c.close()
    return {"item_id": item, "plate": str(out), "elapsed": el}


def set_look_from_item(c, cast_id: int, item_id: int, at: float | None = None) -> Path:
    """Pin a frame of a library clip (or a picture) as the character's reference still."""
    ch = c.execute("SELECT * FROM cast WHERE id=?", (cast_id,)).fetchone()
    it = c.execute("SELECT * FROM items WHERE id=?", (item_id,)).fetchone()
    if not ch or not it:
        raise ValueError("no such character or item")
    cname = _validate_name(ch["name"])
    out = (sm.CAST_DIR / f"{cname}-ref.png").resolve()
    if not out.is_relative_to(sm.CAST_DIR.resolve()):
        raise ValueError("invalid cast name")
    out.parent.mkdir(parents=True, exist_ok=True)
    if it["kind"] == "image":
        from PIL import Image
        Image.open(it["store_path"]).convert("RGB").save(out)
    else:
        t = float(at) if at is not None else float(it["duration"] or 0) * 0.5
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", f"{t:.2f}", "-i", it["store_path"], "-frames:v", "1", str(out)], check=True, timeout=120)
    c.execute("UPDATE cast SET ref_path=?, look_item=? WHERE id=?", (str(out), item_id, cast_id)); c.commit()
    return out


def job_finish(jid: int, spec: dict, cb) -> dict:  # cpu lane
    """The finished film: title card, the cut, normalized dialogue + ducked music bed, +lead-aligned SRT captions, and post-mix audio check."""
    with contextlib.closing(sm.db()) as c:
        ep = None
        if spec.get("episode_id"):
            ep = _ep(c, int(spec["episode_id"]))
            col = "final_item" if spec.get("tier") == "final" else "cut_item"
            src_item = ep["episode"][col] or ep["episode"]["cut_item"]
            if not src_item:
                raise ValueError("this episode has no cut yet")
        else:
            src_item = int(spec["item_id"])
        src = c.execute("SELECT * FROM items WHERE id=?", (src_item,)).fetchone()
        if not src or src["kind"] != "video":
            raise ValueError("need a video to finish")
        music = c.execute("SELECT * FROM items WHERE id=?", (int(spec["music_item"]),)).fetchone() if spec.get("music_item") else None
    title = str(spec.get("title") or (ep["episode"]["name"] if ep else src["caption"] or "")).strip()[:80]
    subtitle = str(spec.get("subtitle") or (ep["show"]["name"] if ep else "")).strip()[:80]
    size_parts = str(spec.get("size") or f"{src['width'] or 1280}x{src['height'] or 704}").lower().split("x")
    w = max(64, min(3840, int(size_parts[0]) - int(size_parts[0]) % 2))
    h = max(64, min(3840, int(size_parts[1]) - int(size_parts[1]) % 2))
    lead = 3.0 if title else 0.0
    d = sm.LIB / "finished"; d.mkdir(exist_ok=True)
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    base = d / f"{stamp}-{re.sub(r'[^A-Za-z0-9]+', '_', title)[:40].strip('_') or 'film'}"
    # 1. captions from the cut's own sound (unified faster-whisper 'small'), shifted by +lead for the title card
    srt = None
    if spec.get("captions", True):
        cb(0.05)
        try:
            wm = _get_whisper()
            with _whisper_lock:
                segs, _ = wm.transcribe(src["store_path"], language="en", beam_size=1, vad_filter=True)
                lines = []
                for i, s in enumerate(segs, 1):
                    f = lambda t: f"{int(t // 3600):02d}:{int(t // 60) % 60:02d}:{int(t) % 60:02d},{int((t % 1) * 1000):03d}"  # noqa: E731
                    lines.append(f"{i}\n{f(s.start + lead)} --> {f(s.end + lead)}\n{s.text.strip()}\n")
            if lines:
                srt = base.with_suffix(".srt"); srt.write_text("\n".join(lines))
        except Exception as e:  # noqa: BLE001
            log(f"captions skipped: {e!r}"); srt = None
    cb(0.3)
    # 2. title card (3 s, fades) via safe textfile (no filtergraph injection) → ts; the cut → ts; join
    tmp = d / f"tmp-{jid}"; tmp.mkdir(exist_ok=True)
    try:
        segs = []
        if title:
            card = tmp / "title.ts"
            tfile = tmp / "title.txt"; tfile.write_text(title)
            sfile = tmp / "subtitle.txt"; sfile.write_text(subtitle)
            draw = (f"drawtext=fontfile={FONT}:textfile={tfile}:expansion=none:fontcolor=white:fontsize={max(24, h // 10)}:x=(w-text_w)/2:y=(h-text_h)/2-{h // 14}:alpha='if(lt(t,0.6),t/0.6,if(gt(t,2.3),(3-t)/0.7,1))'"
                    + (f",drawtext=fontfile={FONT}:textfile={sfile}:expansion=none:fontcolor=0xdddddd:fontsize={max(16, h // 20)}:x=(w-text_w)/2:y=(h-text_h)/2+{h // 10}:alpha='if(lt(t,0.9),max(0,(t-0.3)/0.6),if(gt(t,2.3),(3-t)/0.7,1))'" if subtitle else "")) if FONT else "null"
            subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-i", f"color=c=0x101418:s={w}x{h}:r=24:d=3", "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo", "-t", "3",
                            "-vf", draw + ",format=yuv420p", "-c:v", "libx264", "-crf", "18", "-c:a", "aac", "-ar", "48000", "-ac", "2", "-f", "mpegts", str(card)], check=True, timeout=120)
            segs.append(card)
        body = tmp / "body.ts"; normalise(Path(src["store_path"]), w, h, body); segs.append(body)
        lst = tmp / "concat.txt"; lst.write_text("".join(_concat_line(p) for p in segs))
        joined = tmp / "joined.mp4"
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy", "-bsf:a", "aac_adtstoasc", str(joined)], check=True, timeout=1800)
        total = probe(joined)["duration"]
        cb(0.55)
        # 3. normalize dialogue, duck music under it, burn shifted captions
        mix = {"dialogue": (-18, 12), "balanced": (-10, 12), "music": (-5, 6)}.get(spec.get("mix") or "dialogue", (-18, 12))
        out = base.with_suffix(".mp4")
        srt_esc = str(srt).replace("\\", "\\\\").replace(":", "\\:").replace("'", "\\'") if srt else ""
        vf = f"subtitles='{srt_esc}':force_style='FontSize={max(14, h // 32)},Outline=1,Shadow=0,MarginV={h // 24}'" if srt and spec.get("burn_captions", True) else "null"
        if music:
            fade_out = max(0.0, total - 2.0)
            graph = (f"[1:a]silenceremove=start_periods=1:start_threshold=-45dB,aloop=loop=-1:size=2e9,atrim=0:{total:.3f},asetpts=PTS-STARTPTS,"
                     f"aformat=sample_rates=48000:channel_layouts=stereo,loudnorm=I=-16:TP=-1.5:LRA=11,volume={mix[0]}dB,"
                     f"afade=t=in:st=0:d=1.5,afade=t=out:st={fade_out:.3f}:d=2[bed];"
                     f"[0:a]aformat=sample_rates=48000:channel_layouts=stereo,loudnorm=I=-16:TP=-1.5:LRA=11,asplit[d1][d2];"
                     f"[bed][d2]sidechaincompress=threshold=0.02:ratio={1 + mix[1] / 3:.2f}:attack=30:release=600:makeup=1[ducked];[d1][ducked]amix=inputs=2:normalize=0:duration=first[a]")
            subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", str(joined), "-i", music["store_path"], "-filter_complex", graph, "-map", "0:v", "-map", "[a]", "-vf", vf,
                            "-c:v", "libx264", "-preset", "medium", "-crf", "18", "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart", "-t", f"{total:.3f}", str(out)], check=True, timeout=3600)
        else:
            subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", str(joined), "-vf", vf, "-af", "loudnorm=I=-16:TP=-1.5:LRA=11",
                            "-c:v", "libx264", "-preset", "medium", "-crf", "18", "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart", str(out)], check=True, timeout=3600)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    cb(0.92)
    acheck = _audio_check(out)
    cb(0.95)
    meta = {"tier": "finished", "prompt": f"Finished: {title}", "caption": title, "source_item": src["id"], "music_item": music["id"] if music else None, "mix": spec.get("mix") or "dialogue",
            "captions": str(srt) if srt else None, "title": title, "subtitle": subtitle, "duration": total, "audio_check": acheck}
    _sidecar(out, **meta)
    with contextlib.closing(sm.db()) as c:
        iid = sm.ingest_file(c, out, project=(ep["show"]["slug"] if ep else src["project"]), tier="finished", caption=f"{title} — finished ({sm.fmt_dur(total)})", prompt=meta["prompt"], extra=meta)
        if ep:
            c.execute("UPDATE episodes SET finish_item=?, updated_at=? WHERE id=?", (iid, now(), ep["episode"]["id"]))
        c.commit()
    return {"item_id": iid, "srt": str(srt) if srt else None, "duration": total, "audio_check": acheck}


def job_ref_test(jid: int, spec: dict, cb) -> dict:
    """Proof helper: one Ref2VA clip from a cast reference or library image item. {cast_id|item_id, audio_item_id?, prompt, seconds, seed, width, height, turbo}"""
    with contextlib.closing(sm.db()) as c:
        if spec.get("cast_id"):
            ch = c.execute("SELECT * FROM cast WHERE id=?", (int(spec["cast_id"]),)).fetchone()
            if not ch:
                raise ValueError("no such character")
            cname = _validate_name(ch["name"])
            img = Path(ch["ref_path"] or (sm.CAST_DIR / f"{cname}-ref.png"))
        elif spec.get("item_id"):
            it = c.execute("SELECT store_path, kind FROM items WHERE id=?", (int(spec["item_id"]),)).fetchone()
            if not it or it["kind"] != "image":
                raise ValueError("item_id must be a library image")
            img = Path(it["store_path"])
        else:
            raise ValueError("cast_id or item_id is required")
        audio_p = None
        if spec.get("audio_item_id"):
            ai = c.execute("SELECT store_path, kind FROM items WHERE id=?", (int(spec["audio_item_id"]),)).fetchone()
            if not ai or ai["kind"] != "audio":
                raise ValueError("audio_item_id must be a library audio item")
            audio_p = Path(ai["store_path"])
    with _h3_lock:
        ensure_mode("ref2va", cb)
        path, el = render_ref(img, spec["prompt"], max(2, min(15, int(spec.get("seconds") or 5))), int(spec.get("seed") or 7),
                              max(256, min(1920, int(spec.get("width") or 768))), max(256, min(1920, int(spec.get("height") or 448))),
                              bool(spec.get("turbo", False)), sm.LIB / "ref-tests", name="reftest", audio=audio_p)
    with contextlib.closing(sm.db()) as c:
        iid = sm.ingest_file(c, path, project="ref-tests", tier="proof", caption=f"ref2va test: {spec['prompt'][:80]}", prompt=spec["prompt"], extra={"reference": str(img), "elapsed_s": el})
        c.commit()
    return {"item_id": iid, "elapsed": el, "path": str(path)}


def job_enhance(jid: int, spec: dict, cb) -> dict:
    """Re-render a liked clip at better quality: SAME first frame + prompt + seed, more steps and one honest
    resolution notch up (640x352→768x448, 768x448→1280x704). Nothing else changes (owner ask 2026-11-05).
    Clips already at full size (portrait 704x960, HD 1280x704/720) enhance in PLACE: same size, 20 steps —
    the steps are the quality win (owner hit this on item 482: guard wrongly refused a 704x960 8 s render
    that had already succeeded that morning)."""
    c = sm.db(); it = c.execute("SELECT * FROM items WHERE id=?", (int(spec["item_id"]),)).fetchone(); c.close()
    if not it or it["kind"] != "video":
        raise ValueError("need a video from the library")
    prompt = str(it["prompt"] or it["caption"] or "").strip()
    if not prompt:
        raise ValueError("this clip has no stored prompt to re-render from")
    sw, sh_ = int(it["width"] or 768), int(it["height"] or 448)
    secs = float(it["duration"] or 0)
    up = {(640, 352): (768, 448), (768, 448): (1280, 704), (720, 480): (1280, 704)}
    w, h = up.get((sw, sh_), (sw, sh_))          # small clips step up; full-size clips keep their size
    if h >= 700 and secs > 15:
        raise ValueError(f"{w}x{h} at {secs:.0f} s exceeds the 15 s H3 window; enhance a ≤15 s clip")
    steps = 20  # the point of Enhance: full-quality re-render (source turbo roughs run 4)
    seed = int(spec.get("seed") or it["seed"] or 7)
    d = sm.LIB / "enhanced"; d.mkdir(exist_ok=True)
    with _h3_lock:
        ensure_mode("fl2va", cb)
        frame = first_frame(Path(it["store_path"]), d / f"{it['sha12']}-first-{w}x{h}.png", w, h)
        cb(0.1)
        part, el = render_i2v(frame, prompt, max(2, min(15, round(secs))), seed, w, h, d / "parts")
    cb(0.85)
    size_note = f"{sw}x{sh_}→{w}x{h}" if (w, h) != (sw, sh_) else f"{sw}x{sh_}, 20 steps"
    _sidecar(part, tier="enhanced", prompt=prompt, caption=f"#{it['id']} enhanced {size_note}", source_item=it["id"], elapsed_s=el, duration=secs, steps=steps)
    c = sm.db(); iid = sm.ingest_file(c, part, project=it["project"] or "enhanced", tier="enhanced",
                                      caption=f"#{it['id']} enhanced: {size_note}", prompt=prompt,
                                      extra={"source_item": it["id"], "steps": steps}); c.commit(); c.close()
    return {"item_id": iid, "size": f"{w}x{h}", "steps": steps, "elapsed": el}


def job_remix(jid: int, spec: dict, cb) -> dict:
    """Keep a clip's look, change a couple of things: same first frame, edited prompt / seed / length.
    Prompt box empty = reuse the clip's own prompt (owner ask 2026-11-05)."""
    c = sm.db(); it = c.execute("SELECT * FROM items WHERE id=?", (int(spec["item_id"]),)).fetchone(); c.close()
    if not it or it["kind"] != "video":
        raise ValueError("need a video from the library")
    prompt = str(spec.get("prompt") or it["prompt"] or it["caption"] or "").strip()
    if not prompt:
        raise ValueError("this clip has no stored prompt — write what should change")
    if prompt == str(it["prompt"] or "").strip() and not spec.get("seed") and not spec.get("seconds"):
        raise ValueError("nothing to remix: edit the prompt, or give a new seed / length")
    w = int(spec.get("width") or it["width"] or 768)
    h = int(spec.get("height") or it["height"] or 448)
    secs = max(2, min(15, int(spec.get("seconds") or round(float(it["duration"] or 5)))))
    if h >= 700 and secs > 15:
        raise ValueError(f"{w}x{h} at {secs} s exceeds the 15 s H3 window; keep HD remixes ≤15 s")
    seed = int(spec.get("seed") or it["seed"] or 7)
    d = sm.LIB / "remixes"; d.mkdir(exist_ok=True)
    with _h3_lock:
        ensure_mode("fl2va", cb)
        frame = first_frame(Path(it["store_path"]), d / f"{it['sha12']}-first-{w}x{h}.png", w, h)
        cb(0.1)
        part, el = render_i2v(frame, prompt, secs, seed, w, h, d / "parts")
    cb(0.85)
    _sidecar(part, tier="remix", prompt=prompt, caption=f"#{it['id']} remix: {prompt[:60]}", source_item=it["id"], elapsed_s=el, duration=secs)
    with contextlib.closing(sm.db()) as c:
        iid = sm.ingest_file(c, part, project=it["project"] or "remixes", tier="remix",
                             caption=f"#{it['id']} remix: {prompt[:80]}", prompt=prompt,
                             extra={"source_item": it["id"]}); c.commit()
    return {"item_id": iid, "seed": seed, "elapsed": el}


def job_quick_render(jid: int, spec: dict, cb) -> dict:
    """Render a quick natural-language prompt compiled against a show's style bible (ported from Showrunner /api/quick)."""
    out_dir = sm.LIB / "productions" / slugify(spec.get("show_slug") or "quick") / "quick"
    out_dir.mkdir(parents=True, exist_ok=True)
    secs = max(2, min(15, int(spec.get("seconds") or 5)))
    w = max(256, min(1920, int(spec.get("width") or 768)))
    h = max(256, min(1920, int(spec.get("height") or 448)))
    steps = int(spec.get("steps") or (4 if spec.get("turbo", True) else 20))
    seed = int(spec.get("seed") or 7)
    with _h3_lock:
        ensure_mode("fl2va", cb)
        path, el = render_t2va(spec["prompt"], secs, seed, w, h, steps, out_dir)
    _sidecar(path, tier="draft" if steps <= 8 else "full", prompt=spec["prompt"], seed=seed, steps=steps, duration=secs, elapsed_s=el)
    with contextlib.closing(sm.db()) as c:
        iid = sm.ingest_file(c, path, project=spec.get("show_slug") or "quick", tier="draft" if steps <= 8 else "full",
                             caption=f"{spec.get('show_name', 'quick')}: {spec.get('text', '')[:80]}", prompt=spec["prompt"],
                             extra={"show_id": spec.get("show_id"), "quick": True}); c.commit()
    return {"item_id": iid, "elapsed": el, "path": str(path)}


JOB_KINDS = {"episode": job_episode, "retake": job_retake, "recut": job_recut, "extend": job_extend, "describe": job_describe,
             "turnaround": job_turnaround, "finish": job_finish, "ref-test": job_ref_test, "plate": job_plate,
             "enhance": job_enhance, "remix": job_remix, "quick-render": job_quick_render}


# ----------------------------------------------------------------------------- Showrunner-ported agent & story helpers
def resolve_show(c, show_id: int | None = None, show_query: str | None = None):
    if show_id is not None:
        return c.execute("SELECT * FROM shows WHERE id=?", (int(show_id),)).fetchone()
    if not show_query or not str(show_query).strip():
        return c.execute("SELECT * FROM shows ORDER BY id DESC LIMIT 1").fetchone()
    q = str(show_query).strip().lower()
    rows = c.execute("SELECT * FROM shows ORDER BY id DESC").fetchall()
    for s in rows:
        if q in (s["slug"].lower(), s["name"].lower()):
            return s
    hits = [s for s in rows if q in s["name"].lower() or q in s["slug"].lower()]
    return hits[0] if hits else None


def show_context(c, show_id: int | None = None, show_query: str | None = None) -> str | None:
    """Compact show bible context for Telegram/Hermes agents (ported from Showrunner GET /api/context)."""
    s = resolve_show(c, show_id=show_id, show_query=show_query)
    if not s:
        return None
    sd = dict(s)
    places = json.loads(sd.get("places") or "{}")
    cast = [dict(r) for r in c.execute("SELECT * FROM cast WHERE show_id=? ORDER BY name", (s["id"],))]
    cont = [dict(r) for r in c.execute("SELECT * FROM continuity WHERE show_id=? AND active=1 ORDER BY id", (s["id"],))]
    L = [f"SHOW: {sd['name']}" + (f" — {sd['logline']}" if sd.get("logline") else ""),
         f"LOOK: {_style_header(sd)}"]
    if sd.get("camera_style"):
        L.append(f"CAMERA: {sd['camera_style']}")
    if sd.get("avoid"):
        L.append(f"AVOID: {sd['avoid']}")
    if cast:
        L.append("CAST (use this wording exactly):")
        for ch in cast:
            bits = [ch.get("look") or "no description"]
            if ch.get("voice_desc"):
                bits.append(f"voice: {ch['voice_desc']}")
            L.append(f"  {ch['name']} — " + " | ".join(bits))
    if places:
        L.append("PLACES:")
        for k, v in places.items():
            L.append(f"  {k} — {v}")
    vis = [r for r in cont if r.get("visual")]
    if vis:
        L.append("ALWAYS SHOW:")
        L += [f"  - {r['text']}" for r in vis]
    other = [r for r in cont if not r.get("visual")]
    if other:
        L.append("ESTABLISHED (for writing):")
        L += [f"  - [{r['kind']}] {r['text']}" for r in other]
    L += ["", f'TO MAKE A CLIP: POST /api/shows/{s["id"]}/quick {{"text":"<what happens>","seconds":5,"render":true}}']
    return "\n".join(L)


def show_story(c, show_id: int) -> dict | None:
    """Deterministic continuity linter + next-scene suggestions (ported from Showrunner story.py)."""
    s = c.execute("SELECT * FROM shows WHERE id=?", (show_id,)).fetchone()
    if not s:
        return None
    sd = dict(s)
    cast = [dict(r) for r in c.execute("SELECT * FROM cast WHERE show_id=? ORDER BY id", (show_id,))]
    eps = [dict(r) for r in c.execute("SELECT * FROM episodes WHERE show_id=? ORDER BY id", (show_id,))]
    ep_ids = [e["id"] for e in eps]
    shots = []
    if ep_ids:
        ph = ",".join("?" * len(ep_ids))
        for r in c.execute(f"SELECT * FROM shots WHERE episode_id IN ({ph}) ORDER BY episode_id, no", ep_ids):
            d = dict(r); d["cast"] = json.loads(d["cast"] or "[]"); d["lines"] = json.loads(d["lines"] or "[]")
            shots.append(d)
    cont = [dict(r) for r in c.execute("SELECT * FROM continuity WHERE show_id=? AND active=1 ORDER BY id", (show_id,))]
    return {
        "show_id": show_id,
        "suggestions": story_bible.suggestions(sd, cast, eps, shots, cont),
        "ideas": story_bible.next_scene_ideas(sd, cast, cont, shots),
        "continuity": cont,
    }


def _quick_compile(c, show_id: int | None, body: dict) -> dict:
    text = str(body.get("text") or "").strip()
    if not text:
        raise ValueError("text is required — say what happens in the scene")
    s = resolve_show(c, show_id=show_id, show_query=body.get("show"))
    if not s:
        raise ValueError("no such show")
    sd = dict(s)
    sd["places"] = json.loads(sd.get("places") or "{}")
    sd["sound"] = json.loads(sd.get("sound") or "{}")
    sd["plates"] = json.loads(sd.get("plates") or "{}")
    cast_rows = [dict(r) for r in c.execute("SELECT * FROM cast WHERE show_id=? OR show_id IS NULL", (s["id"],))]
    cast_map = {r["name"]: r for r in cast_rows}
    cont = [dict(r) for r in c.execute("SELECT * FROM continuity WHERE show_id=? AND active=1 ORDER BY id", (s["id"],))]
    want = [str(x).lower() for x in (body.get("cast") or [])]
    matched_cast = want if want else [r["name"] for r in cast_rows if story_bible.mentions(r["name"], text)]
    place_key = str(body.get("place") or "").strip()
    if not place_key:
        best, best_k = 0, ""
        for k, desc in sd["places"].items():
            toks = [w for w in re.findall(r"[A-Za-z]{3,}", f"{k} {desc}") if w.lower() not in ("the", "and")]
            hits = sum(1 for w in set(toks) if story_bible.mentions(w, text))
            if hits > best:
                best, best_k = hits, k
        place_key = best_k or next(iter(sd["places"]), "scene")
    lines = []
    if isinstance(body.get("lines"), list):
        lines = [{"who": str(l.get("who", "")).lower(), "text": str(l.get("text", ""))} for l in body["lines"] if isinstance(l, dict)]
    elif isinstance(body.get("dialogue"), str) and body["dialogue"].strip():
        for ln in body["dialogue"].splitlines():
            if ":" in ln:
                who, _, txt = ln.partition(":")
                lines.append({"who": who.strip().lower(), "text": txt.strip()})
    shot = {"no": 1, "place": place_key, "action": text, "props": str(body.get("props") or ""), "cast": matched_cast,
            "lines": lines, "seconds": max(2, min(15, int(body.get("seconds") or body.get("secs") or 5))),
            "shot_size": str(body.get("shot_size") or ""), "camera": str(body.get("camera") or ""), "prompt_override": ""}
    ep_stub = {"show": sd, "cast": cast_map, "continuity": cont, "episode": {"id": 0, "name": "quick"}}
    prompt, parts = compile_shot_prompt(ep_stub, shot)
    res = {"ok": True, "show_id": s["id"], "show": sd["name"], "prompt": prompt, "parts": parts,
           "seconds": shot["seconds"], "seed": int(body.get("seed") or sd.get("style_seed") or 7)}
    if body.get("render"):
        res["job"] = sm.queue_job("quick-render", {
            "show_id": s["id"], "show_slug": sd["slug"], "show_name": sd["name"], "text": text,
            "prompt": prompt, "seconds": shot["seconds"], "seed": res["seed"],
            "width": int(body.get("width") or 768), "height": int(body.get("height") or 448),
            "turbo": bool(body.get("turbo", True)), "steps": body.get("steps"),
        })
    return res


# ----------------------------------------------------------------------------- API (POST; ids and plan text only)
def _run_at(at: str) -> str | None:
    at = (at or "").strip().lower()
    if at in ("", "now", "idle"):
        return None
    hh, mm = (int(x) for x in at.split(":")[:2])
    t = dt.datetime.now().replace(hour=hh, minute=mm, second=0, microsecond=0)
    if t <= dt.datetime.now():
        t += dt.timedelta(days=1)
    return t.isoformat(timespec="seconds")


def api_post(path: str, body: dict) -> dict:
    with contextlib.closing(sm.db()) as c:
        tier = body.get("tier") if body.get("tier") in ("rough", "final") else "rough"
        if path == "/api/episodes":
            plan = body.get("plan") or body
            if not plan.get("shots"):
                raise ValueError("plan.shots is empty")
            show_id, ep_id = create_from_plan(c, plan, allow_raw_still=False)
            res = {"ok": True, "show_id": show_id, "episode_id": ep_id, "board": board_url(ep_id), "shots": len(plan["shots"])}
            if body.get("start"):
                res["job"] = sm.queue_job("episode", {"episode_id": ep_id, "tier": tier, "telegram": str(body.get("telegram") or ""), "deliver": bool(body.get("deliver", True))})
            return res
        if path == "/api/quick":
            return _quick_compile(c, None, body)
        m = re.fullmatch(r"/api/shows/(\d+)/quick", path)
        if m:
            return _quick_compile(c, int(m.group(1)), body)
        m = re.fullmatch(r"/api/shows/(\d+)/edit", path)
        if m:
            sid = int(m.group(1))
            if not c.execute("SELECT 1 FROM shows WHERE id=?", (sid,)).fetchone():
                raise ValueError("no such show")
            cols = {k: str(body[k])[:2000] for k in ("name", "logline", "style", "render_notes", "palette", "camera_style", "music_bible", "soundscape_base", "avoid", "matte_color") if k in body}
            if "style_seed" in body:
                cols["style_seed"] = int(body["style_seed"]) if body["style_seed"] not in ("", None) else None
            if isinstance(body.get("places"), dict):
                cols["places"] = json.dumps(body["places"])
            if isinstance(body.get("sound"), dict):
                cols["sound"] = json.dumps(body["sound"])
            if not cols:
                raise ValueError("nothing to change")
            c.execute("UPDATE shows SET " + ", ".join(f"{k}=?" for k in cols) + " WHERE id=?", (*cols.values(), sid)); c.commit()
            return {"ok": True, "changed": sorted(cols)}
        m = re.fullmatch(r"/api/shows/(\d+)/continuity", path)
        if m:
            sid = int(m.group(1))
            if not c.execute("SELECT 1 FROM shows WHERE id=?", (sid,)).fetchone():
                raise ValueError("no such show")
            if body.get("deactivate_id"):
                c.execute("UPDATE continuity SET active=0 WHERE id=? AND show_id=?", (int(body["deactivate_id"]), sid)); c.commit()
                return {"ok": True}
            txt = str(body.get("text") or "").strip()[:500]
            if not txt:
                raise ValueError("text is required")
            kind = str(body.get("kind") or "fact").strip().lower()
            if kind not in ("fact", "joke", "plot", "relationship", "rule"):
                kind = "fact"
            cid = int(body["cast_id"]) if body.get("cast_id") else None
            mid = c.execute("INSERT INTO continuity(show_id,episode_id,kind,text,visual,cast_id,active,created_at) VALUES (?,?,?,?,?,?,1,?)",
                            (sid, int(body["episode_id"]) if body.get("episode_id") else None, kind, txt, 1 if body.get("visual") else 0, cid, now())).lastrowid
            c.commit()
            return {"ok": True, "id": mid}
        m = re.fullmatch(r"/api/episodes/(\d+)/(render|recut|night|finish|shots|reorder)", path)
        if m:
            ep_id, action = int(m.group(1)), m.group(2)
            if not c.execute("SELECT 1 FROM episodes WHERE id=?", (ep_id,)).fetchone():
                raise ValueError("no such episode")
            if action == "render":
                spec = {"episode_id": ep_id, "tier": tier, "only": [int(x) for x in body.get("only") or []], "mode": body.get("mode") or None,
                        "telegram": str(body.get("telegram") or ""), "deliver": bool(body.get("deliver", True)),
                        "seed_offset": int(body.get("seed_offset") or 0), "reseed": bool(body.get("reseed", False)),
                        "assemble": bool(body.get("assemble", True)), "restore_mode": bool(body.get("restore_mode", True))}
                if "continuity" in body:
                    spec["continuity"] = bool(body["continuity"])
                if "xfade" in body:
                    spec["xfade"] = max(0.0, min(2.0, float(body["xfade"])))
                if "hard_cut" in body:
                    spec["hard_cut"] = bool(body["hard_cut"])
                return {"job": sm.queue_job("episode", spec)}
            if action == "recut":
                spec = {"episode_id": ep_id, "tier": tier}
                if "xfade" in body:
                    spec["xfade"] = max(0.0, min(2.0, float(body["xfade"])))
                if "hard_cut" in body:
                    spec["hard_cut"] = bool(body["hard_cut"])
                return {"job": sm.queue_job("recut", spec)}
            if action == "night":
                run_at = _run_at(str(body.get("at") or "23:00"))
                return {"job": sm.queue_job("episode", {"episode_id": ep_id, "tier": tier, "telegram": str(body.get("telegram") or ""), "night": True, "reseed": bool(body.get("reseed", False))}, run_at=run_at), "run_at": run_at or "now"}
            if action == "finish":
                return {"job": sm.queue_job("finish", {"episode_id": ep_id, "tier": tier, **{k: body.get(k) for k in ("title", "subtitle", "music_item", "mix", "captions", "size", "burn_captions") if body.get(k) is not None}})}
            if action == "shots":
                nxt = (c.execute("SELECT coalesce(max(no), 0) FROM shots WHERE episode_id=?", (ep_id,)).fetchone()[0] or 0) + 1
                secs = max(2, min(15, int(body.get("seconds") or 5)))
                cast_list = [str(x).strip().lower() for x in (body.get("cast") or []) if str(x).strip()]
                lines = [{"who": str(l.get("who", "")).lower(), "text": str(l.get("text", ""))} for l in (body.get("lines") or []) if isinstance(l, dict)]
                sid = c.execute("INSERT INTO shots(episode_id,no,place,action,props,cast,lines,seconds,still,shot_size,camera,scene_id,block_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                (ep_id, nxt, str(body.get("place") or "")[:120], str(body.get("action") or "")[:2000], str(body.get("props") or "")[:500],
                                 json.dumps(cast_list), json.dumps(lines), secs, "", str(body.get("shot_size") or "")[:60],
                                 str(body.get("camera") or "")[:200], str(body.get("scene_id") or "")[:60], str(body.get("block_id") or "")[:60])).lastrowid
                c.commit()
                return {"ok": True, "shot_id": sid, "no": nxt}
            if action == "reorder":
                order = [int(x) for x in (body.get("order") or []) if str(x).isdigit()]
                mine = [r["id"] for r in c.execute("SELECT id FROM shots WHERE episode_id=? ORDER BY no", (ep_id,))]
                keep = [sid for sid in order if sid in mine] + [sid for sid in mine if sid not in order]
                # Shift to negative numbers first to satisfy UNIQUE(episode_id, no)
                for idx, sid in enumerate(keep, 1):
                    c.execute("UPDATE shots SET no=? WHERE id=?", (-idx, sid))
                for idx, sid in enumerate(keep, 1):
                    c.execute("UPDATE shots SET no=? WHERE id=?", (idx, sid))
                c.commit()
                return {"ok": True, "order": keep}
        m = re.fullmatch(r"/api/shots/(\d+)/(retake|duplicate|delete|compile)", path)
        if m:
            sid, action = int(m.group(1)), m.group(2)
            if action == "retake":
                mode = str(body.get("mode") or "").strip()
                if mode and mode not in ("t2va", "ref") and not re.fullmatch(r"(i2v|i2v-last):\d+", mode):
                    raise ValueError("mode must be t2va, ref, i2v:<take_id>, or i2v-last:<take_id>")
                spec = {"shot_id": sid, "tier": tier, "mode": mode, "restore_mode": bool(body.get("restore_mode", True))}
                if body.get("seed"):
                    spec["seed"] = int(body["seed"])
                if body.get("prompt"):
                    spec["prompt"] = str(body["prompt"])[:6000]
                return {"job": sm.queue_job("retake", spec)}
            sh_row = c.execute("SELECT * FROM shots WHERE id=?", (sid,)).fetchone()
            if not sh_row:
                raise ValueError("no such shot")
            if action == "compile":
                ep = _ep(c, sh_row["episode_id"])
                shot = next(s for s in ep["shots"] if s["id"] == sid)
                prompt, parts = compile_shot_prompt(ep, shot, mode=str(body.get("mode") or "t2va"))
                return {"ok": True, "prompt": prompt, "parts": parts, "seconds": shot["seconds"]}
            if action == "duplicate":
                nxt = (c.execute("SELECT coalesce(max(no), 0) FROM shots WHERE episode_id=?", (sh_row["episode_id"],)).fetchone()[0] or 0) + 1
                new_id = c.execute("""INSERT INTO shots(episode_id,no,place,action,props,cast,lines,seconds,still,prompt_override,shot_size,camera,scene_id,block_id)
                                      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                                   (sh_row["episode_id"], nxt, sh_row["place"], sh_row["action"], sh_row["props"], sh_row["cast"], sh_row["lines"],
                                    sh_row["seconds"], sh_row["still"], sh_row["prompt_override"], sh_row["shot_size"], sh_row["camera"],
                                    sh_row["scene_id"], sh_row["block_id"])).lastrowid
                c.commit()
                return {"ok": True, "shot_id": new_id, "no": nxt}
            if action == "delete":
                c.execute("DELETE FROM takes WHERE shot_id=?", (sid,))
                c.execute("DELETE FROM shots WHERE id=?", (sid,))
                c.commit()
                return {"ok": True}
        m = re.fullmatch(r"/api/shots/(\d+)", path)
        if m:
            cols = {k: str(body[k])[:6000] for k in ("place", "action", "props", "prompt_override", "shot_size", "camera", "scene_id", "block_id") if k in body}
            if "still_item" in body:
                if body["still_item"] in (None, "", 0):
                    cols["still"] = ""
                else:
                    it = c.execute("SELECT store_path FROM items WHERE id=? AND kind='image'", (int(body["still_item"]),)).fetchone()
                    if not it:
                        raise ValueError("still_item must be a library image id")
                    cols["still"] = it["store_path"]
            elif "still" in body:
                raise ValueError("use still_item (library image id) instead of a raw filesystem still path")
            if "seconds" in body:
                cols["seconds"] = max(2, min(15, int(body["seconds"])))
            if "cast" in body:
                cols["cast"] = json.dumps([str(x).lower() for x in body["cast"]])
            if "lines" in body:
                cols["lines"] = json.dumps([{"who": str(l.get("who", "")).lower(), "text": str(l.get("text", ""))} for l in body["lines"]])
            if not cols:
                raise ValueError("nothing to change")
            c.execute("UPDATE shots SET " + ", ".join(f"{k}=?" for k in cols) + " WHERE id=?", (*cols.values(), int(m.group(1)))); c.commit()
            return {"ok": True, "changed": sorted(cols)}
        m = re.fullmatch(r"/api/takes/(\d+)/verdict", path)
        if m:
            v = str(body.get("verdict") or "")
            if v not in ("circled", "good", "no_good", ""):
                raise ValueError("verdict: circled | good | no_good | ''")
            t = c.execute("SELECT shot_id, tier FROM takes WHERE id=?", (int(m.group(1)),)).fetchone()
            if not t:
                raise ValueError("no such take")
            if v == "circled":
                c.execute("UPDATE takes SET verdict='good' WHERE shot_id=? AND tier=? AND verdict='circled'", (t["shot_id"], t["tier"]))
            c.execute("UPDATE takes SET verdict=? WHERE id=?", (v, int(m.group(1)))); c.commit()
            return {"ok": True}
        m = re.fullmatch(r"/api/items/(\d+)/extend", path)
        if m:
            return {"job": sm.queue_job("extend", {"item_id": int(m.group(1)), "seconds": max(2, min(15, int(body.get("seconds") or 5))), "prompt": str(body.get("prompt") or ""), "seed": body.get("seed")})}
        m = re.fullmatch(r"/api/items/(\d+)/enhance", path)
        if m:
            return {"job": sm.queue_job("enhance", {"item_id": int(m.group(1)), "seed": body.get("seed")})}
        m = re.fullmatch(r"/api/items/(\d+)/remix", path)
        if m:
            return {"job": sm.queue_job("remix", {"item_id": int(m.group(1)), **{k: body[k] for k in ("prompt", "seconds", "width", "height", "seed") if body.get(k) is not None}})}
        m = re.fullmatch(r"/api/items/(\d+)/describe", path)
        if m:
            it = c.execute("SELECT * FROM items WHERE id=?", (int(m.group(1)),)).fetchone()
            if not it:
                raise ValueError("no such item")
            return {"ok": True, "vision": describe_item(c, it)}
        m = re.fullmatch(r"/api/shows/(\d+)/plate", path)
        if m:
            if not body.get("place"):
                raise ValueError("place?")
            return {"job": sm.queue_job("plate", {"show_id": int(m.group(1)), "place": str(body["place"]), **{k: body[k] for k in ("seed", "seconds", "steps") if k in body}})}
        if path == "/api/describe":
            return {"job": sm.queue_job("describe", {"limit": max(1, min(200, int(body.get("limit") or 50)))})}
        if path == "/api/ref-test":
            if not body.get("prompt"):
                raise ValueError("prompt?")
            if body.get("image") or body.get("audio"):
                raise ValueError("use cast_id / item_id / audio_item_id instead of raw filesystem paths")
            return {"job": sm.queue_job("ref-test", {k: body.get(k) for k in ("cast_id", "item_id", "audio_item_id", "prompt", "seconds", "seed", "width", "height", "turbo") if body.get(k) is not None})}
        m = re.fullmatch(r"/api/cast/(\d+)/(turnaround|look|edit)", path)
        if m:
            cid, action = int(m.group(1)), m.group(2)
            if not c.execute("SELECT 1 FROM cast WHERE id=?", (cid,)).fetchone():
                raise ValueError("no such character")
            if action == "turnaround":
                return {"job": sm.queue_job("turnaround", {"cast_id": cid, **{k: body[k] for k in ("look", "seed", "seconds", "steps") if k in body}})}
            if action == "look":
                ref = set_look_from_item(c, cid, int(body["item_id"]), body.get("at"))
                return {"ok": True, "ref": str(ref)}
            cols = {k: str(body[k])[:2000] for k in ("look", "voice_desc") if k in body}
            if "show_id" in body:
                cols["show_id"] = int(body["show_id"])
            if not cols:
                raise ValueError("nothing to change")
            c.execute("UPDATE cast SET " + ", ".join(f"{k}=?" for k in cols) + " WHERE id=?", (*cols.values(), cid)); c.commit()
            return {"ok": True}
        raise ValueError("unknown route")


# ----------------------------------------------------------------------------- web
def board_url(ep_id: int) -> str:
    base = (sm.load_config().get("https_base") or os.environ.get("SPARK_MEDIA_BASE_URL", "http://127.0.0.1:8120")).rstrip("/")
    return f"{base}/episode/{ep_id}"


BOARD_JS = r"""
async function post(u,b){const r=await fetch(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b||{})});const j=await r.json().catch(()=>({error:'HTTP '+r.status}));if(!r.ok&&!j.error)j.error='HTTP '+r.status;return j}
function go(j){if(j.job){location.href='/job/'+j.job}else if(window.smNote)smNote(j.error||'Request failed')}
document.addEventListener('DOMContentLoaded',()=>{
 document.querySelectorAll('[data-verdict]').forEach(b=>b.onclick=async e=>{e.preventDefault();const j=await post('/api/takes/'+b.dataset.take+'/verdict',{verdict:b.dataset.verdict});if(j.ok)location.reload();else smNote(j.error||'failed')});
 document.querySelectorAll('[data-redo]').forEach(b=>b.onclick=async e=>{e.preventDefault();go(await post('/api/shots/'+b.dataset.redo+'/retake',{tier:b.dataset.tier||'rough',mode:b.dataset.mode||''}))});
 document.querySelectorAll('[data-edit]').forEach(b=>b.onclick=e=>{e.preventDefault();const p=document.getElementById('editPanel-'+b.dataset.edit);if(p)p.style.display=p.style.display==='block'?'none':'block'});
 document.querySelectorAll('.editGo').forEach(b=>b.onclick=async e=>{e.preventDefault();const sid=b.dataset.sid;const ta=document.getElementById('editTxt-'+sid);const pr=ta?ta.value.trim():'';if(!pr){smNote('Prompt cannot be empty');return}go(await post('/api/shots/'+sid+'/retake',{tier:b.dataset.tier||'rough',prompt:pr}))});
 document.querySelectorAll('[data-dup]').forEach(b=>b.onclick=async e=>{e.preventDefault();const j=await post('/api/shots/'+b.dataset.dup+'/duplicate',{});if(j.ok)location.reload();else smNote(j.error||'failed')});
 document.querySelectorAll('[data-del]').forEach(b=>b.onclick=async e=>{e.preventDefault();const j=await post('/api/shots/'+b.dataset.del+'/delete',{});if(j.ok)location.reload();else smNote(j.error||'failed')});
 document.querySelectorAll('[data-move]').forEach(b=>b.onclick=async e=>{e.preventDefault();const ids=[...document.querySelectorAll('.shot[data-sid]')].map(x=>+x.dataset.sid);const i=ids.indexOf(+b.dataset.sid);const d=+b.dataset.move;if(i+d<0||i+d>=ids.length)return;[ids[i],ids[i+d]]=[ids[i+d],ids[i]];const j=await post('/api/episodes/'+b.dataset.ep+'/reorder',{order:ids});if(j.ok)location.reload();else smNote(j.error||'failed')});
 document.querySelectorAll('[data-final]').forEach(b=>b.onclick=async e=>{e.preventDefault();go(await post('/api/shots/'+b.dataset.shot+'/retake',{tier:'final',mode:'i2v:'+b.dataset.final}))});
 document.querySelectorAll('[data-ep]').forEach(b=>b.onclick=async e=>{e.preventDefault();const a=b.dataset.ep.split(':');
  if(a[1]==='night'){const p=document.getElementById('nightPanel');if(p)p.style.display=p.style.display==='block'?'none':'block';return}
  if(a[1]==='finish'){const p=document.getElementById('finishPanel');if(p)p.style.display=p.style.display==='block'?'none':'block';return}
  const body={};if(a[1]==='render'||a[1]==='recut'){body.tier=a[2]}if(a[3]==='reseed'){body.reseed=true}
  const j=await post('/api/episodes/'+a[0]+'/'+a[1],body);if(j.job)location.href='/job/'+j.job;else if(j.ok)location.reload();else smNote(j.error||'failed')});
 const nf=document.getElementById('nightForm');if(nf)nf.onsubmit=async e=>{e.preventDefault();go(await post('/api/episodes/'+nf.dataset.ep+'/night',{at:nf.at.value||'23:00',tier:nf.tier.value||'final'}))};
 const ff=document.getElementById('finishForm');if(ff)ff.onsubmit=async e=>{e.preventDefault();const b={mix:ff.mix.value||'dialogue',captions:ff.captions.checked};if(ff.music.value.trim())b.music_item=+ff.music.value.trim();go(await post('/api/episodes/'+ff.dataset.ep+'/finish',b))};
 const af=document.getElementById('addShotForm');if(af)af.onsubmit=async e=>{e.preventDefault();const j=await post('/api/episodes/'+af.dataset.ep+'/shots',{place:af.place.value.trim(),action:af.action.value.trim(),camera:af.camera.value.trim(),seconds:+af.seconds.value||5,cast:af.cast.value.split(',').map(x=>x.trim()).filter(Boolean)});if(j.ok)location.reload();else smNote(j.error||'failed')};
 const cf=document.getElementById('contForm');if(cf)cf.onsubmit=async e=>{e.preventDefault();const j=await post('/api/shows/'+cf.dataset.show+'/continuity',{kind:cf.kind.value,text:cf.text.value.trim(),visual:cf.visual.checked});if(j.ok)location.reload();else smNote(j.error||'failed')};
 const st=document.getElementById('epstatus');if(st&&st.dataset.live==='1'){setInterval(async()=>{try{const r=await fetch('/api/episodes/'+st.dataset.ep+'/status');const j=await r.json();st.textContent=j.text;if(j.done)location.reload()}catch(err){}},5000)}
});
"""


def render_shows(c) -> str:
    rows = c.execute("SELECT s.*, (SELECT count(*) FROM episodes e WHERE e.show_id=s.id) AS n FROM shows s ORDER BY s.id DESC").fetchall()
    cards = "".join(f'<a class="ccard" href="/show/{r["id"]}"><div class="noimg" style="aspect-ratio:16/9">🎬</div><div><b>{html.escape(r["name"])}</b><br><span class="mut">{r["n"]} episode{"s" if r["n"] != 1 else ""}</span></div></a>' for r in rows)
    body = (f'<div class="detail"><div class="nav"><a class="btn" href="/">⌂ Home</a><a class="btn" href="/cast">🎭 Cast</a></div><h2 style="margin:6px 0">Shows</h2>'
            f'<p class="mut">A show holds your style bible, continuity memory, places, sounds, and cast. An episode is a shot list; every shot renders as takes you can circle, redo, reorder, and cut.</p>'
            f'<div class="ccards">{cards or "<p class=mut>No shows yet. Orch makes one from Telegram, or POST a plan to /api/episodes.</p>"}</div></div>')
    return sm.page("Spark Media · Shows", body)


def render_show(c, show_id: int) -> str | None:
    s = c.execute("SELECT * FROM shows WHERE id=?", (show_id,)).fetchone()
    if not s:
        return None
    sd = dict(s)
    eps = c.execute("SELECT * FROM episodes WHERE show_id=? ORDER BY id", (show_id,)).fetchall()
    cast = c.execute("SELECT * FROM cast WHERE show_id=? ORDER BY id", (show_id,)).fetchall()
    ep_rows = []
    for e in eps:
        links = []
        if e["cut_item"]:
            links.append(f'<a class="sbtn" href="/item/{e["cut_item"]}">▶ rough cut</a>')
        if e["final_item"]:
            links.append(f'<a class="sbtn" href="/item/{e["final_item"]}">▶ final cut</a>')
        if e["finish_item"]:
            links.append(f'<a class="sbtn" href="/item/{e["finish_item"]}">🎞 finished</a>')
        ep_rows.append(
            f'<div class="row" style="grid-template-columns:1fr"><div><a href="/episode/{e["id"]}" style="color:var(--fg);font-size:16px;font-weight:600">{html.escape(e["code"] + " " if e["code"] else "")}{html.escape(e["name"])}</a>'
            f'<div class="ttl">{html.escape(e["status"])} · rough {html.escape(str(e["size"]))} · final {html.escape(str(e["final_size"]))} · {c.execute("SELECT count(*) FROM shots WHERE episode_id=?", (e["id"],)).fetchone()[0]} shots</div>'
            + (f'<div class="ctl">{"".join(links)}</div>' if links else "") + "</div></div>"
        )
    cast_cards = []
    for ch in cast:
        ref = bool(ch["ref_path"]) and Path(ch["ref_path"]).exists()
        img = f'<img src="/castref/{ch["id"]}.png?{int(time.time())}" alt="">' if ref else '<div class="noimg">no reference yet</div>'
        cast_cards.append(f'<a class="ccard" href="/cast/{ch["id"]}">{img}<div><b>{html.escape(ch["name"])}</b><br>'
                          f'<span class="mut">{"📷 reference" if ref else "no reference"} · {"🗣 voice" if ch["voice_ok"] else "no voice"}</span></div></a>')
    st = show_story(c, show_id) or {}
    sugg = st.get("suggestions") or {}
    warns = "".join(f'<li>⚠ {html.escape(w["text"])}</li>' for w in (sugg.get("warnings") or []))
    cont_rows = "".join(f'<li><b>[{html.escape(r["kind"])}]</b> {"👁 " if r["visual"] else ""}{html.escape(r["text"])}</li>' for r in (st.get("continuity") or []))
    bible_bits = [f"{k}: {sd[k]}" for k in ("logline", "palette", "camera_style", "render_notes", "avoid") if sd.get(k)]
    body = (f'<div class="detail"><div class="nav"><a class="btn" href="/">⌂ Home</a><a class="btn" href="/shows">🎬 Shows</a><a class="btn" href="/cast">🎭 Cast</a><a class="btn" href="/api/shows/{show_id}/context">📋 Agent context</a></div>'
            f'<h2 style="margin:6px 0">{html.escape(sd["name"])}</h2><p class="mut">{html.escape(sd["style"][:400])}</p>'
            + (f'<p class="mut" style="font-size:13px">{html.escape(" · ".join(bible_bits))}</p>' if bible_bits else "")
            + f'<h3>Episodes</h3><div class="rows">{"".join(ep_rows) or "<p class=mut>none yet</p>"}</div>'
            f'<h3>Cast</h3><p class="mut">A reference still keeps a face consistent across final shots. Make a turnaround on the character page or pin a frame from any clip.</p><div class="ccards">{"".join(cast_cards) or "<p class=mut>no cast yet</p>"}</div>'
            f'<h3>Series Memory &amp; Continuity</h3>'
            + (f'<ul class="mut">{warns}</ul>' if warns else "")
            + f'<ul>{cont_rows or "<li class=mut>No continuity rules yet.</li>"}</ul>'
            f'<form id="contForm" data-show="{show_id}" class="opts"><label>Kind<select name="kind"><option value="fact">fact</option><option value="rule">rule</option><option value="joke">joke</option><option value="plot">plot</option><option value="relationship">relationship</option></select></label>'
            f'<label>Memory<input name="text" required placeholder="e.g. scar over left eye since ep2"></label>'
            f'<label>Inject into H3 prompts?<span><input type="checkbox" name="visual"> visual rule</span></label>'
            f'<div><button class="btn primary" type="submit">＋ Add memory</button></div></form></div><script>{BOARD_JS}</script>')
    return sm.page(f"Spark Media · {sd['name']}", body)


def render_board(c, ep_id: int) -> str | None:
    ep = load_episode(c, ep_id)
    if not ep:
        return None
    e = ep["episode"]
    live = e["status"].startswith("rendering")
    prog = {}
    try:
        prog = json.loads(e["notes"]) if e["notes"].startswith("{") else {}
    except json.JSONDecodeError:
        prog = {}
    status_txt = e["status"] + (f" · shot {prog.get('shot')} · {prog.get('progress')}/{prog.get('total')} · ~{prog.get('eta_min')} min left" if live and prog else "")
    n_rough = sum(1 for s in ep["shots"] if chosen_take(s, "rough")); n_final = sum(1 for s in ep["shots"] if chosen_take(s, "final"))
    n_up = sum(1 for s in ep["shots"] if needs_upstream(s, "rough"))
    top = (f'<div class="nav"><a class="btn" href="/show/{ep["show"]["id"]}">‹ {html.escape(ep["show"]["name"])}</a><a class="btn" href="/">⌂ Home</a></div>'
           f'<h2 style="margin:6px 0">{html.escape((e["code"] + " · ") if e["code"] else "")}{html.escape(e["name"])}</h2>'
           f'<p class="mut">status: <b id="epstatus" data-ep="{e["id"]}" data-live="{1 if live else 0}">{html.escape(status_txt)}</b> · {len(ep["shots"])} shots · rough takes on {n_rough}, final on {n_final}'
           + (f' · <b style="color:#ff9e64">⚠ {n_up} need upstream fix</b>' if n_up else "")
           + f' · rough {html.escape(str(e["size"]))} Turbo · final {html.escape(str(e["final_size"]))} full steps with reference pictures</p>'
           f'<div class="ctl" style="display:flex;gap:6px;flex-wrap:wrap;margin:8px 0">'
           + (f'<a class="btn primary" href="/item/{e["cut_item"]}">▶ Rough cut</a>' if e["cut_item"] else "") + (f'<a class="btn primary" href="/item/{e["final_item"]}">▶ Final cut</a>' if e["final_item"] else "")
           + (f'<a class="btn" href="/item/{e["finish_item"]}">🎞 Finished film</a>' if e["finish_item"] else "") + (f'<a class="btn" href="/item/{e["reel_item"]}">📼 Dailies reel</a>' if e["reel_item"] else "")
           + (f'<a class="btn" href="/episode/{e["id"]}/notes">📝 Notes</a>' if e["notes"] and not e["notes"].startswith("{") else "")
           + f'<a class="btn" href="/episode/{e["id"]}/exports">⤓ Resolve / EDL</a></div>'
           f'<div class="ctl" style="display:flex;gap:6px;flex-wrap:wrap;margin:4px 0 12px">'
           f'<button class="sbtn" data-ep="{e["id"]}:render:rough">🎬 Render rough (missing shots)</button>'
           f'<button class="sbtn" data-ep="{e["id"]}:render:rough:reseed">🔁 Re-seed rough (override 3-fail cap)</button>'
           f'<button class="sbtn" data-ep="{e["id"]}:render:final">✨ Render final (all shots, references)</button>'
           f'<button class="sbtn" data-ep="{e["id"]}:recut:rough">✂ Re-cut rough</button><button class="sbtn" data-ep="{e["id"]}:recut:final">✂ Re-cut final</button>'
           f'<button class="sbtn" data-ep="{e["id"]}:night:final">🌙 Night shift</button><button class="sbtn" data-ep="{e["id"]}:finish">🎞 Finish (title, music, captions)</button></div>'
           f'<div id="nightPanel" style="display:none;background:var(--card);border-radius:10px;padding:10px;margin:8px 0"><form id="nightForm" data-ep="{e["id"]}" style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">'
           f'<label>Start at (HH:MM or now) <input name="at" value="23:00" style="width:90px"></label><label>Tier <select name="tier"><option value="final">final</option><option value="rough">rough</option></select></label><button class="btn primary" type="submit" style="margin:0">Schedule</button></form></div>'
           f'<div id="finishPanel" style="display:none;background:var(--card);border-radius:10px;padding:10px;margin:8px 0"><form id="finishForm" data-ep="{e["id"]}" style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">'
           f'<label>Music item # <input name="music" type="number" placeholder="optional" style="width:100px"></label>'
           f'<label>Mix <select name="mix"><option value="dialogue">dialogue</option><option value="balanced">balanced</option><option value="music">music</option></select></label>'
           f'<label><input name="captions" type="checkbox" checked> burn captions</label><button class="btn primary" type="submit" style="margin:0">Run finish</button></form></div>')
    rows = []
    for s in ep["shots"]:
        ch = chosen_take(s)
        thumb = f'<a href="/item/{ch["item_id"]}"><img src="/thumb/{sm_sha(c, ch["item_id"])}.jpg" alt=""></a>' if ch and ch.get("item_id") else '<div class="noimg" style="aspect-ratio:16/9;width:96px">—</div>'
        lines = " ".join(f'<i>{html.escape(l["who"])}:</i> “{html.escape(l["text"])}”' for l in s["lines"])
        up_flag = ' <span style="background:#5a2d0c;color:#ffbe76;padding:2px 6px;border-radius:6px;font-size:12px">⚠ Needs upstream fix</span>' if needs_upstream(s, "rough") else ""
        takes = []
        for t in s["takes"]:
            q = t["qa"]
            if not t.get("path"):
                takes.append(f'<div class="take bad">seed {t["seed"]} · render failed: {html.escape(", ".join(q.get("reasons", []))[:80])}</div>'); continue
            v = t["verdict"] if t["verdict"] in ("circled", "good", "no_good") else ""
            badge = {"circled": "◉ circled", "good": "✓ good", "no_good": "✗ no good"}.get(v, "unchecked")
            sha = sm_sha(c, t["item_id"]) if t.get("item_id") else ""
            takes.append(f'<div class="take {html.escape(v)}"><a href="/item/{t["item_id"]}"><img src="/thumb/{sha}.jpg" alt=""></a><div><div class="ttl">{html.escape(t["tier"])} · seed {t["seed"]} · {html.escape(t["mode"])} · {t["elapsed"] or 0:.0f} s · <b>{badge}</b>'
                         + (f' · line {q.get("score")}' if "score" in q and s["lines"] else "") + (f'<br><span class="mut">heard: {html.escape((q.get("heard") or "")[:90])}</span>' if q.get("heard") else "")
                         + (f'<br><span class="mut">{html.escape(", ".join(q.get("reasons", [])))}</span>' if q.get("reasons") else "")
                         + f'</div><div class="ctl"><button class="sbtn" data-take="{t["id"]}" data-verdict="circled">◉ Circle</button><button class="sbtn" data-take="{t["id"]}" data-verdict="no_good">✗ No good</button>'
                         + (f'<button class="sbtn" data-shot="{s["id"]}" data-final="{t["id"]}">✨ Final from this frame</button>' if t["tier"] == "rough" else "") + '</div></div></div>')
        cur_prompt = s["prompt_override"] or official_prompt(ep, s)
        cam_meta = " · ".join(x for x in (s.get("shot_size"), s.get("camera")) if x)
        rows.append(f'<div class="shot" id="shot{s["no"]}" data-sid="{s["id"]}"><div class="head">{thumb}<div><b>Shot {s["no"]}</b> · {html.escape(s["place"])} · {s["seconds"]} s{up_flag}'
                    + (f' · <span class="mut">{html.escape(cam_meta)}</span>' if cam_meta else "")
                    + f'<br>{html.escape(s["action"])}'
                    + (f'<br><span class="mut">{lines}</span>' if lines else "") + (f'<br><span class="mut">cast: {html.escape(", ".join(s["cast"]))}</span>' if s["cast"] else "")
                    + f'<div class="ctl"><button class="sbtn" data-redo="{s["id"]}" data-tier="rough">🔁 Redo rough</button>'
                    f'<button class="sbtn" data-edit="{s["id"]}">✎ Edit prompt &amp; redo</button>'
                    f'<button class="sbtn" data-redo="{s["id"]}" data-tier="final" data-mode="ref">✨ Final (references)</button>'
                    f'<button class="sbtn" data-dup="{s["id"]}">⧉ Dup</button>'
                    f'<button class="sbtn" data-move="-1" data-sid="{s["id"]}" data-ep="{e["id"]}">↑</button>'
                    f'<button class="sbtn" data-move="1" data-sid="{s["id"]}" data-ep="{e["id"]}">↓</button>'
                    f'<button class="sbtn danger" data-del="{s["id"]}">✕</button></div>'
                    f'<div id="editPanel-{s["id"]}" style="display:none;margin-top:8px"><textarea id="editTxt-{s["id"]}" rows="5">{html.escape(cur_prompt)}</textarea>'
                    f'<button class="btn primary editGo" data-sid="{s["id"]}" data-tier="rough">Save prompt &amp; render rough</button> '
                    f'<button class="btn editGo" data-sid="{s["id"]}" data-tier="final">Save prompt &amp; render final</button></div>'
                    f'</div></div><div class="takes">{"".join(takes) or "<span class=mut>no takes yet</span>"}</div></div>')
    add_form = (f'<form id="addShotForm" data-ep="{e["id"]}" class="opts" style="margin-top:14px">'
                f'<label>Place<input name="place" placeholder="e.g. driveway"></label>'
                f'<label>Action<input name="action" required placeholder="What happens in this shot"></label>'
                f'<label>Camera<input name="camera" placeholder="e.g. slow push-in, low angle"></label>'
                f'<label>Cast (comma-separated)<input name="cast" placeholder="milo, june"></label>'
                f'<label>Seconds<input name="seconds" type="number" min="2" max="15" value="5"></label>'
                f'<div><button class="btn primary" type="submit">＋ Add shot</button></div></form>')
    css = ("<style>.detail .sbtn,.detail .btn{min-height:44px;display:inline-flex;align-items:center}.shot{background:var(--card);border-radius:10px;padding:10px;margin:8px 0}.shot .head{display:grid;grid-template-columns:96px 1fr;gap:10px}.shot .head img{width:96px;aspect-ratio:16/9;object-fit:cover;border-radius:6px;background:#000}"
           ".takes{display:flex;flex-direction:column;gap:6px;margin-top:8px}.take{display:grid;grid-template-columns:120px 1fr;gap:8px;background:#0b0d11;border-radius:8px;padding:6px;border-left:4px solid #2a2f3a}.take img{width:120px;aspect-ratio:16/9;object-fit:cover;border-radius:6px;background:#000}"
           ".take.good{border-left-color:#2E7D4F}.take.circled{border-left-color:var(--acc)}.take.no_good{border-left-color:#E05A5A}.take.bad{border-left-color:#E05A5A;grid-template-columns:1fr;color:var(--mut)}@media(max-width:480px){.take{grid-template-columns:1fr}.take img{width:100%}}</style>")
    return sm.page(f"Spark Media · {e['name']}", f'<div class="detail">{top}{"".join(rows)}{add_form}</div>{css}<script>{BOARD_JS}</script>')


def sm_sha(c, item_id) -> str:
    r = c.execute("SELECT sha12 FROM items WHERE id=?", (item_id,)).fetchone() if item_id else None
    return r["sha12"] if r else "000000000000"


def render_notes(c, ep_id: int) -> str | None:
    ep = load_episode(c, ep_id)
    if not ep:
        return None
    notes = ep["episode"]["notes"] if not ep["episode"]["notes"].startswith("{") else "(a render is running; notes come when it ends)"
    return sm.page("Notes", f'<div class="detail"><div class="nav"><a class="btn" href="/episode/{ep_id}">‹ Board</a></div><pre class="prompt">{html.escape(notes)}</pre></div>')


def render_exports(c, ep_id: int) -> str | None:
    ep = load_episode(c, ep_id)
    if not ep:
        return None
    d = exports_dir(ep)
    files = sorted(p for p in d.iterdir() if p.is_file())
    items = "".join(f'<li><a href="/export/{ep_id}/{html.escape(p.name)}">{html.escape(p.name)}</a> <span class="mut">{p.stat().st_size / 1e3:.0f} kB</span></li>' for p in files)
    return sm.page("Exports", f'<div class="detail"><div class="nav"><a class="btn" href="/episode/{ep_id}">‹ Board</a></div><h3>Exports</h3>'
                   f'<p class="mut">FCPXML: in DaVinci Resolve, File → Import → Timeline (the clips are referenced at their library paths). EDL: CMX3600, one event per shot.</p><ul>{items or "<li class=mut>none yet: cut the episode first</li>"}</ul></div>')


def episode_status(c, ep_id: int) -> dict:
    e = c.execute("SELECT status, notes, job_id FROM episodes WHERE id=?", (ep_id,)).fetchone()
    if not e:
        return {"error": "no such episode"}
    live = e["status"].startswith("rendering")
    try:
        prog = json.loads(e["notes"]) if e["notes"].startswith("{") else {}
    except json.JSONDecodeError:
        prog = {}
    text = e["status"] + (f" · shot {prog.get('shot')} · {prog.get('progress')}/{prog.get('total')} · ~{prog.get('eta_min')} min left" if live and prog else "")
    return {"status": e["status"], "text": text, "done": not live, "progress": prog}


# ----------------------------------------------------------------------------- import of a manifest-based run (episode_rough.py)
def import_manifest(c, plan_path: Path, manifest_path: Path, cut_path: Path | None = None) -> int:
    plan = json.loads(plan_path.read_text()); man = json.loads(manifest_path.read_text())
    plan.setdefault("episode", {"code": re.search(r"EP\d+", plan.get("name", "")).group(0) if re.search(r"EP\d+", plan.get("name", "")) else "", "name": plan.get("name", "Episode").split(" — ", 1)[-1].replace(" (rough)", ""),
                                "size": plan.get("size"), "seed_base": plan.get("seed_base"), "turbo": plan.get("turbo", True), "retakes": plan.get("retakes", 1)})
    plan.setdefault("show", {"name": plan.get("name", "Show").split(" — ")[0], "style": plan.get("style", ""), "places": plan.get("places", {}), "sound": plan.get("sound", {}), "cast": plan.get("cast", {})})
    show_id, ep_id = create_from_plan(c, plan)
    ep = _ep(c, ep_id)
    for s in ep["shots"]:
        m = man.get(str(s["no"]))
        if not m:
            continue
        for i, tk in enumerate(m.get("takes", [])):
            q = tk.get("qa", {}); q.setdefault("reasons", [] if q.get("ok") else ["failed the check"])
            p = Path(tk["path"]) if tk.get("path") else None
            tid = add_take(c, s, "rough", tk.get("seed"), p if p and p.exists() else None, m.get("prompt", ""), "still" if s.get("still") else "t2va", tk.get("elapsed", 0), q, ep)
            if m.get("chosen") == i and q.get("ok"):
                c.execute("UPDATE takes SET verdict='good' WHERE id=?", (tid,))
    if cut_path and cut_path.exists():
        item = sm.ingest_file(c, cut_path, project=ep["show"]["slug"], tier="rough-cut", caption=f"{ep['episode']['name']} — rough cut", extra={"episode_id": ep_id})
        c.execute("UPDATE episodes SET cut_item=?, status='rough done' WHERE id=?", (item, ep_id))
    c.commit()
    return ep_id
