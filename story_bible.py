"""story_bible.py — deterministic series memory, continuity linter, and frame helpers for Spark Media Shows.

Ported from Showrunner (retired 2026-11-28) and adapted to Spark Media's shows / cast / episodes / shots / continuity schema.
Zero LLM calls: works while the GPU is busy, costs nothing, and never invents canon.
"""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

STOP = {
    "a", "an", "and", "the", "of", "to", "in", "on", "at", "is", "was", "are",
    "were", "be", "been", "it", "its", "he", "she", "they", "them", "him", "her",
    "his", "their", "that", "this", "with", "for", "from", "as", "but", "or",
    "so", "if", "then", "than", "into", "out", "up", "down", "over", "about",
    "who", "what", "when", "where", "not", "no", "yes", "has", "have", "had",
    "do", "does", "did", "will", "would", "can", "could", "one", "two", "back",
    "still", "just", "each", "other", "since", "never", "always", "keeps",
}


def _words(text: str) -> set[str]:
    return {w for w in re.findall(r"[a-z']{3,}", (text or "").lower()) if w not in STOP}


def _scene_text(shot: dict) -> str:
    lines = shot.get("lines") or []
    dlg = " ".join(f"{ln.get('who', '')}: {ln.get('text', '')}" for ln in lines if isinstance(ln, dict))
    return " ".join(filter(None, [shot.get("action"), shot.get("props"), dlg]))


def _referenced(entry_text: str, scene_texts: list[str], names: set[str]) -> bool:
    ew = _words(entry_text) - names
    if not ew:
        return False
    for st in scene_texts:
        shared = ew & (_words(st) - names)
        if len(shared) >= 2 or (len(shared) == 1 and len(ew) <= 3):
            return True
    return False


def mentions(name: str, text: str) -> bool:
    """Whole-word, case-insensitive mention test."""
    return bool(name and re.search(rf"\b{re.escape(name)}\b", text or "", re.I))


def suggestions(show: dict, cast: list[dict], episodes: list[dict], shots: list[dict], continuity: list[dict], shot: dict | None = None) -> dict:
    """Return writing prompts grounded in what the series already established."""
    names = {c["name"].lower() for c in cast if c.get("name")}
    by_id = {c["id"]: c for c in cast}
    by_name = {c["name"].lower(): c for c in cast if c.get("name")}
    scene_texts = [_scene_text(s) for s in shots]
    active = [r for r in continuity if r.get("active", 1)]

    shot_cast_names = {str(x).lower() for x in (shot.get("cast") or [])} if shot else set()
    shot_cast_ids = {by_name[n]["id"] for n in shot_cast_names if n in by_name}

    callbacks, threads = [], []
    for r in active:
        used = _referenced(r["text"], scene_texts, names)
        who = by_id.get(r.get("cast_id"), {}).get("name", "")
        item = {"id": r["id"], "kind": r.get("kind", "fact"), "text": r["text"], "character": who, "used": used}
        relevant = (not shot_cast_ids) or (not r.get("cast_id")) or (r.get("cast_id") in shot_cast_ids)
        if r.get("kind") in ("joke", "relationship") and not used and relevant:
            item["why"] = "Set up but never paid off" + (f" — and {who} is in this scene" if who and shot_cast_ids else "")
            callbacks.append(item)
        elif r.get("kind") == "plot" and not used:
            item["why"] = "Open thread, nothing has picked it up yet"
            threads.append(item)
        elif r.get("kind") == "rule" and not used:
            item["why"] = "A rule of your world you haven't shown on screen"
            threads.append(item)

    absent = []
    recent = shots[-6:]
    seen_names: set[str] = set()
    for s in recent:
        seen_names |= {str(x).lower() for x in (s.get("cast") or [])}
    for ch in cast:
        if ch["name"].lower() not in seen_names and shots:
            absent.append({"id": ch["id"], "name": ch["name"],
                           "why": f"Hasn't appeared in the last {len(recent)} shot{'s' if len(recent) != 1 else ''}"})

    warnings = []
    for ch in cast:
        if not (ch.get("look") or "").strip():
            warnings.append({"text": f"{ch['name']} has no look description — they will drift between shots", "fix": "cast"})
        speaks = any(any(str(ln.get("who", "")).lower() == ch["name"].lower() for ln in (s.get("lines") or [])) for s in shots)
        if not (ch.get("voice_desc") or "").strip() and speaks:
            warnings.append({"text": f"{ch['name']} speaks but has no voice_desc — H3 will invent a new voice each shot", "fix": "cast"})
    for r in active:
        if r.get("visual") and r.get("cast_id"):
            ch = by_id.get(r["cast_id"])
            if ch and not (_words(r["text"]) & _words(ch.get("look", ""))):
                warnings.append({
                    "text": f"“{r['text']}” is marked visual, but is not in {ch['name']}'s look — it reaches prompts only via continuity",
                    "fix": "continuity",
                })

    callbacks.sort(key=lambda x: (x["character"] == "", x["text"]))
    return {
        "callbacks": callbacks[:6],
        "threads": threads[:6],
        "absent": absent[:4],
        "warnings": warnings[:6],
        "counts": {"memories": len(active), "shots": len(shots), "episodes": len(episodes)},
    }


def next_scene_ideas(show: dict, cast: list[dict], continuity: list[dict], shots: list[dict]) -> list[dict]:
    active = [r for r in continuity if r.get("active", 1)]
    names = [c["name"] for c in cast if c.get("name")]
    scene_texts = [_scene_text(s) for s in shots]
    nameset = {n.lower() for n in names}

    open_jokes = [r["text"] for r in active if r.get("kind") == "joke" and not _referenced(r["text"], scene_texts, nameset)]
    open_plot = [r["text"] for r in active if r.get("kind") == "plot" and not _referenced(r["text"], scene_texts, nameset)]
    rels = [r["text"] for r in active if r.get("kind") == "relationship"]

    out = []
    if len(names) >= 2:
        out.append({"label": "Put them in a room",
                    "text": f"{names[0]} and {names[1]} end up somewhere neither of them chose, and one of them has to speak first."})
    if open_plot:
        out.append({"label": "Pay off an open thread", "text": f"A scene where this finally surfaces: {open_plot[0]}"})
    if open_jokes:
        out.append({"label": "Land the running joke", "text": f"Set up and pay off: {open_jokes[0]}"})
    if rels:
        out.append({"label": "Press on the relationship", "text": f"Something forces this into the open: {rels[0]}"})
    if show.get("logline"):
        out.append({"label": "Back to the premise", "text": f"A scene that shows the show's premise directly: {show['logline']}"})
    return out[:4]


def first_lit_frame(video: Path | str, max_scan: float = 2.0, step: float = 0.1, min_luma: float = 12.0) -> float:
    """Timestamp of the first non-black frame (skips H3 black fade-ins during visual QA / plate checks)."""
    t = 0.0
    while t < max_scan:
        try:
            p = subprocess.run(
                ["ffmpeg", "-v", "error", "-ss", f"{t:.2f}", "-i", str(video),
                 "-frames:v", "1", "-vf", "scale=32:18,format=gray", "-f", "rawvideo", "-"],
                capture_output=True, timeout=30)
            if p.stdout and (sum(p.stdout) / len(p.stdout)) >= min_luma:
                return round(t, 2)
        except (OSError, subprocess.SubprocessError, ZeroDivisionError):
            return 0.0
        t += step
    return 0.0
