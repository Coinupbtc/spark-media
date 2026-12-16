#!/usr/bin/env python3
"""Rough cut of a whole episode on maximus H3, before committing to a full render.

Ideas taken from Imagination Studio (drowzeys): every shot is a take with a seed; a QA gate checks each take
(here: speech-to-text against the script line, sound present) and a failed take is rendered again at the next
seed; the best take of every shot is cut in order; the night-shift notes say what to look at first.

Input: a plan.json (style, places, sound, cast{name:{look,voice}}, size, seed_base, turbo, retakes,
shots[{id, dur, place, cast[], props, action, lines[{who,text}], still?}]). Output next to the plan:
  takes/      every H3 take (h3-video-gen.sh also ingests each into Spark Media)
  norm/       the chosen take of each shot, normalised (same size, 24 fps, 48 kHz stereo) for a lossless join
  manifest.json  per shot: prompt, takes (seed, seconds, elapsed, QA), chosen take   (resume = rerun)
  status.json    progress for a watcher
  <slug>.mp4 + notes.md   the rough cut (ingested into Spark Media, tier "rough") and the review notes

Usage: episode_rough.py PLAN.json [--only 1,2,3] [--dry-run] [--assemble-only] [--no-assemble]
"""
import argparse, json, os, re, subprocess, sys, time
from pathlib import Path

H3_GEN = Path.home() / ".hermes/scripts/h3-video-gen.sh"
SPARK_MEDIA = Path(__file__).resolve().parent / "spark_media.py"
_whisper = None


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def words(s):
    return re.findall(r"[a-z0-9']+", s.lower().replace("’", "'"))


def build_prompt(plan, s):
    cast = plan["cast"]
    who = [cast[n]["look"] for n in s["cast"] if n in cast and n != "gram"]
    p = [plan["style"] + ".", f"Setting: {plan['places'].get(s['place'], s['place'])}."]
    if "gram" in s["cast"]:
        p.append(cast["gram"]["look"] + ".")
    if who:
        p.append("In the shot: " + "; ".join(who) + ".")
    if s.get("props"):
        p.append("Props: " + s["props"].replace(",", ", ") + ".")
    p.append(s["action"])
    for i, ln in enumerate(s["lines"]):
        if ln["who"] == "all":
            p.append(f'{"Then a" if i else "A"}ll the kids sing together, happily: "{ln["text"]}"')
            continue
        c = cast.get(ln["who"], {})
        name = c.get("look", ln["who"]).split(",")[0].split(" (")[0]
        voice = c.get("voice") or "a clear voice"
        p.append(f'{"Then " if i else ""}{name} says in {voice}: "{ln["text"]}"')
    # Without these H3 fills a clip longer than its line with invented chatter (smoke test 2026-11-03, shot 12).
    p.append("Mouth movements follow the speech. No other dialogue." if s["lines"] else "Nobody speaks.")
    p.append("Sound: " + plan.get("sound", {}).get(s["place"], "natural ambience.") + " No music, no on-screen text, no subtitles.")
    return " ".join(p)


def seconds_for(s):
    return max(2, min(15, round(s["dur"])))


def run_h3(prompt, secs, seed, w, h, turbo, outdir):
    env = dict(os.environ, H3_WIDTH=str(w), H3_HEIGHT=str(h), H3_DURATION=str(secs), H3_SEED=str(seed),
               H3_OUT_DIR=str(outdir), H3_TURBO="1" if turbo else "0")
    t0 = time.time()
    r = subprocess.run(["bash", str(H3_GEN), prompt], env=env, capture_output=True, text=True, timeout=1800)
    m = re.search(r"^OK .*?→ (.+\.mp4)\s*$", r.stdout, re.M)
    if not m:
        raise RuntimeError(f"h3 failed rc={r.returncode}: {(r.stdout + r.stderr)[-600:]}")
    return m.group(1).strip(), round(time.time() - t0, 1)


def probe(path):
    r = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "stream=codec_type:format=duration", "-of", "json", path],
                       capture_output=True, text=True)
    j = json.loads(r.stdout or "{}")
    kinds = [st.get("codec_type") for st in j.get("streams", [])]
    dur = float(j.get("format", {}).get("duration") or 0)
    vol = subprocess.run(["ffmpeg", "-v", "info", "-i", path, "-af", "volumedetect", "-vn", "-f", "null", "-"],
                         capture_output=True, text=True).stderr
    mv = re.search(r"mean_volume: (-?[\d.]+) dB", vol)
    return dict(duration=round(dur, 2), video="video" in kinds, audio="audio" in kinds,
                mean_db=float(mv.group(1)) if mv else -99.0)


def transcribe(path):
    global _whisper
    if _whisper is None:
        from faster_whisper import WhisperModel
        _whisper = WhisperModel("tiny.en", device="cpu", compute_type="int8", cpu_threads=2)
    segs, _ = _whisper.transcribe(path, language="en", beam_size=1)
    return " ".join(x.text.strip() for x in segs).strip()


def qa(path, s):
    q = probe(path)
    q["ok"] = q["video"] and q["audio"] and q["duration"] > 1 and q["mean_db"] > -50
    q["score"] = 1.0
    if s["lines"] and q["ok"]:
        heard = transcribe(path)
        want = [w for ln in s["lines"] for w in words(ln["text"])]
        got = set(words(heard))
        q["heard"] = heard
        q["score"] = round(sum(1 for w in want if w in got) / max(1, len(want)), 2)
        q["ok"] = q["score"] >= 0.6
    return q


def still_clip(img, secs, w, h, out):
    vf = (f"scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2:color=0xFFF8E7,"
          "fps=24,format=yuv420p,setsar=1")
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-loop", "1", "-i", img, "-f", "lavfi", "-i",
                    "anullsrc=r=48000:cl=stereo", "-t", str(secs), "-vf", vf, "-c:v", "libx264", "-crf", "18",
                    "-c:a", "aac", "-shortest", out], check=True)


def normalise(src, w, h, out):
    vf = (f"scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2,"
          "fps=24,format=yuv420p,setsar=1")
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", src, "-vf", vf, "-af", "aresample=48000",
                    "-ac", "2", "-c:v", "libx264", "-preset", "veryfast", "-crf", "18", "-c:a", "aac",
                    "-b:a", "160k", "-ar", "48000", "-f", "mpegts", out], check=True)


def save(path, obj):
    tmp = Path(str(path) + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, ensure_ascii=False))
    tmp.replace(path)


def fmt_tc(t):
    return f"{int(t // 60)}:{t % 60:04.1f}"


def assemble(plan, root, man):
    w, h = (int(x) for x in plan["size"].split("x"))
    order = [s for s in plan["shots"] if str(s["id"]) in man and man[str(s["id"])].get("norm")]
    missing = [s["id"] for s in plan["shots"] if s not in order]
    lst = root / "concat.txt"
    lst.write_text("".join(f"file '{man[str(s['id'])]['norm']}'\n" for s in order))
    slug = re.sub(r"[^a-z0-9]+", "-", plan["name"].lower()).strip("-")[:60]
    out = root / f"{slug}.mp4"
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy",
                    "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", str(out)], check=True)
    total = probe(str(out))["duration"]
    # notes: where each shot sits in the cut, its verdict, what to look at first
    t, rows, look = 0.0, [], []
    for s in order:
        e = man[str(s["id"])]
        tk = e["takes"][e["chosen"]] if e.get("takes") else {}
        q = tk.get("qa", {})
        d = e.get("norm_dur") or tk.get("qa", {}).get("duration") or 0
        verdict = "still" if s.get("still") else ("ok" if q.get("ok") else "LOOK")
        rows.append(f"| {s['id']} | {fmt_tc(t)} | {d:.1f} | {tk.get('seed', '')} | {verdict} | {q.get('score', '')} | "
                    f"{(q.get('heard') or '').replace('|', '/')[:90]} |")
        if verdict == "LOOK":
            look.append(f"- shot {s['id']} at {fmt_tc(t)}: {s['action']} (line match {q.get('score')})")
        t += d
    el = sum(tk.get("elapsed", 0) for e in man.values() for tk in e.get("takes", []))
    notes = [f"# {plan['name']}", "", f"Cut: `{out}` · {fmt_tc(total)} · {len(order)} shots · {plan['size']} · "
             f"{'Turbo 4-step draft' if plan.get('turbo') else 'full steps'} · H3 render time {el/60:.0f} min "
             f"over {sum(len(e.get('takes', [])) for e in man.values())} takes", ""]
    if missing:
        notes += [f"**Missing from the cut:** shots {missing}", ""]
    notes += ["## Look at these first", ""] + (look or ["- none: every take passed the line check"]) + [""]
    notes += ["## Every shot", "", "| shot | at | s | seed | check | line match | heard |", "|---|---|---|---|---|---|---|"] + rows
    (root / "notes.md").write_text("\n".join(notes) + "\n")
    r = subprocess.run([sys.executable, str(SPARK_MEDIA), "ingest", str(out), "--project", plan.get("project", ""),
                        "--tier", "rough", "--caption", plan["name"],
                        "--prompt", f"Rough cut, {len(order)} shots, H3 {plan['size']}"], capture_output=True, text=True)
    log(f"ASSEMBLED {out} ({fmt_tc(total)}, {len(order)} shots, missing {missing}) spark-media: {r.stdout.strip() or r.stderr.strip()[-200:]}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("plan"); ap.add_argument("--only", default=""); ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--assemble-only", action="store_true"); ap.add_argument("--no-assemble", action="store_true")
    a = ap.parse_args()
    plan_path = Path(a.plan).resolve()
    plan = json.loads(plan_path.read_text())
    root = plan_path.parent
    (root / "takes").mkdir(exist_ok=True); (root / "norm").mkdir(exist_ok=True)
    mpath = root / "manifest.json"
    man = json.loads(mpath.read_text()) if mpath.exists() else {}
    w, h = (int(x) for x in plan["size"].split("x"))
    only = {int(x) for x in a.only.split(",") if x.strip()}
    shots = [s for s in plan["shots"] if not only or s["id"] in only]

    if a.dry_run:
        for s in shots:
            print(f"--- shot {s['id']} · {seconds_for(s)} s\n{build_prompt(plan, s)}\n")
        return
    if a.assemble_only:
        assemble(plan, root, man); return

    t_start, done_now = time.time(), 0
    for n, s in enumerate(shots, 1):
        key = str(s["id"])
        e = man.get(key, {})
        if e.get("norm") and Path(e["norm"]).exists():
            continue
        secs = seconds_for(s)
        if s.get("still"):
            raw = str(root / "takes" / f"{s['id']:03d}-still.mp4")
            still_clip(s["still"], secs, w, h, raw)
            e = dict(prompt="(still) " + s["still"], takes=[dict(seed=None, path=raw, elapsed=0, qa=probe(raw))], chosen=0)
        else:
            prompt = build_prompt(plan, s)
            e = dict(prompt=prompt, takes=e.get("takes", []), chosen=None)
            seed = plan.get("seed_base", 1000) + s["id"]
            for attempt in range(1 + int(plan.get("retakes", 1))):
                sd = seed + 500 * attempt
                if any(tk["seed"] == sd for tk in e["takes"]):
                    continue
                try:
                    path, el = run_h3(prompt, secs, sd, w, h, plan.get("turbo", True), root / "takes")
                except Exception as ex:  # one failed render is logged and retried once; the run carries on
                    log(f"shot {s['id']} seed {sd}: {ex}")
                    e["takes"].append(dict(seed=sd, path=None, elapsed=0, qa=dict(ok=False, score=0, error=str(ex)[-300:])))
                    continue
                q = qa(path, s)
                e["takes"].append(dict(seed=sd, path=path, elapsed=el, qa=q))
                log(f"shot {s['id']} seed {sd}: {secs}s in {el}s · score {q.get('score')} · ok {q['ok']}"
                    + (f" · heard: {q.get('heard', '')[:80]}" if s['lines'] else ""))
                if q["ok"]:
                    break
            good = [i for i, tk in enumerate(e["takes"]) if tk.get("path")]
            if not good:
                man[key] = e; save(mpath, man)
                continue
            e["chosen"] = max(good, key=lambda i: (e["takes"][i]["qa"].get("ok", False), e["takes"][i]["qa"].get("score", 0)))
        e["chosen"] = e["chosen"] or 0
        norm = str(root / "norm" / f"{s['id']:03d}.ts")
        normalise(e["takes"][e["chosen"]]["path"], w, h, norm)
        e["norm"], e["norm_dur"] = norm, probe(norm)["duration"]
        man[key] = e; save(mpath, man)
        done_now += 1
        remaining = sum(1 for x in shots if not (man.get(str(x["id"]), {}).get("norm")))
        rate = (time.time() - t_start) / done_now
        save(root / "status.json", dict(done=len(shots) - remaining, total=len(shots), last_shot=s["id"],
                                        eta_min=round(remaining * rate / 60, 1), updated=time.strftime("%F %T")))
    if not a.no_assemble:
        assemble(plan, root, man)


if __name__ == "__main__":
    main()
