"""voice_capture.py — record a real voice on the phone and turn it into a Drama 3 voice (Spark Media /voice).

Owner 2026-11-04: "we have to have different voices, we can capture mine". Only the owner's own voice or a person who
agreed (kind `owner` / `consented`, the same provenance the Drama encoder enforces) — never a real person cloned from
online clips. Flow: /voice page (microphone needs the HTTPS front) → POST /api/voice-sample (raw audio) → job `voice-clone`:
clean (mono 44.1 kHz 16-bit, trim, level) → measure (length, voiced share, clipping) → speech-to-text against the script →
encode on node4 (drama3-voice-encode.sh, Drama must be down) → a test line in the new voice, ingested into the library.
"""
from __future__ import annotations

import datetime as dt
import difflib
import html
import json
import re
import shlex
import subprocess
import time
import urllib.parse
from pathlib import Path

sm = None  # the spark_media module (bound at import)
MAX_BYTES = 30 << 20
SCRIPT = ("The storm came in off the water just after dark. Up on the headland, the old keeper climbed the stairs, struck a "
          "match, and lit the lamp. For a moment the whole room glowed gold. Out at sea, a fishing boat turned toward the light, "
          "its engine thumping steadily through the rain. By morning the clouds had broken, the gulls were back on the rocks, and "
          "the harbor smelled of salt, diesel and fresh bread. Nobody wrote it down, but everybody remembered that night.")
TEST_LINE = "This is my voice on the Sparks. If it sounds like me, we keep it. If it does not, I will record another take."
CT_EXT = {"audio/mp4": ".m4a", "audio/x-m4a": ".m4a", "audio/aac": ".aac", "audio/webm": ".webm", "audio/ogg": ".ogg",
          "audio/wav": ".wav", "audio/x-wav": ".wav", "audio/wave": ".wav", "audio/mpeg": ".mp3", "video/mp4": ".m4a", "video/webm": ".webm"}


def bind(mod) -> None:
    global sm
    sm = mod


def voices_dir() -> Path:
    d = sm.LIB / "voices"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _words(t: str) -> list[str]:
    return re.sub(r"[^a-z ]", " ", t.lower()).split()


# ----------------------------------------------------------------------------- upload
def handle_upload(h) -> None:
    """POST /api/voice-sample?name=&kind=owner|consented&note= with the raw recording as the body."""
    u = urllib.parse.urlsplit(h.path)
    qs = urllib.parse.parse_qs(u.query)
    g = lambda k: (qs.get(k) or [""])[0].strip()  # noqa: E731
    name, kind, note = g("name").lower(), g("kind"), g("note")[:300]
    try:
        n = int(h.headers.get("Content-Length") or 0)
    except ValueError:
        return h._send(400, json.dumps({"error": "invalid Content-Length"}).encode(), "application/json")
    ctype = (h.headers.get("Content-Type") or "").split(";")[0].strip().lower()
    err = None
    if not re.fullmatch(r"[a-z0-9_-]{1,40}", name):
        err = "name: letters, digits, - or _ (1-40)"
    elif kind not in ("owner", "consented"):
        err = "whose voice is it? (owner or consented)"
    elif kind == "consented" and len(note) < 3:
        err = "for someone else's voice, say who agreed and how (e.g. 'Sam, said yes in person 2026-11-04')"
    elif not (0 < n <= MAX_BYTES):
        err = f"recording missing or larger than {MAX_BYTES >> 20} MB"
    if err:
        h.rfile.read(min(n, MAX_BYTES)) if 0 < n <= MAX_BYTES else None
        return h._send(400, json.dumps({"error": err}).encode(), "application/json")
    data = h.rfile.read(n)
    ext = CT_EXT.get(ctype) or (Path(g("filename")).suffix.lower() if g("filename") else ".m4a")
    if ext not in (".m4a", ".aac", ".webm", ".ogg", ".wav", ".mp3", ".caf", ".mp4"):
        ext = ".m4a"
    raw_dir = voices_dir() / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    raw = raw_dir / f"{name}-{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}{ext}"
    raw.write_bytes(data)
    if kind == "owner" and not note:
        note = "the owner's own voice"
    jid = sm.queue_job("voice-clone", {"name": name, "kind": kind, "note": note, "path": str(raw)})
    sm.log(f"voice sample {raw.name} ({len(data)} bytes, {ctype or '?'}) → job {jid}")
    return h._send(200, json.dumps({"job": jid, "saved": raw.name}).encode(), "application/json")


# ----------------------------------------------------------------------------- job
def _drama_up() -> bool:
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "spark4",
                        "curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:18793/health"], capture_output=True, text=True, timeout=30)
    return r.stdout.strip() == "200"


def _ensure_drama_down(cb) -> None:
    """The encoder needs Drama's GPU lock. Stop it if Spark Media owns it; otherwise wait (another job is using it)."""
    if not _drama_up():
        return
    if sm.DRAMA_MARK.exists():
        sm.drama_stop()
        return
    t0 = time.time()
    while _drama_up():
        if time.time() - t0 > 600:
            raise RuntimeError("Drama 3 has been running (started by another job) for 10 min; the encoder needs it down — try again later")
        cb(0.45)
        time.sleep(15)


def _transcribe(wav: Path) -> str:
    code = ("import sys\nfrom faster_whisper import WhisperModel\n"
            "m=WhisperModel('small',device='cpu',compute_type='int8',cpu_threads=4)\n"
            "s,_=m.transcribe(sys.argv[1],language='en',vad_filter=False)\nprint(' '.join(x.text.strip() for x in s))\n")
    # /usr/bin/python3 WITHOUT -I (faster_whisper lives in ~/.local); a subprocess keeps the model out of the web server
    r = subprocess.run(["nice", "/usr/bin/python3", "-c", code, str(wav)], capture_output=True, text=True, timeout=600)
    if r.returncode != 0:
        raise RuntimeError("speech-to-text failed: " + (r.stderr.strip()[-300:] or "?"))
    return r.stdout.strip()


def job_voice_clone(jid: int, spec: dict, cb) -> dict:
    name = sm.validate_cast_name(spec["name"])
    kind, note, raw = spec["kind"], spec.get("note") or "", Path(spec["path"])
    work = voices_dir() / name
    work.mkdir(parents=True, exist_ok=True)
    ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    clean = work / f"{name}-{ts}.wav"
    try:
        cb(0.05)
        # 1. clean: high-pass, trim the silence at both ends, level, mono 44.1 kHz 16-bit, at most 58 s (the encoder takes <= 60 s)
        af = ("highpass=f=70,silenceremove=start_periods=1:start_threshold=-45dB:start_silence=0.25,areverse,"
              "silenceremove=start_periods=1:start_threshold=-45dB:start_silence=0.35,areverse,loudnorm=I=-20:TP=-2:LRA=11")
        sm.sh(["ffmpeg", "-y", "-v", "error", "-i", str(raw), "-af", af, "-ar", "44100", "-ac", "1", "-sample_fmt", "s16", "-t", "58", str(clean)], timeout=300)
        dur = float(subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", str(clean)],
                                   capture_output=True, text=True, timeout=60).stdout.strip() or 0)
        if dur < 10:
            raise ValueError(f"the take is only {dur:.1f} s of sound — read the whole script (about 35–45 s)")
        # clipping in the ORIGINAL (a clipped phone take clones badly)
        st = subprocess.run(["ffmpeg", "-v", "info", "-i", str(raw), "-af", "astats=measure_overall=Peak_level+Number_of_Peaks:measure_perchannel=none", "-f", "null", "-"],
                            capture_output=True, text=True, timeout=120).stderr
        peak = re.findall(r"Peak level dB:\s*(-?[0-9.inf]+)", st)
        clipped = bool(peak) and peak[-1] not in ("-inf",) and float(peak[-1]) > -0.1
        ok, why = sm.take_quality(clean, len(SCRIPT.split()) // 2)
        if not ok:
            raise ValueError(f"the take did not pass the sound check ({why}) — record again somewhere quiet, phone 20–30 cm from your mouth")
        cb(0.2)
        # 2. transcript: the encoder needs the EXACT words spoken
        said = _transcribe(clean)
        match = difflib.SequenceMatcher(None, _words(said), _words(SCRIPT)).ratio()
        if match < 0.5:
            raise ValueError(f"the recording does not follow the script (word match {match:.2f}); heard: “{said[:160]}”")
        text = SCRIPT if match >= 0.92 else said
        cb(0.35)
        # 3. encode on node4 (Drama down); keep the previous voice file if there was one
        _ensure_drama_down(cb)
        cb(0.5)
        rfile = os.path.join(os.environ.get("SPARK_MEDIA_VOICES_DIR", str(Path.home() / "media-library" / "voices")), f"{name}.json")
        subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "spark4",
                        f"f={shlex.quote(rfile)}; [ -f \"$f\" ] && mv \"$f\" \"$f.bak-{shlex.quote(ts)}\" || true"],
                       capture_output=True, timeout=30)
        src_note = f"{note}; recorded on Spark Media /voice {dt.date.today()}; {dur:.0f} s; script match {match:.2f}"
        sm.sh(["bash", str(sm.ENCODE), name, str(clean), text, kind, src_note], timeout=900)
        cb(0.75)
        # 4. a test line in the new voice, measured, into the library
        sm.drama_start()
        test = work / f"{name}-test-{ts}.wav"
        why_t, seed = "", 7
        for seed in (7, 8, 9, 10):
            sm.drama_say(TEST_LINE, name, seed, test)
            ok_t, why_t = sm.take_quality(test, len(TEST_LINE.split()))
            if ok_t:
                break
        else:
            raise RuntimeError(f"the voice encoded, but four test lines came back mostly silent ({why_t}) — record a cleaner take")
        cb(0.9)
        meta = {"tool": "spark-media voice", "tier": "voice", "prompt": TEST_LINE, "seed": seed, "voice": name, "voice_kind": kind,
                "source_seconds": round(dur, 1), "script_match": round(match, 3), "clipped": clipped, "take": why_t}
        (test.parent / (test.name + ".json")).write_text(json.dumps(meta, indent=1))
        c = sm.db()
        try:
            iid = sm.ingest_file(c, test, project="voices", tier="voice", caption=f"🎙 {name} — cloned voice, test line ({kind})", prompt=TEST_LINE,
                                 extra={"voice": name, "voice_kind": kind, "seed": seed})
            c.commit()
        finally:
            c.close()
        sm.log(f"voice-clone {name}: {dur:.1f} s take, match {match:.2f}, clipped={clipped}, test line item {iid}")
        return {"item_id": iid, "voice": name, "seconds": round(dur, 1), "script_match": round(match, 3), "clipped": clipped, "test_seed": seed}
    finally:
        try:
            if raw.exists() and raw.resolve().is_relative_to((voices_dir() / "raw").resolve()):
                raw.unlink(missing_ok=True)
        except OSError:
            pass


JOB_KINDS = {"voice-clone": job_voice_clone}


# ----------------------------------------------------------------------------- page
def render_voice_page(c) -> str:
    https_base = (sm.load_config().get("https_base") or "").rstrip("/")
    rows = c.execute("SELECT id, sha12, ext, caption, created_at, meta FROM items WHERE project='voices' AND kind='audio' ORDER BY id DESC LIMIT 20").fetchall()
    made = "".join(f'<div class="vrow"><div>{html.escape(r["caption"] or "")}<br><small>{html.escape(r["created_at"] or "")}</small></div>'
                   f'<audio controls preload="none" src="/media/{r["sha12"]}{r["ext"]}"></audio></div>' for r in rows) or "<p class=muted>No voices recorded yet.</p>"
    body = f"""
<style>
.vbox{{max-width:720px;margin:0 auto;padding:12px 14px 120px}} .script{{font-size:20px;line-height:1.55;background:#11151c;border:1px solid #2a2f3a;border-radius:12px;padding:14px 16px;margin:10px 0}}
.vbtn{{font-size:20px;padding:14px 18px;border-radius:12px;border:0;margin:6px 6px 6px 0;min-width:44px;min-height:44px}} .rec{{background:#c62828;color:#fff}} .stop{{background:#444;color:#fff}} .go{{background:#2e7d32;color:#fff}}
.vrow{{display:flex;gap:10px;align-items:center;justify-content:space-between;border-bottom:1px solid #222;padding:8px 0;flex-wrap:wrap}} .muted{{color:#8a93a6}}
.warn{{background:#3a2a00;border:1px solid #806000;padding:10px 12px;border-radius:10px;margin:8px 0}} label{{display:block;margin:10px 0 4px}}
input[type=text]{{font-size:17px;padding:10px;border-radius:8px;border:1px solid #2a2f3a;background:#0b0d11;color:inherit;width:100%;max-width:420px}}
#timer{{font-size:22px;font-variant-numeric:tabular-nums;margin-left:6px}} #status{{margin:10px 0;font-size:17px}}
</style>
<div class="vbox">
<h2>🎙 Record a voice</h2>
<p class="muted">Read the script once, at your normal pace, somewhere quiet, phone about 20–30 cm from your mouth. 35–45 seconds.
The Sparks turn it into a voice for films and characters, then play a test line back in that voice. Only your own voice, or someone who agreed.</p>
<div id="nohttps" class="warn" style="display:none">The microphone only works on the secure page:
<a href="{html.escape(https_base)}/voice">{html.escape(https_base)}/voice</a></div>
<label>Voice name (one word)</label><input type="text" id="vname" placeholder="e.g. me, dad, sam" autocapitalize="none" autocomplete="off">
<label>Whose voice is it?</label>
<label style="display:inline"><input type="radio" name="vkind" value="owner" checked> My own voice</label> &nbsp;
<label style="display:inline"><input type="radio" name="vkind" value="consented"> Someone who agreed to this</label>
<div id="consentbox" style="display:none"><label>Who agreed, and how?</label><input type="text" id="vnote" placeholder="Sam — said yes in person, 2026-11-04"></div>
<div class="script" id="script">{html.escape(SCRIPT)}</div>
<button class="vbtn rec" id="brec">● Record</button><button class="vbtn stop" id="bstop" disabled>■ Stop</button><span id="timer">0:00</span>
<div><audio id="play" controls style="width:100%;display:none;margin-top:8px"></audio></div>
<button class="vbtn go" id="bsend" disabled>✓ Use this take</button>
<label class="muted">…or upload a Voice Memos file <input type="file" id="vfile" accept="audio/*"></label>
<div id="status"></div>
<h3>Voices made here</h3>{made}
{render_audition(c)}
</div>
<script>
(function(){{
 const $=id=>document.getElementById(id); let rec=null, chunks=[], blob=null, t0=0, tick=null;
 if(!window.isSecureContext || !navigator.mediaDevices){{ $('nohttps').style.display='block'; $('brec').disabled=true; }}
 document.querySelectorAll('input[name=vkind]').forEach(r=>r.onchange=()=>{{ $('consentbox').style.display=(kind()==='consented')?'block':'none'; }});
 const kind=()=>document.querySelector('input[name=vkind]:checked').value;
 const fmt=s=>Math.floor(s/60)+':'+String(Math.floor(s%60)).padStart(2,'0');
 const pick=()=>{{ for(const t of ['audio/mp4','audio/webm;codecs=opus','audio/webm','audio/ogg']) if(window.MediaRecorder&&MediaRecorder.isTypeSupported&&MediaRecorder.isTypeSupported(t)) return t; return ''; }};
 $('brec').onclick=async()=>{{
   try{{ const st=await navigator.mediaDevices.getUserMedia({{audio:{{echoCancellation:false,noiseSuppression:false,autoGainControl:false}}}});
     const mt=pick(); rec=new MediaRecorder(st, mt?{{mimeType:mt}}:undefined); chunks=[];
     rec.ondataavailable=e=>{{ if(e.data&&e.data.size) chunks.push(e.data); }};
     rec.onstop=()=>{{ st.getTracks().forEach(t=>t.stop()); blob=new Blob(chunks,{{type:rec.mimeType||mt||'audio/mp4'}}); $('play').src=URL.createObjectURL(blob); $('play').style.display='block'; $('bsend').disabled=false; clearInterval(tick); }};
     rec.start(250); t0=Date.now(); $('brec').disabled=true; $('bstop').disabled=false; $('status').textContent='Recording… read the script.';
     tick=setInterval(()=>{{ const s=(Date.now()-t0)/1000; $('timer').textContent=fmt(s); if(s>=58) $('bstop').click(); }},250);
   }}catch(e){{ $('status').textContent='Microphone not available: '+e; }}
 }};
 $('bstop').onclick=()=>{{ if(rec&&rec.state!=='inactive') rec.stop(); $('brec').disabled=false; $('bstop').disabled=true; $('status').textContent='Listen back, then tap “Use this take” (or record again).'; }};
 $('vfile').onchange=()=>{{ const f=$('vfile').files[0]; if(!f) return; blob=f; $('play').src=URL.createObjectURL(f); $('play').style.display='block'; $('bsend').disabled=false; }};
 $('bsend').onclick=async()=>{{
   const name=$('vname').value.trim().toLowerCase(); if(!/^[a-z0-9_-]{{1,40}}$/.test(name)){{ $('status').textContent='Give the voice a one-word name first.'; return; }}
   if(!blob){{ $('status').textContent='Record or pick a take first.'; return; }}
   const note=$('vnote')?$('vnote').value.trim():''; if(kind()==='consented'&&note.length<3){{ $('status').textContent='Say who agreed, and how.'; return; }}
   $('bsend').disabled=true; $('status').textContent='Uploading…';
   const q=new URLSearchParams({{name:name,kind:kind(),note:note,filename:(blob.name||'')}});
   const r=await fetch('/api/voice-sample?'+q.toString(),{{method:'POST',headers:{{'Content-Type':blob.type||'audio/mp4'}},body:blob}});
   const j=await r.json().catch(()=>({{error:'bad reply'}})); if(!r.ok||j.error){{ $('status').textContent='Problem: '+(j.error||r.status); $('bsend').disabled=false; return; }}
   $('status').textContent='Working on it: cleaning, checking the words, building the voice on the Sparks, then a test line (about 2–4 min)…';
   let pollErrs=0;
   const poll=async()=>{{ try{{ const s=await (await fetch('/api/job/'+j.job)).json(); pollErrs=0;
     if(s.status==='done'){{ const out=JSON.parse(s.output||'{{}}'); const it=await (await fetch('/api/items/by-ids?ids='+s.item_id)).json();
        const a=it&&it[0]; const st=$('status'); st.textContent='';
        const b=document.createElement('b'); b.textContent=name;
        st.append('Done ✓ Voice ', b, ' is ready. Test line:');
        if(a){{ const br=document.createElement('br'); const au=document.createElement('audio'); au.controls=true; au.autoplay=true; au.src='/media/'+a.sha12+a.ext; au.style.width='100%'; st.append(br, au); }}
        const smEl=document.createElement('small'); smEl.textContent='take '+out.seconds+' s · script match '+out.script_match+(out.clipped?' · the take clipped (too loud) — a quieter take will sound better':'');
        st.append(document.createElement('br'), smEl); return; }}
     if(s.status==='failed'){{ $('status').textContent='That take did not work: '+(s.error||'?'); $('bsend').disabled=false; return; }}
     $('status').textContent='Working… '+Math.round((s.progress||0)*100)+'%'; setTimeout(poll,3000);
   }}catch(e){{ pollErrs++; if(pollErrs>10){{ $('status').textContent='Lost connection while polling. Refresh to check job #'+j.job; $('bsend').disabled=false; return; }} setTimeout(poll,4000); }} }};
   poll();
 }};
}})();
</script>"""
    return sm.page("Record a voice — Spark Media", body)


# ----------------------------------------------------------------------------- narrator audition: pick by ear → house voice
HOUSE_VOICE_FILE = Path.home() / "scripts/media/video-flow/house-voice"   # audio-pass.sh default narrator


def _audition_rows(c) -> list[dict]:
    rows = []
    for r in c.execute("SELECT id, sha12, ext, caption, prompt, orig_path, meta FROM items WHERE kind='audio' AND hidden=0 AND caption LIKE 'Narrator audition #%'"):
        m = re.match(r"Narrator audition #(\d+) · .*?seed (\d+) · (.+?) · reads the script in ([0-9.]+) s · (\S+)", r["caption"] or "")
        if not m:
            continue
        meta = json.loads(r["meta"] or "{}")
        rows.append({"id": r["id"], "src": f"/media/{r['sha12']}{r['ext']}", "n": int(m.group(1)), "seed": int(m.group(2)), "label": m.group(3),
                     "secs": m.group(4), "date": m.group(5), "script": r["prompt"] or "", "orig": r["orig_path"], "house": meta.get("house_voice", "")})
    return sorted(rows, key=lambda x: (x["date"], x["n"]), reverse=False)


def house_voice() -> str:
    try:
        return HOUSE_VOICE_FILE.read_text().strip()
    except OSError:
        return ""


def handle_pick(h, body: dict) -> None:
    """POST /api/voice-pick {item_id, name, default} → job voice-adopt."""
    name = str(body.get("name") or "").strip().lower()
    try:
        iid = int(body.get("item_id"))
    except (TypeError, ValueError):
        return h._send(400, json.dumps({"error": "item_id?"}).encode(), "application/json")
    if not re.fullmatch(r"[a-z0-9_-]{1,40}", name):
        return h._send(400, json.dumps({"error": "name: letters, digits, - or _ (1-40)"}).encode(), "application/json")
    jid = sm.queue_job("voice-adopt", {"item_id": iid, "name": name, "default": bool(body.get("default"))})
    return h._send(200, json.dumps({"job": jid}).encode(), "application/json")


def handle_default(h, body: dict) -> None:
    """POST /api/voice-default {name} → audio-pass.sh narrates with this voice by default."""
    name = str(body.get("name") or "").strip().lower()
    if not re.fullmatch(r"[a-z0-9_-]{1,40}", name) or not sm.voice_exists(name):
        return h._send(400, json.dumps({"error": "no such voice on node4"}).encode(), "application/json")
    HOUSE_VOICE_FILE.parent.mkdir(parents=True, exist_ok=True)
    HOUSE_VOICE_FILE.write_text(name + "\n")
    sm.log(f"house narrator voice set to {name}")
    return h._send(200, json.dumps({"house_voice": name}).encode(), "application/json")


def job_voice_adopt(jid: int, spec: dict, cb) -> dict:
    """Turn an audition take (Drama built-in voice + seed) into a named house voice (kind model-invented)."""
    name = sm.validate_cast_name(spec["name"])
    c = sm.db()
    try:
        r = c.execute("SELECT * FROM items WHERE id=?", (int(spec["item_id"]),)).fetchone()
    finally:
        c.close()
    if not r or not (r["caption"] or "").startswith("Narrator audition #"):
        raise ValueError("not an audition take")
    seed = int(re.search(r"seed (\d+)", r["caption"]).group(1))
    wav = Path(re.sub(r"-(candidate\d+|audition)\.m4a$", ".wav", r["orig_path"]))
    if not wav.exists():
        raise ValueError(f"the original take {wav.name} is gone")
    text = (r["prompt"] or "").strip()
    cb(0.1)
    _ensure_drama_down(cb)
    cb(0.3)
    ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    rfile = os.path.join(os.environ.get("SPARK_MEDIA_VOICES_DIR", str(Path.home() / "media-library" / "voices")), f"{name}.json")
    subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "spark4",
                    f"f={shlex.quote(rfile)}; [ -f \"$f\" ] && mv \"$f\" \"$f.bak-{shlex.quote(ts)}\" || true"], capture_output=True, timeout=30)
    sm.sh(["bash", str(sm.ENCODE), name, str(wav), text, "model-invented",
           f"Drama 3 built-in voice, seed {seed}; picked by the owner by ear in the Spark Media narrator audition ({r['caption'][:80]})"], timeout=900)
    cb(0.9)
    c = sm.db()
    try:
        meta = json.loads(r["meta"] or "{}"); meta["house_voice"] = name
        c.execute("UPDATE items SET meta=? WHERE id=?", (json.dumps(meta), r["id"])); c.commit()
    finally:
        c.close()
    if spec.get("default") or not house_voice():
        HOUSE_VOICE_FILE.parent.mkdir(parents=True, exist_ok=True)
        HOUSE_VOICE_FILE.write_text(name + "\n")
    sm.log(f"voice-adopt: audition item {r['id']} (seed {seed}) → house voice {name}; default narrator = {house_voice()}")
    return {"voice": name, "seed": seed, "default_narrator": house_voice()}


JOB_KINDS["voice-adopt"] = job_voice_adopt


def render_audition(c) -> str:
    rows = _audition_rows(c)
    if not rows:
        return ""
    cur = house_voice()
    items = []
    for x in rows:
        badge = (f' <b class="hv">✓ house voice “{html.escape(x["house"])}”{" · default narrator" if x["house"] == cur else ""}</b>' if x["house"] else "")
        items.append(f'<div class="vrow" id="aud{x["id"]}"><div><b>#{x["n"]}</b> · {html.escape(x["label"])} · {x["secs"]} s{badge}</div>'
                     f'<audio controls preload="none" src="{x["src"]}"></audio>'
                     f'<div><input type="text" class="aname" value="{html.escape(x["house"] or f"narrator-{x["n"]}")}" style="max-width:170px">'
                     f'<button class="vbtn go pick" data-id="{x["id"]}" style="font-size:16px;padding:10px 12px">⭐ Use this voice</button>'
                     + (f'<button class="vbtn stop mkdef" data-name="{html.escape(x["house"])}" style="font-size:16px;padding:10px 12px">Make default</button>' if x["house"] and x["house"] != cur else "")
                     + '</div></div>')
    return (f'<h3>🎧 Narrator audition — pick by ear</h3><p class="muted">Same script, {len(rows)} voices the Sparks can speak. Tap ⭐ on the ones you like '
            f'(2–3 is plenty). The first one you pick becomes the default narrator for films that need a voice. Default now: <b>{html.escape(cur or "nova (never picked)")}</b>.</p>'
            + "".join(items) + '<div id="pickstatus" class="muted"></div>'
            + """<script>(function(){
 document.querySelectorAll('.pick').forEach(b=>b.onclick=async()=>{const row=b.closest('.vrow');const name=row.querySelector('.aname').value.trim().toLowerCase();
  const st=document.getElementById('pickstatus');
  if(!/^[a-z0-9_-]{1,40}$/.test(name)){st.textContent='Voice name must be one word: letters, digits, - or _.';return;} b.disabled=true;st.textContent='Building voice “'+name+'” on the Sparks (about a minute)…';
  const r=await fetch('/api/voice-pick',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({item_id:+b.dataset.id,name:name})});const j=await r.json().catch(()=>({error:'bad reply'}));
  if(!r.ok||j.error){st.textContent='Problem: '+(j.error||r.status);b.disabled=false;return;}
  let errs=0;
  const poll=async()=>{try{const s=await (await fetch('/api/job/'+j.job)).json(); errs=0; if(s.status==='done'){st.textContent='✓ “'+name+'” is a house voice.';setTimeout(()=>location.reload(),1200);return;}
   if(s.status==='failed'){st.textContent='Failed: '+(s.error||'?');b.disabled=false;return;} st.textContent='Building “'+name+'”… '+Math.round((s.progress||0)*100)+'%';setTimeout(poll,3000);}catch(e){errs++; if(errs>10){st.textContent='Lost connection polling job #'+j.job;b.disabled=false;return;} setTimeout(poll,4000);}}; poll();});
 document.querySelectorAll('.mkdef').forEach(b=>b.onclick=async()=>{const st=document.getElementById('pickstatus');const r=await fetch('/api/voice-default',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:b.dataset.name})});
  const j=await r.json().catch(()=>({error:'bad reply'})); if(!r.ok||j.error) st.textContent='Problem: '+(j.error||r.status); else location.reload();});
})();</script>""")
