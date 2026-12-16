# Spark Media — Enhance + Remix buttons (2026-11-05)

Owner ask: two buttons on every video card in the library.
- **Enhance** (easy): re-render a liked clip at better quality — same prompt, same seed, same camera,
  MORE steps / higher resolution. Nothing else changes.
- **Remix** (harder): keep the clip's idea but change a couple of things — edit the prompt, optional new
  seed, optional shorter/longer cut — from the SAME first frame so the look carries over.

## Design (fits the house pipeline)

Both buttons land on the **item page** (`/item/<id>`) next to ⏩ Extend, written in spark_media.py +
episodes.py, as two new job kinds on the **h3 lane** (serialized with everything else):

- `POST /api/items/<id>/enhance {steps?, height?}` → job kind **enhance**
- `POST /api/items/<id>/remix {prompt?, seconds?, width?, height?, steps?, seed?}` → job kind **remix**

### job_enhance (episodes.py, h3 lane)
1. Load the item; require kind=video with a stored prompt (sidecar prompt or caption fallback).
2. Extract **first frame** (`first_frame()` already exists) — the look anchor.
3. Targets: steps = max(item steps or 20, 20) → 20 unless the item was Turbo (4/8) then 20;
   resolution: 768×448 → **1280×704**, 640×352 → 768×448 (one honest notch up, never a fantasy upscale).
   HD 15 s is banned (head OOM) → refuse enhance when duration > 7 s AND target height ≥ 700.
4. Re-render I2V on the first frame, same seed, full prompt, `render_i2v()`, `ensure_mode("fl2va")`.
5. Ingest with `tier="enhanced"`, meta `source_item=<id>`, caption `#<id> enhanced (<old>→<new>)`.

### job_remix (episodes.py, h3 lane)
Same pipeline, but prompt + seed + seconds can change (seconds 2-15, default = source duration rounded),
width/height default to the source's own. Caption `#<id> remix: <prompt[:60]>`, meta source_item.
Refuses ONLY when the item has no prompt at all and the owner left the box empty.

### Why this shape
- First-frame I2V is exactly how job_extend already carries a clip on — proven, keeps composition.
- H3 lane queue = one GPU job at a time, no engine fights; ensure_mode guarantees FL2VA and restores it.
- The buttons are small forms on the item page (ITEM_JS prompt() dialogs like Extend uses) — no new page,
  iPhone-frame friendly, and the result lands back in the library with a /job/<id> progress page.

## Status
- [x] routes in do_POST (spark_media.py)
- [x] job_enhance + job_remix in episodes.py, registered in JOB_KINDS + H3_LANE
- [x] item-page buttons + JS
- [x] live test on a real clip — **both proven 2026-11-05**: Enhance job 38 → item 488 (768×448 turbo → 1280×704
  20-step, 413 s); Remix job 39 → item 489 (first frame matches source look, animates toward the new prompt).
  Job 37 failed rc=127 ("from: command not found") — h3-image2video.sh was edited WHILE its bash was executing
  (bash reads scripts incrementally; an edit shifts offsets mid-run). Manual rerun of the same command rendered
  clean in 147 s. **Rule: never edit a render script while renders are in flight.**
- [x] service restart + /health check
- [x] **Owner-reported "Enhance isn't working" (17:0x): zero POSTs from the phone in the journal — Safari on
  iPhone swallowed the native confirm(). FIX: inline panels (enhancePanel/remixPanel with Run buttons), no
  confirm()/prompt() anywhere. House rule: owner-tapped phone buttons must never rely on native popups.**
- [x] Determinism/idempotence proven: job 40 (re-run of the same enhance) rendered 610 s → sha256-identical to
  item 488 → ingest deduped by sha12 and relinked. Same seed + same first frame + 20 steps = same output;
  re-tapping Enhance on an already-enhanced clip does NOT spam the library.
- [x] **Owner's first real phone tap (17:36, item 482): panel fired instantly; job 41 failed on an over-strict
  guard ("704x960 8 s OOM") that contradicted a proven render the same morning. FIX: full-size clips enhance
  IN PLACE at 20 steps; only small clips step resolution; cap = H3's 15 s window. Re-fired → job 42 → item 490
  (704x960, 20 steps, 11 min). Guard lesson: never refuse proven-possible work; refusals must show inline.**
