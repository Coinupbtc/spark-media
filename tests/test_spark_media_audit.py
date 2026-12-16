"""Comprehensive unit + HTTP integration tests for Spark Media audit fixes.

Runs against an isolated temp library + ephemeral ThreadingHTTPServer (zero writes to ~/media-library, zero GPU calls).
"""
from __future__ import annotations

import json
import sys
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest
from PIL import Image

HERE = Path(__file__).resolve().parent.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import episodes as EP  # noqa: E402
import spark_media as SM  # noqa: E402
import story_bible as SB  # noqa: E402


@pytest.fixture()
def sm_env(tmp_path, monkeypatch):
    lib = tmp_path / "media-library"
    cfg_path = tmp_path / "config.json"
    root_dir = tmp_path / "root"
    root_dir.mkdir(parents=True)
    cfg_path.write_text(json.dumps({
        "https_base": "https://example.ts.net:8121",
        "allowed_tailscale_users": ["demo@github"],
        "auto_describe": False,
        "roots": [{"path": str(root_dir), "label": "testroot", "kinds": ["image"], "min_bytes": 10}],
    }))
    monkeypatch.setattr(SM, "LIB", lib)
    monkeypatch.setattr(SM, "DB_PATH", lib / "library.sqlite")
    monkeypatch.setattr(SM, "STORE", lib / "store")
    monkeypatch.setattr(SM, "THUMBS", lib / "thumbs")
    monkeypatch.setattr(SM, "STRIPS", lib / "strips")
    monkeypatch.setattr(SM, "CAST_DIR", lib / "cast")
    monkeypatch.setattr(SM, "COMPILES", lib / "compiles")
    monkeypatch.setattr(SM, "CONFIG", cfg_path)
    monkeypatch.setattr(SM, "_SCHEMA_DONE", False)
    monkeypatch.setattr(SM, "_FTS_OK", False)
    srv = ThreadingHTTPServer(("127.0.0.1", 0), SM.Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        yield {"base": f"http://127.0.0.1:{port}", "lib": lib, "root": root_dir, "cfg": cfg_path}
    finally:
        srv.shutdown()
        srv.server_close()


def _req(url: str, method: str = "GET", body: dict | None = None, headers: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def _make_png(path: Path, color=(40, 120, 200)) -> Path:
    im = Image.new("RGB", (64, 64), color)
    im.save(path)
    return path


def test_symlink_scan_reports_zero_new_on_rescan(sm_env):
    real = _make_png(sm_env["root"] / "real.png")
    sym = sm_env["root"] / "link.png"
    sym.symlink_to(real)
    r1 = SM.scan()
    assert r1["new"] == 1
    assert r1["total"] == 1
    r2 = SM.scan()
    assert r2["new"] == 0
    assert r2["total"] == 1


def test_auth_boundary_and_likes_and_security_headers(sm_env):
    img = _make_png(sm_env["root"] / "pic.png")
    st, hdrs, raw = _req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(img), "project": "demo", "prompt": "a bright mountain"})
    assert st == 200
    assert hdrs.get("X-Content-Type-Options") == "nosniff"
    assert hdrs.get("X-Frame-Options") == "DENY"
    iid = json.loads(raw)["id"]

    # Unauthenticated proxied request is rejected on ALL mutating endpoints (like, compile, episodes, ingest)
    for ep, payload in (
        ("/api/like", {"id": iid, "liked": True}),
        ("/api/compile", {"clips": [{"id": iid}]}),
        ("/api/episodes", {"show": {"name": "X"}, "shots": [{"place": "a", "action": "b"}]}),
        ("/api/ingest", {"path": str(img)}),
    ):
        code, _, _ = _req(f"{sm_env['base']}{ep}", "POST", payload, headers={"X-Forwarded-For": "100.64.0.1"})
        assert code == 403, f"expected 403 for unauth proxied {ep}, got {code}"

    # Authenticated Tailscale owner CAN like, but STILL cannot call local-only /api/ingest
    code, _, raw = _req(f"{sm_env['base']}/api/like", "POST", {"id": iid, "liked": True},
                        headers={"Tailscale-User-Login": "demo@github", "Sec-Fetch-Site": "same-origin"})
    assert code == 200 and json.loads(raw)["liked"] is True

    code, _, _ = _req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(img)},
                      headers={"Tailscale-User-Login": "demo@github"})
    assert code == 403

    # Cross-site fetch is blocked even with Tailscale header
    code, _, _ = _req(f"{sm_env['base']}/api/like", "POST", {"id": iid, "liked": False},
                      headers={"Tailscale-User-Login": "demo@github", "Sec-Fetch-Site": "cross-site"})
    assert code == 403

    # ?tag=liked matches liked item cleanly without FTS false positives
    img2 = _make_png(sm_env["root"] / "pic2.png", color=(200, 50, 50))
    st2, _, raw2 = _req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(img2), "project": "demo", "prompt": "she liked the red sunset"})
    assert st2 == 200
    iid2 = json.loads(raw2)["id"]
    code, _, page_html = _req(f"{sm_env['base']}/?tag=liked")
    assert code == 200
    text = page_html.decode()
    assert f'/item/{iid}"' in text
    assert f'/item/{iid2}"' not in text


def test_injection_path_traversal_and_xss_blocked(sm_env):
    # Shell injection in cast.name rejected in POST /api/episodes
    bad_plan = {
        "show": {"name": "Evil", "cast": {"bad;rm -rf /": {"look": "x"}}},
        "shots": [{"place": "room", "action": "stand"}],
    }
    code, _, raw = _req(f"{sm_env['base']}/api/episodes", "POST", bad_plan)
    assert code == 400 and "name" in raw.decode().lower()

    # Raw filesystem paths rejected in /api/ref-test and /api/episodes still
    code, _, _ = _req(f"{sm_env['base']}/api/ref-test", "POST", {"prompt": "hi", "image": "/etc/passwd"})
    assert code == 400
    code, _, _ = _req(f"{sm_env['base']}/api/episodes", "POST", {
        "show": {"name": "Good"},
        "shots": [{"place": "room", "action": "a", "still": "/etc/passwd"}],
    })
    assert code == 400

    # Stored XSS in also_paths is escaped on /item/<id>
    img = _make_png(sm_env["root"] / "xss.png")
    st, _, raw = _req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(img), "project": "xss"})
    iid = json.loads(raw)["id"]
    c = SM.db()
    c.execute("UPDATE items SET also_paths=? WHERE id=?", ("<script>alert(1)</script>\n/tmp/a", iid))
    c.commit(); c.close()
    code, _, page = _req(f"{sm_env['base']}/item/{iid}")
    assert code == 200
    assert "<script>alert(1)</script>" not in page.decode()
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page.decode()

    # Non-integer route IDs return 404 (not 500)
    for bad in ("/item/abc", "/cast/abc", "/job/abc", "/castref/abc.png"):
        code, _, _ = _req(f"{sm_env['base']}{bad}")
        assert code == 404


def test_showrunner_merged_features_and_episode_fixes(sm_env):
    # Create two shows sharing a character name 'alex' (cast uniqueness scoped to show_id!)
    plan1 = {
        "show": {
            "name": "Noir Desk", "logline": "A tired detective investigates midnight signals.",
            "style": "Live-action moody neo-noir", "palette": "teal shadows, amber lamps",
            "camera_style": "35mm handheld", "avoid": "no captions",
            "places": {"office": "a rain-streaked detective office"},
            "sound": {"office": "steady rain on glass"},
            "cast": {"alex": {"look": "Alex, 40s detective in trench coat", "voice": "dry gravelly baritone"}},
            "continuity": [{"kind": "fact", "text": "brass compass on Alex's desk", "visual": True, "character": "alex"},
                           {"kind": "joke", "text": "Alex always forgets the umbrella", "visual": False, "character": "alex"}],
        },
        "episode": {"code": "EP01", "name": "Signal"},
        "shots": [
            {"no": 1, "place": "office", "action": "Alex inspects the tape reel.", "cast": ["alex"],
             "shot_size": "close-up", "camera": "slow push-in", "lines": [{"who": "alex", "text": "Play it back."}], "seconds": 5},
        ],
    }
    code, _, raw1 = _req(f"{sm_env['base']}/api/episodes", "POST", plan1)
    assert code == 200
    r1 = json.loads(raw1)
    show1, ep1 = r1["show_id"], r1["episode_id"]

    plan2 = {
        "show": {"name": "Mars Colony", "style": "Hard sci-fi", "cast": {"alex": {"look": "Alex, young botanist in white suit"}}},
        "episode": {"code": "EP01", "name": "Dust"},
        "shots": [{"no": 1, "place": "dome", "action": "Alex checks seedlings.", "cast": ["alex"], "seconds": 5}],
    }
    code, _, raw2 = _req(f"{sm_env['base']}/api/episodes", "POST", plan2)
    assert code == 200

    # GET /api/shows/<id>/context returns Showrunner-style compact context
    code, _, ctx = _req(f"{sm_env['base']}/api/shows/{show1}/context")
    assert code == 200
    ctx_s = ctx.decode()
    assert "Noir Desk" in ctx_s and "brass compass" in ctx_s and "trench coat" in ctx_s

    # GET /api/shows/<id>/story returns deterministic continuity suggestions
    code, _, st_raw = _req(f"{sm_env['base']}/api/shows/{show1}/story")
    assert code == 200
    st_j = json.loads(st_raw)
    assert any("umbrella" in cb["text"] for cb in st_j["suggestions"]["callbacks"])

    # POST /api/shows/<id>/quick compiles natural-language scene with visual continuity & no kids-show bleed
    code, _, q_raw = _req(f"{sm_env['base']}/api/shows/{show1}/quick", "POST", {"text": "Alex opens a drawer in the office."})
    assert code == 200
    q_j = json.loads(q_raw)
    assert "brass compass" in q_j["prompt"]
    assert "child's eye level" not in q_j["prompt"]
    assert "alex" in q_j["parts"]["cast"]

    # Add shot, duplicate, reorder, compile, and verify ref_prompt honors prompt_override
    code, _, s2 = _req(f"{sm_env['base']}/api/episodes/{ep1}/shots", "POST", {"place": "office", "action": "Phone rings.", "seconds": 4})
    assert code == 200
    sid2 = json.loads(s2)["shot_id"]
    code, _, s3 = _req(f"{sm_env['base']}/api/shots/{sid2}/duplicate", "POST", {})
    assert code == 200
    sid3 = json.loads(s3)["shot_id"]
    code, _, ro = _req(f"{sm_env['base']}/api/episodes/{ep1}/reorder", "POST", {"order": [sid3, sid2]})
    assert code == 200 and json.loads(ro)["ok"] is True

    # POST /api/episodes/<id>/render forwards reseed + continuity + restore_mode
    code, _, rj = _req(f"{sm_env['base']}/api/episodes/{ep1}/render", "POST", {"tier": "rough", "reseed": True, "continuity": False, "restore_mode": False})
    assert code == 200
    jid = json.loads(rj)["job"]
    c = SM.db()
    spec = json.loads(c.execute("SELECT spec FROM jobs WHERE id=?", (jid,)).fetchone()["spec"])
    c.close()
    assert spec["reseed"] is True and spec["continuity"] is False and spec["restore_mode"] is False

    # GET /api/h3-busy reflects the queued h3 job
    code, _, busy_raw = _req(f"{sm_env['base']}/api/h3-busy")
    assert code == 200
    bj = json.loads(busy_raw)
    assert bj["busy"] is True and bj["queued"] >= 1

    # Retake rejects arbitrary raw path in i2v-last:<path>
    code, _, _ = _req(f"{sm_env['base']}/api/shots/{sid2}/retake", "POST", {"mode": "i2v-last:/etc/passwd"})
    assert code == 400

    # needs_upstream ignores infra crashes (empty path)
    assert not EP.needs_upstream({"takes": [{"tier": "rough", "verdict": "", "path": ""}] * 4}, "rough")
    assert EP.needs_upstream({"takes": [{"tier": "rough", "verdict": "no_good", "path": "a.mp4"}] * 3}, "rough")

    # ref_prompt honors prompt_override
    c = SM.db()
    ep_loaded = EP.load_episode(c, ep1)
    c.close()
    sh0 = dict(ep_loaded["shots"][0], prompt_override="CUSTOM OVERRIDE PROMPT")
    assert EP.ref_prompt(ep_loaded, sh0, ["alex"]) == "CUSTOM OVERRIDE PROMPT"


def test_cast_uniqueness_enforced_on_fresh_and_legacy_dbs(sm_env):
    import sqlite3

    # Fresh DB enforces (show_id, name) uniqueness per show and global uniqueness for show_id IS NULL
    c = SM.db()
    c.execute("INSERT INTO cast(name, show_id) VALUES ('maya', 10)")
    c.execute("INSERT INTO cast(name, show_id) VALUES ('maya', 11)")
    with pytest.raises(sqlite3.IntegrityError):
        c.execute("INSERT INTO cast(name, show_id) VALUES ('maya', 10)")
    c.execute("INSERT INTO cast(name, show_id) VALUES ('maya', NULL)")
    with pytest.raises(sqlite3.IntegrityError):
        c.execute("INSERT INTO cast(name, show_id) VALUES ('maya', NULL)")
    c.close()

    # Legacy DB (old global `name TEXT UNIQUE`) migrates while preserving IDs and enforcing both scopes
    old = sqlite3.connect(":memory:")
    old.row_factory = sqlite3.Row
    old.execute(
        "CREATE TABLE cast (id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, created_at TEXT, seed INTEGER, "
        "look_item INTEGER, ref_text TEXT DEFAULT '', voice_ok INTEGER DEFAULT 0, notes TEXT DEFAULT '')"
    )
    old.execute("INSERT INTO cast(id, name) VALUES (42, 'zoe')")
    EP.ensure_schema(old)
    assert [r["id"] for r in old.execute("SELECT id FROM cast WHERE name='zoe'")] == [42]
    old.execute("INSERT INTO cast(name, show_id) VALUES ('zoe', 1)")
    old.execute("INSERT INTO cast(name, show_id) VALUES ('zoe', 2)")
    with pytest.raises(sqlite3.IntegrityError):
        old.execute("INSERT INTO cast(name, show_id) VALUES ('zoe', 1)")
    with pytest.raises(sqlite3.IntegrityError):
        old.execute("INSERT INTO cast(name, show_id) VALUES ('zoe', NULL)")
    old.close()


def test_feedback_thumbs_down_and_notes(sm_env):
    img = _make_png(sm_env["root"] / "fb1.png", color=(40, 120, 200))
    st, _, raw = _req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(img), "project": "taste", "prompt": "warm sunset"})
    assert st == 200
    iid = json.loads(raw)["id"]

    # Auth boundary on /api/feedback
    code, _, _ = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": iid, "rating": "disliked"},
                      headers={"X-Forwarded-For": "100.64.0.1"})
    assert code == 403
    code, _, _ = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": iid, "rating": "disliked"},
                      headers={"Tailscale-User-Login": "demo@github", "Sec-Fetch-Site": "cross-site"})
    assert code == 403

    hdr = {"Tailscale-User-Login": "demo@github", "Sec-Fetch-Site": "same-origin"}

    # Invalid rating rejected
    code, _, _ = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": iid, "rating": "meh"}, headers=hdr)
    assert code == 400

    # Dislike with note (including XSS payload to verify escaping)
    note_txt = "face warped at 3s <script>alert(1)</script>"
    code, _, raw = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": iid, "rating": "disliked", "note": note_txt}, headers=hdr)
    assert code == 200
    j = json.loads(raw)
    assert j["rating"] == "disliked" and j["disliked"] is True and j["liked"] is False
    assert j["note"] == note_txt

    # Filter ?tag=disliked shows it; ?tag=liked does not; XSS is escaped on gallery and item page
    code, _, page_dis = _req(f"{sm_env['base']}/?tag=disliked")
    assert code == 200
    html_dis = page_dis.decode()
    assert f'/item/{iid}"' in html_dis
    assert "face warped at 3s" in html_dis
    assert "<script>alert(1)</script>" not in html_dis
    assert 'data-rating="disliked"' in html_dis

    code, _, page_item = _req(f"{sm_env['base']}/item/{iid}")
    assert code == 200
    html_item = page_item.decode()
    assert "👎 Dislike" in html_item and "♥ Like" in html_item
    assert "<script>alert(1)</script>" not in html_item
    assert "face warped at 3s" in html_item

    code, _, page_liked = _req(f"{sm_env['base']}/?tag=liked")
    assert f'/item/{iid}"' not in page_liked.decode()

    # Switching to liked with a note clears disliked (mutual exclusion)
    code, _, raw = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": iid, "rating": "liked", "note": "great lighting"}, headers=hdr)
    assert code == 200
    j = json.loads(raw)
    assert j["rating"] == "liked" and j["liked"] is True and j["disliked"] is False and j["note"] == "great lighting"

    # GET /api/feedback and GET /api/feedback.md + taste-feedback.md file
    code, _, raw_fb = _req(f"{sm_env['base']}/api/feedback?rating=liked")
    assert code == 200
    items = json.loads(raw_fb)
    assert len(items) == 1 and items[0]["id"] == iid and items[0]["note"] == "great lighting"

    code, _, raw_md = _req(f"{sm_env['base']}/api/feedback.md")
    assert code == 200
    md = raw_md.decode()
    assert "## Liked (More Like This) (1)" in md and "great lighting" in md

    taste_file = sm_env["lib"] / "taste-feedback.md"
    assert taste_file.exists() and "great lighting" in taste_file.read_text(encoding="utf-8")

    # Untoggling rating preserves the comment as a neutral comment; clearing note too removes the row
    code, _, raw = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": iid, "rating": ""}, headers=hdr)
    assert code == 200 and json.loads(raw)["rating"] == "" and json.loads(raw)["note"] == "great lighting"
    code, _, raw_cmt = _req(f"{sm_env['base']}/?tag=commented")
    assert code == 200 and f'/item/{iid}"' in raw_cmt.decode()

    code, _, raw = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": iid, "rating": "", "note": ""}, headers=hdr)
    assert code == 200 and json.loads(raw)["rating"] == "" and json.loads(raw)["note"] == ""
    code, _, raw_fb2 = _req(f"{sm_env['base']}/api/feedback")
    assert json.loads(raw_fb2) == []


def test_taste_digest_archive_restore_and_30d_purge(sm_env, monkeypatch, tmp_path):
    import taste_digest as TD

    prof = tmp_path / "media-taste-profile.md"
    monkeypatch.setattr(TD, "DEFAULT_PROFILE_PATH", prof)
    monkeypatch.setattr(
        TD,
        "_call_local_llm",
        lambda corpus, now_iso, timeout=90.0: (
            "---\ntitle: Owner Media Taste Profile\n---\n\n## Quick Rules for AI Generators (Read Before Rendering)\n- Avoid warped faces\n- Prefer warm cinematic lighting\n",
            "deepseek-v4.1-flash-mock",
        ),
    )

    hdr = {"Tailscale-User-Login": "demo@github", "Sec-Fetch-Site": "same-origin"}

    # Ingest 3 distinct images: 1 liked, 2 disliked
    p_like = _make_png(sm_env["root"] / "good.png", color=(20, 180, 90))
    p_dis1 = _make_png(sm_env["root"] / "bad1.png", color=(180, 20, 20))
    p_dis2 = _make_png(sm_env["root"] / "bad2.png", color=(90, 90, 20))
    id_like = json.loads(_req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(p_like), "project": "mv", "prompt": "golden hour portrait"})[2])["id"]
    id_dis1 = json.loads(_req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(p_dis1), "project": "mv", "prompt": "muddy dark shot"})[2])["id"]
    id_dis2 = json.loads(_req(f"{sm_env['base']}/api/ingest", "POST", {"path": str(p_dis2), "project": "mv", "prompt": "warped hand"})[2])["id"]

    # Auth boundary on new mutating endpoints
    for ep, pl in (
        ("/api/feedback/digest", {"force": True}),
        ("/api/feedback/restore", {"id": id_dis1}),
        ("/api/feedback/purge-one", {"id": id_dis1}),
    ):
        c_unauth, _, _ = _req(f"{sm_env['base']}{ep}", "POST", pl, headers={"X-Forwarded-For": "100.64.0.1"})
        assert c_unauth == 403

    # Rate items with notes
    assert _req(f"{sm_env['base']}/api/feedback", "POST", {"id": id_like, "rating": "liked", "note": "warm lighting"}, headers=hdr)[0] == 200
    assert _req(f"{sm_env['base']}/api/feedback", "POST", {"id": id_dis1, "rating": "disliked", "note": "too dark"}, headers=hdr)[0] == 200
    assert _req(f"{sm_env['base']}/api/feedback", "POST", {"id": id_dis2, "rating": "disliked", "note": "warped face <script>x</script>"}, headers=hdr)[0] == 200

    # Run digest -> writes profile, keeps liked visible, archives both disliked items
    code, _, raw = _req(f"{sm_env['base']}/api/feedback/digest", "POST", {"force": True}, headers=hdr)
    assert code == 200
    dj = json.loads(raw)
    assert dj["ok"] is True and dj["archived_now"] == 2
    assert prof.exists() and "Avoid warped faces" in prof.read_text(encoding="utf-8")

    # Main gallery still shows liked, hides archived dislikes
    main_html = _req(f"{sm_env['base']}/")[2].decode()
    assert f'/item/{id_like}"' in main_html
    assert f'/item/{id_dis1}"' not in main_html
    assert f'/item/{id_dis2}"' not in main_html

    # /archived shows both dislikes with escaped note; /taste & /api/taste-profile.md show profile
    arch_html = _req(f"{sm_env['base']}/archived")[2].decode()
    assert "too dark" in arch_html and "warped face" in arch_html and "<script>x</script>" not in arch_html
    taste_html = _req(f"{sm_env['base']}/taste")[2].decode()
    assert "Avoid warped faces" in taste_html
    assert "Avoid warped faces" in _req(f"{sm_env['base']}/api/taste-profile.md")[2].decode()

    # Restore dis1 -> returns to main gallery
    code, _, raw_r = _req(f"{sm_env['base']}/api/feedback/restore", "POST", {"id": id_dis1}, headers=hdr)
    assert code == 200 and json.loads(raw_r)["restored"] is True
    assert f'/item/{id_dis1}"' in _req(f"{sm_env['base']}/")[2].decode()

    # Backdate dis2 archive timestamp to 31 days ago and run 30-day purge
    c = SM.db()
    store_p2 = Path(c.execute("SELECT store_path FROM items WHERE id=?", (id_dis2,)).fetchone()["store_path"])
    assert store_p2.exists()
    c.execute("UPDATE feedback SET archived_at='2020-01-01T00:00:00' WHERE item_id=?", (id_dis2,))
    c.commit()
    pres = TD.purge_expired_archives(c, days=30)
    assert pres["purged"] == 1 and id_dis2 in pres["ids"]
    assert not store_p2.exists()
    # Original file untouched by default (safe purge_originals=False)
    assert p_dis2.exists()
    # Purged hash tombstone blocks re-ingestion by scanner
    re_id, is_new = SM._ingest_file_ex(c, p_dis2, project="mv")
    assert re_id is None and is_new is False
    # Lesson remains recorded in purged_hashes for future digests
    purged_row = c.execute("SELECT note FROM purged_hashes").fetchone()
    assert purged_row is not None and "warped face" in purged_row["note"]
    c.close()


def test_homepage_play_neutral_comments_scroll_and_parts_tab(sm_env):
    import taste_digest as TD

    hdr = {"Tailscale-User-Login": "demo@github", "Sec-Fetch-Site": "same-origin"}

    # Insert a combined video + 2 shorter component clips in the same multi-clip folder + 1 audio item
    c = SM.db()
    for idx, (sha, kind, ext, dur, orig) in enumerate((
        ("a" * 64, "video", ".mp4", 22.6, "/proj/punch-it/punch-it-final.mp4"),
        ("b" * 64, "video", ".mp4", 4.5, "/proj/punch-it/h3-20261103_080215-shot1.mp4"),
        ("c" * 64, "video", ".mp4", 4.5, "/proj/punch-it/h3-20261103_080406-shot2.mp4"),
        ("d" * 64, "audio", ".wav", 6.2, "/proj/voice/sample.wav"),
    ), start=1):
        c.execute(
            "INSERT INTO items(sha256,sha12,kind,ext,store_path,orig_path,project,tier,duration,created_at,ingested_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (sha, sha[:12], kind, ext, orig, orig, "punch-it", "full", dur, f"2026-12-02T10:00:0{idx}", "2026-12-02T10:00:00"),
        )
    c.commit()
    res_parts = TD.refresh_parts(c)
    assert res_parts["parts"] == 2
    full_id = c.execute("SELECT id FROM items WHERE orig_path LIKE '%punch-it-final.mp4'").fetchone()["id"]
    part1_id = c.execute("SELECT id FROM items WHERE orig_path LIKE '%shot1.mp4'").fetchone()["id"]
    aud_id = c.execute("SELECT id FROM items WHERE kind='audio'").fetchone()["id"]
    c.close()

    # Homepage shows combined video + audio with inline play buttons, hides shorter source clips
    home_html = _req(f"{sm_env['base']}/")[2].decode()
    assert f'/item/{full_id}"' in home_html
    assert f'/item/{aud_id}"' in home_html
    assert f'/item/{part1_id}"' not in home_html
    assert f'data-play="{full_id}"' in home_html
    assert f'data-play="{aud_id}"' in home_html
    assert f'data-cmt="{full_id}"' in home_html

    # Segregated Source clips tab (?parts=1) shows the shorter component clips with parent label
    parts_html = _req(f"{sm_env['base']}/?parts=1")[2].decode()
    assert f'/item/{part1_id}"' in parts_html
    assert "punch-it-final.mp4" in parts_html
    assert f'/item/{full_id}"' not in parts_html

    # Neutral comment (no like/dislike) works and appears on homepage, item page, and ?tag=commented
    code, _, raw = _req(f"{sm_env['base']}/api/feedback", "POST", {"id": full_id, "rating": "", "note": "great video, bad audio"}, headers=hdr)
    assert code == 200
    j = json.loads(raw)
    assert j["rating"] == "" and j["note"] == "great video, bad audio"
    assert "great video, bad audio" in _req(f"{sm_env['base']}/")[2].decode()
    assert "great video, bad audio" in _req(f"{sm_env['base']}/item/{full_id}")[2].decode()
    assert f'/item/{full_id}"' in _req(f"{sm_env['base']}/?tag=commented")[2].decode()

    # Infinite scroll partial endpoint returns clean JSON batch
    code, _, raw_p = _req(f"{sm_env['base']}/?page=1&partial=1")
    assert code == 200
    pj = json.loads(raw_p)
    assert pj["page"] == 1 and pj["count"] == 2 and pj["total"] == 2 and pj["has_more"] is False
    assert f'data-play="{full_id}"' in pj["html"]


def test_duration_filter_and_sort_gallery_and_api(sm_env, monkeypatch):
    c = SM.db()
    fixtures = [
        ("1" * 64, "image", ".png", None, "2026-12-06T10:00:01", "photo-still.png", ""),
        ("2" * 64, "video", ".mp4", 6.0, "2026-12-06T10:00:02", "clip-6s.mp4", "mv-studio"),
        ("3" * 64, "video", ".mp4", 15.1, "2026-12-06T10:00:03", "single-h3-15s.mp4", "mv-studio"),
        ("9" * 64, "video", ".mp4", 20.0, "2026-12-06T10:00:03", "exact-20s.mp4", "mv-studio"),
        ("4" * 64, "video", ".mp4", 28.9, "2026-12-06T10:00:04", "stitched-30s.mp4", "mv-studio"),
        ("5" * 64, "video", ".mp4", 75.0, "2026-12-06T10:00:05", "mv-75s.mp4", "mv-studio"),
        ("6" * 64, "audio", ".mp3", 12.0, "2026-12-06T10:00:06", "line-12s.mp3", "mv-studio"),
        ("7" * 64, "audio", ".mp3", 140.0, "2026-12-06T10:00:07", "song-2m20.mp3", "mv-studio"),
        ("8" * 64, "audio", ".mp3", 205.5, "2026-12-06T10:00:08", "song-3m25.mp3", "mv-studio"),
    ]
    ids = {}
    for sha, kind, ext, dur, ts, name, proj in fixtures:
        cur = c.execute(
            "INSERT INTO items(sha256,sha12,kind,ext,store_path,orig_path,project,tier,duration,created_at,ingested_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (sha, sha[:12], kind, ext, f"/tmp/{name}", f"/tmp/{name}", proj, "full", dur, ts, ts),
        )
        ids[name] = cur.lastrowid
    c.commit()
    c.close()

    # Preset 20s+ includes exact 20.0s boundary + longer, excludes photos and <=15.1s single clips
    code, _, raw = _req(f"{sm_env['base']}/?dur=20s%2B")
    assert code == 200
    h = raw.decode()
    assert 'name="dur" class="on"' in h and 'name="sort"' in h
    assert "Audio / Songs" in h
    assert '<option value="" selected></option>' not in h  # blank project excluded
    assert 'href="/?kind=image">Photos</a>' in h  # Photos chip strips dur=20s+
    for keep in ("exact-20s.mp4", "stitched-30s.mp4", "mv-75s.mp4", "song-2m20.mp3", "song-3m25.mp3"):
        assert f'/item/{ids[keep]}"' in h
    for drop in ("photo-still.png", "clip-6s.mp4", "single-h3-15s.mp4", "line-12s.mp3"):
        assert f'/item/{ids[drop]}"' not in h

    # On Photos tab, 20s+ / 1m+ quick chips strip kind=image so tapping them shows results
    h_img = _req(f"{sm_env['base']}/?kind=image")[2].decode()
    assert 'href="/?dur=20s%2B"' in h_img and 'href="/?dur=1m%2B"' in h_img

    # Preset 1m+ combined with kind=video returns only the 75s MV
    h_mv = _req(f"{sm_env['base']}/?kind=video&dur=1m%2B")[2].decode()
    assert f'/item/{ids["mv-75s.mp4"]}"' in h_mv
    assert f'/item/{ids["stitched-30s.mp4"]}"' not in h_mv
    assert f'/item/{ids["song-2m20.mp3"]}"' not in h_mv

    # Preset 3m+ returns only the 205.5s song
    h_3m = _req(f"{sm_env['base']}/?dur=3m%2B")[2].decode()
    assert f'/item/{ids["song-3m25.mp3"]}"' in h_3m
    assert f'/item/{ids["song-2m20.mp3"]}"' not in h_3m

    # Preset short (<20s) includes 6s, 15.1s, 12s but NOT exact 20.0s, photos (NULL), or 28.9s+
    h_sh = _req(f"{sm_env['base']}/?dur=short")[2].decode()
    for keep in ("clip-6s.mp4", "single-h3-15s.mp4", "line-12s.mp3"):
        assert f'/item/{ids[keep]}"' in h_sh
    for drop in ("photo-still.png", "exact-20s.mp4", "stitched-30s.mp4", "song-2m20.mp3"):
        assert f'/item/{ids[drop]}"' not in h_sh

    # Custom numeric min_dur / max_dur bounds work, show synthetic custom range option, and normalize -0
    h_rng = _req(f"{sm_env['base']}/?min_dur=25&max_dur=150")[2].decode()
    assert 'value="__custom__" selected disabled' in h_rng
    for keep in ("stitched-30s.mp4", "mv-75s.mp4", "song-2m20.mp3"):
        assert f'/item/{ids[keep]}"' in h_rng
    for drop in ("single-h3-15s.mp4", "exact-20s.mp4", "song-3m25.mp3", "photo-still.png"):
        assert f'/item/{ids[drop]}"' not in h_rng

    h_neg0 = _req(f"{sm_env['base']}/?min_dur=-0")[2].decode()
    assert 'name="min_dur" value="0"' in h_neg0 and 'value="-0"' not in h_neg0

    code_bad, _, raw_bad = _req(f"{sm_env['base']}/?dur=bogus&min_dur=nan&max_dur=-5&sort=drop_table")
    assert code_bad == 200
    assert f'/item/{ids["photo-still.png"]}"' in raw_bad.decode()

    # Photos + duration shows helpful recovery link
    h_img_dur = _req(f"{sm_env['base']}/?kind=image&dur=1m%2B")[2].decode()
    assert "Photos don’t have a duration" in h_img_dur

    # Sort longest puts 205.5s first and NULL photo last; shortest puts 6s first and NULL photo last
    h_long = _req(f"{sm_env['base']}/?sort=longest")[2].decode()
    assert 'name="sort" class="on"' in h_long
    assert h_long.index(f'/item/{ids["song-3m25.mp3"]}"') < h_long.index(f'/item/{ids["mv-75s.mp4"]}"') < h_long.index(f'/item/{ids["photo-still.png"]}"')
    h_short = _req(f"{sm_env['base']}/?sort=shortest")[2].decode()
    assert h_short.index(f'/item/{ids["clip-6s.mp4"]}"') < h_short.index(f'/item/{ids["song-3m25.mp3"]}"') < h_short.index(f'/item/{ids["photo-still.png"]}"')

    # Infinite scroll partial & data-qs preserve dur & sort across pages (force per=2)
    orig_q = SM._gallery_query
    monkeypatch.setattr(SM, "_gallery_query", lambda *a, **kw: orig_q(*a, **{**kw, "per": 2}))
    h_pg1 = _req(f"{sm_env['base']}/?dur=1m%2B&sort=longest")[2].decode()
    assert 'data-next-page="2"' in h_pg1
    assert 'data-qs="dur=1m%2B&amp;sort=longest"' in h_pg1
    pj = json.loads(_req(f"{sm_env['base']}/?dur=1m%2B&sort=longest&page=2&partial=1")[2])
    assert pj["total"] == 3 and pj["count"] == 1 and pj["has_more"] is False
    assert f'/item/{ids["mv-75s.mp4"]}"' in pj["html"]
    monkeypatch.setattr(SM, "_gallery_query", orig_q)

    # /api/items.json supports dur, min_dur/max_dur, malformed params, kind, sort
    api_rows = json.loads(_req(f"{sm_env['base']}/api/items.json?kind=audio&dur=2m%2B&sort=longest")[2])
    assert [r["id"] for r in api_rows] == [ids["song-3m25.mp3"], ids["song-2m20.mp3"]]
    api_custom = json.loads(_req(f"{sm_env['base']}/api/items.json?min_dur=20&max_dur=30&sort=shortest")[2])
    assert [r["id"] for r in api_custom] == [ids["exact-20s.mp4"], ids["stitched-30s.mp4"]]
    code_api_bad, _, raw_api_bad = _req(f"{sm_env['base']}/api/items.json?dur=nope&min_dur=inf&max_dur=abc&sort=bad")
    assert code_api_bad == 200 and len(json.loads(raw_api_bad)) == len(fixtures)

    # Audio detail page shows duration cleanly
    h_aud_item = _req(f"{sm_env['base']}/item/{ids['song-3m25.mp3']}")[2].decode()
    assert "3:25" in h_aud_item
