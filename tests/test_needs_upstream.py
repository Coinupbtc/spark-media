"""Episode shots stop re-seeding after 3 failed takes (2026-11-19, peer report fix 3c). No GPU, no DB: stubbed.
    python3 tests/test_needs_upstream.py
"""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
import episodes as E  # noqa: E402

fails = []


def check(name, cond, info=""):
    print(("PASS " if cond else "FAIL ") + name + (f"  ({info})" if info and not cond else ""))
    if not cond:
        fails.append(name)


def take(verdict, tier="rough", reasons=("stray words",)):
    return {"tier": tier, "verdict": verdict, "seed": 0, "path": "x.mp4", "qa": {"ok": verdict == "good", "reasons": list(reasons)}}


def test_needs_upstream():
    fails.clear()
    check("3 failed takes -> needs upstream", E.needs_upstream({"takes": [take("no_good")] * 3}, "rough"))
    check("2 failed takes -> not yet", not E.needs_upstream({"takes": [take("no_good")] * 2}, "rough"))
    check("a good take -> never", not E.needs_upstream({"takes": [take("no_good")] * 3 + [take("good")]}, "rough"))
    check("a circled take -> never", not E.needs_upstream({"takes": [take("no_good")] * 4 + [take("circled")]}, "rough"))
    check("other tier does not count", not E.needs_upstream({"takes": [take("no_good", "final")] * 3}, "rough"))
    check("_qa: dict, JSON text, empty", E._qa({"qa": {"a": 1}}) == {"a": 1} and E._qa({"qa": '{"a": 2}'}) == {"a": 2} and E._qa({"qa": ""}) == {})

    # job_episode with everything around the loop stubbed: which shots get rendered?
    class C:
        def execute(self, *a, **k):
            return self

        def commit(self):
            pass

        def close(self):
            pass

    ep = {"episode": {"id": 1, "name": "t", "seed_base": 1000, "retakes": 1, "continuity": 0},
          "shots": [{"id": 11, "no": 1, "place": "a", "takes": [take("no_good")] * 3},
                    {"id": 12, "no": 2, "place": "a", "takes": [take("no_good")]},
                    {"id": 13, "no": 3, "place": "a", "takes": []}]}
    rendered, logs = [], []

    def fake_render(c, ep_, s, tier, mode, seed, cb=None):
        rendered.append(s["no"])
        s["takes"].append(take("no_good"))
        return {"qa": {"ok": False, "reasons": ["stray words"]}}

    import types
    orig = (E.sm, E._ep, E.render_shot, E.dailies, E.h3_mode, E.h3_model, E.log, E.shot_reference)
    try:
        E.bind(types.SimpleNamespace(db=lambda: C(), fmt_dur=lambda x: str(x)))
        E._ep = lambda c, i: ep
        E.render_shot = fake_render
        E.dailies = lambda c, ep_, tier, run_log: (logs.extend(run_log), {"ok": 0, "total": 0})[1]
        E.h3_mode = lambda: "fl2va"
        E.h3_model = lambda: "h3"
        E.log = lambda m: None
        E.shot_reference = lambda c, ep_, s: (None, [])
        E.job_episode(1, {"episode_id": 1, "tier": "rough", "assemble": False, "deliver": False}, lambda p: None)
        check("shot 1 (3 failed takes) is skipped", 1 not in rendered, rendered)
        check("shots 2 and 3 render (1 + retakes = 2 seeds each)", rendered.count(2) == 2 and rendered.count(3) == 2, rendered)
        check("the run log says why shot 1 was skipped", any(l.startswith("shot 1: 3+ takes failed QA (stray words)") for l in logs), logs)
        rendered.clear()
        E.job_episode(1, {"episode_id": 1, "tier": "rough", "assemble": False, "deliver": False, "reseed": True}, lambda p: None)
        check("reseed: true renders every unfinished shot again", sorted(set(rendered)) == [1, 2, 3], rendered)
    finally:
        E.sm, E._ep, E.render_shot, E.dailies, E.h3_mode, E.h3_model, E.log, E.shot_reference = orig

    assert not fails, f"{len(fails)} FAILED: {fails}"


if __name__ == "__main__":
    test_needs_upstream()
    print("ALL PASS")
