# Spark Media

**Your self-hosted local AI media library — phone-first gallery, rating-driven taste-profile digester, and episode studio. No Discord, no cloud, no nonsense.**

![Spark Media](docs/hero.png)

---

## At a glance

| | |
|---|---|
| **What it is** | A single-process, stdlib Python media library with SQLite FTS5 search, a byte-range streaming player, like/dislike ratings + taste-profile digest, and an episode/story studio. |
| **What it is for** | Browsing, rating, searching, and curating everything your local AI video/image/audio pipelines render — without Discord or cloud storage. |
| **How to use** | `./setup.sh` then `python3 spark_media.py serve` |
| **Requirements** | Python 3.10+, ffmpeg. Optional: `faster-whisper` and an OpenAI-compatible local LLM for the taste digest. |
| **License** | MIT |

---

## 60-Second Quickstart

```bash
git clone https://github.com/Coinupbtc/spark-media.git
cd spark-media
./setup.sh

# Point config.json at your media roots
$EDITOR config.json

python3 spark_media.py scan
python3 spark_media.py serve --host 127.0.0.1 --port 8120
```

Open `http://127.0.0.1:8120` on your phone or desktop. That's it.

---

## Key Features

### 📦 Content-addressed media store
- Hard-linked, deduplicated **SHA-256 content store** — identical renders cost one copy on disk.
- Automatic **ffmpeg thumbnails** generated on scan.
- **Byte-range HTTP streaming** that works on mobile Safari and Chrome (scrubbing, resume, background playback).

### 🔍 Full-text search
- **SQLite FTS5** across prompts, captions, tags, models, and seeds.
- Instant filtering by media type, rating, model, or date.

### 👍 Like / Dislike Ratings & Taste Digest
- Rate anything with a thumbs-up or thumbs-down and attach a short note.
- Run `taste_digest.py` to turn hundreds of ratings + notes into a **distilled style-guide markdown profile** you can feed into future AI renders.
- Works with any OpenAI-compatible local LLM endpoint (optional — the digest degrades gracefully without one).

### 🎬 Show & Episode Studio
- `episodes.py` — manage episodes, shots, and takes.
- `story_bible.py` — keep cast, continuity, and world details in one place.
- `voice_capture.py` — record and organize voice takes locally.
- Assemble rough cuts without leaving the library.

### 🔐 Built-in Auth & CSRF Hardening
- **Tailscale-header allowlist** via `allowed_tailscale_users` — only your devices get in.
- **`Sec-Fetch-Site` origin check** on every mutating endpoint.
- No external auth service required.

---

## Configuration & Systemd

Copy `config.example.json` to `config.json` and edit the media roots:

```json
{
  "roots": ["/path/to/renders", "/path/to/audio"],
  "allowed_tailscale_users": ["you@example.ts.net"],
  "llm_endpoint": "http://127.0.0.1:11434/v1"
}
```

### Environment variables

| Variable | Purpose |
|---|---|
| `SPARK_MEDIA_LIBRARY` | Override the library/database directory. |
| `SPARK_MEDIA_BASE_URL` | Public base URL used in generated links. |
| `SPARK_MEDIA_VOICES_DIR` | Directory for captured voice takes. |

### Systemd

A ready-to-use unit lives at `systemd/spark-media.service`:

```bash
sudo cp systemd/spark-media.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now spark-media
```

---

## Testing

```bash
pytest tests/
```

---

## License

MIT — see [LICENSE](LICENSE).