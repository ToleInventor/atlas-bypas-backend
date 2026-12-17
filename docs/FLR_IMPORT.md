# Full Label Review data import

Starting the backend with `python app.py` runs `init_db()` and creates the FLR tables alongside the existing user tables. The extension reads batches from `/api/flr/batches`; a new database will show an empty switchboard until batch data is imported.

Import data through `POST /admin/flr/import` with the admin secret in the `X-Admin-Secret` header. Each episode needs a unique `source_key` within its batch and a nonempty `segments` array. Times are milliseconds from the beginning of the video.

```json
{
  "batch": {
    "batch_code": "MC1970",
    "source_name": "MC1970",
    "status": "active",
    "pay_cents": 295
  },
  "episodes": [
    {
      "source_key": "episode-001",
      "description": "Short episode summary shown in My Episodes",
      "preview_url": "https://media.example/preview/episode-001.mp4",
      "original_url": "https://media.example/original/episode-001.mp4",
      "duration_ms": 42000,
      "segments": [
        {"ordinal": 1, "start_ms": 0, "end_ms": 8000, "original_label": "Existing segment label"},
        {"ordinal": 2, "start_ms": 8000, "end_ms": 16000, "original_label": "Another segment label"}
      ]
    }
  ]
}
```

`batch_code` is an upsert key. Episodes are identified by `(batch_code, source_key)`. Re-importing an episode with no assignment history updates its video metadata and segments. Episodes with assignment history are skipped so existing work is preserved. Import episode data from your authorized source; the extension does not scrape or fabricate episode/video data.
