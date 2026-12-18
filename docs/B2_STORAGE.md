# Backblaze video storage

Install backend dependencies with `pip install -r requirements.txt`.

Fill in the B2 settings in backend/.env (or the deployment environment). Use a
private bucket and a bucket-scoped read-only application key for playback.
B2_ENDPOINT is the S3 endpoint shown in the B2 dashboard, for example
https://s3.us-west-004.backblazeb2.com. B2_KEY_ID is the key ID and
B2_APPLICATION_KEY is the application key. B2_BUCKET is the bucket name.

For local capture, fill in scrapper/.env with a separate bucket-scoped
read/write key for the SAME bucket and endpoint. The local Flask backend
reads that file for uploads. Browser extensions cannot keep secrets, so
Scrapper sends capture requests to the local backend, which uploads to B2.
Do not include either .env file in a browser extension or commit it.

Reload Scrapper in chrome://extensions and restart Flask after configuration.
The capture endpoint remains loopback-only. It currently downloads to a
temporary local file, uploads to B2, then removes the temporary file. Playback
uses signed B2 URLs, generated on authorized API responses.

To migrate previously captured videos with matching JSON sidecars, preview:
```bash
python migrate_local_videos.py
```
Then upload and update matching database records:
```bash
python migrate_local_videos.py --apply
```
Run from the backend directory. Use --directory PATH for another folder.
Files without a unique matching episode are skipped for manual review.
The script never deletes local files. Verify playback before removing them.
