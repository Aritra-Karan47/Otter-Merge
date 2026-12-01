<p align="center">
  <img src="static/logo/logo-rounded.png" alt="otter-merge logo" width="96" />
</p>

<h1 align="center">otter-merge</h1>

A fast, stateless PDF merger built with Flask, Neon (Postgres + S3-compatible object storage), and Layerbase (Redis-compatible cache). Upload PDFs, preview and pick specific pages, reorder files or individual pages, and download one merged PDF—with zero local disk writes.

## What It Does
- **Upload & Validate**: Drag-and-drop up to 10 PDFs (4 MB / 500 pages each) with live upload progress, one-click retry, and automatic validation.
- **Preview & Select Pages**: Inspect page thumbnails in the browser, toggle individual pages or enter ranges (e.g. `1-3, 5`), and reorder pages or files via drag-and-drop or arrow controls.
- **Fast Merge & Direct Download**: Merges selected pages in memory with `pypdf`, stores binaries in Neon S3, caches repeat merges in Layerbase Redis, and serves downloads via short-lived presigned S3 URLs.
- **Auto-Expiring Storage**: Staged uploads and merged outputs expire after 24 hours (15 minutes for download tokens) and are purged from both Postgres and S3 via `/api/cron/cleanup`.

## Stack
- **Backend**: Python, Flask, `pypdf`, `psycopg`, `boto3`, `redis`
- **Storage & Cache**: Neon Postgres (metadata), Neon Object Storage (S3 PDFs), Layerbase Redis (merge cache, download tokens, rate limiting)
- **Frontend**: Self-contained HTML/CSS/JS in [templates/index.html](templates/index.html) with lazy-loaded `pdf.js` previews

## Quick Start
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # add Neon DATABASE_URL, AWS_* S3 keys, LAYERBASE_URL, CRON_SECRET
flask --app app run
```

## Limits & Deployment
- **Caps**: 4 MB and 500 pages per upload; 10 files, 25 MB, and 1,000 pages per merge.
- **Rate Limits (per IP)**: 30 uploads/min, 10 merges/min, 30 downloads/min.
- **Vercel**: Ready for serverless deployment via [vercel.json](vercel.json) (daily cron at `03:00 UTC` and presigned S3 download redirects to bypass Vercel's 4.5 MB response limit).
