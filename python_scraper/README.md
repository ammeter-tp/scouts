## Python company website scraper (standalone)

This is a standalone Python rewrite of `js/scrape.js`.

It takes a **company dataset** (CSV or JSONL; `website` or `url` field) and produces a **JSONL** output
with extracted company info, contacts, social links, and crawl/debug details.

### What it does

- Reads input **streaming** (CSV or JSONL; does not load whole file into memory)
- Crawls each website:
  - Fetches HTML via HTTP first
  - Detects **JS-only / low-text pages** and common **anti-bot** pages
  - Falls back to **Playwright (Chromium)** when needed (optional)
  - Crawls important internal pages up to limits (`MAX_PAGES_PER_DOMAIN`, `MAX_DEPTH`)
- Extracts:
  - title / meta description / OG tags
  - JSON-LD (`application/ld+json`) basics (name/url/telephone/address/sameAs where possible)
  - emails, phones, addresses (regex + JSON-LD)
  - social links (linkedin/facebook/instagram/x/youtube/github)
  - offerings keywords (lightweight heuristic)
  - product-ish links (heuristic)
- Writes JSONL append-only with **resume** (skips already processed rows)

### Install

Create a venv and install deps:

```bash
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
python -m playwright install chromium
```

### Run

By default it expects `IN_FILE=./databricks-company-dataset.csv` and writes `OUT_FILE=./out.jsonl`.

```bash
python scrape.py
```

Useful environment variables:

- `IN_FILE`: input CSV path (must include `website` column)
- `IN_FILE`: input CSV/JSONL path (expects `website` or `url` field)
- `OUT_FILE`: output JSONL path (append-only)
- `FAST_MODE`: `1` to reduce crawl depth/pages and timeouts
- `LIMIT_ROWS`: limit number of CSV rows processed
- `TEST_WEBSITE`: run a single website (no CSV needed)
- `HTTP_CONCURRENCY`: async HTTP parallelism (default 100, FAST_MODE=50)
- `PLAYWRIGHT_CONCURRENCY`: browser parallelism (default 3)
- `SKIP_PLAYWRIGHT`: `1` to disable browser fallback
- `REQUEST_TIMEOUT_MS`: request timeout for both HTTP and Playwright
- `MAX_PAGES_PER_DOMAIN`: max pages to crawl per domain (default 5, FAST_MODE=1)
- `MAX_DEPTH`: crawl depth for internal link queue (default 2, FAST_MODE=0)
- `MAX_DISCOVERED_DOMAINS`: cap on extracted external domains

### Output schema (high level)

Each line in `OUT_FILE` is a JSON object with:

- `input`: original CSV row (dict)
- `crawl`: status/metrics/errors
- `company`: extracted company fields
- `contacts`: emails/phones/fax/addresses
- `social`: social urls
- `offerings`: keywords, important pages, product links
- `discovered_domains`: list
- `debug`: crawled pages + sampled links (bounded)

