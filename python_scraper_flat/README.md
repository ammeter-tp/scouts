## Flat output scraper

Standalone scraper with the same crawl logic as `python_scraper/scrape.py`,
but with a flat output schema focused on your requested columns.

### Output columns

Existing dataset fields:

- `id`
- `website`
- `name`
- `founded`
- `size`
- `locality`
- `region`
- `country`
- `industry`
- `linkedin_url`

Parsed/enriched fields:

- `phone`
- `email`
- `fax`
- `addresses` (array)
- `keywords` (array)
- `social_linkedin`
- `social_facebook`
- `social_instagram`
- `social_x`
- `social_youtube`
- `social_github`

Extra crawl metadata:

- `final_url`
- `status_code`
- `pages_crawled`
- `used_js_rendering`
- `anti_bot`
- `error`
- `enriched_at`
- `emails` (array, full list)
- `phones` (array, full list)
- `faxes` (array, full list)

### Run

From `D:\scout`:

```powershell
python_scraper\.venv\Scripts\python python_scraper_flat\scrape_flat.py
```

For a single website:

```powershell
$env:TEST_WEBSITE='https://bosecx.com'; $env:OUT_FILE='python_scraper_flat\out_bosecx_flat.jsonl'; python_scraper\.venv\Scripts\python python_scraper_flat\scrape_flat.py
```

For dataset mode:

```powershell
Remove-Item Env:TEST_WEBSITE -ErrorAction SilentlyContinue; $env:IN_FILE='python_scraper\free_company_dataset.json'; $env:OUT_FILE='python_scraper_flat\out_flat_10.jsonl'; $env:LIMIT_ROWS='10'; $env:SKIP_PLAYWRIGHT='1'; python_scraper\.venv\Scripts\python python_scraper_flat\scrape_flat.py
```

