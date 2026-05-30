# Restaurant Intelligence Pipeline

An autonomous, end-to-end pipeline that turns a CSV of restaurant names into enriched sales intelligence and personalized outreach — with no manual steps and no LLM API calls.

Built as a component of a larger multi-agent AI system where an AI supervisor delegates this pipeline to a specialist agent on demand via Telegram.

---

## What It Does

1. **Enriches** each restaurant via Google Places API — status, website, phone, cuisine, dine-in flag
2. **Crawls** each restaurant's website with a headless Playwright browser (up to 5 pages, desktop + mobile fallback, stealth mode)
3. **Detects** 30+ ordering platforms (ChowNow, Toast, Square, Olo, etc.), delivery marketplaces (DoorDash, Uber Eats, Grubhub), catering platforms, POS systems, and SEO gaps
4. **Scores** each lead against an Ideal Customer Profile (ICP) — with post-scrape overrides (e.g. a steakhouse clears the ICP flag if online ordering is detected)
5. **Generates** a personalized sales email pitch from scraped signals — deterministically, with zero LLM API calls
6. **Outputs** a formatted XLSX report with 21 columns, clickable hyperlinks, and alternating row formatting ready for a sales team

---

## Architecture Highlights

### Cost-Aware Caching
Google Places API calls are cached by `MD5(name + address)`. A restaurant that appears on a future CSV costs zero API calls. Only net-new lookups hit the API.

### Perception → Reasoning → Action
The pipeline follows the core agentic loop:
- **Perceive** — scrape live website state with Playwright
- **Reason** — apply ICP scoring rules, override flags based on what was actually found
- **Act** — generate a personalized email pitch from the discovered signals

### Deterministic Email Generation
Outreach emails are built from structured scrape data using branching rule logic — no LLM required. Each email section only appears if the relevant signal was detected (e.g. marketplace dependency, missing SEO tags, catering gaps). This keeps output consistent, auditable, and free.

### Multi-Agent Integration
In production, this pipeline runs inside a larger system where an AI supervisor (Jason) delegates the task to a specialist agent (Cody) via natural language over Telegram. The agent places the input CSV, runs the pipeline, and delivers the output XLSX to the operator — autonomously, end to end.

---

## Output Columns (21, locked order)

| # | Column | Source |
|---|--------|--------|
| 1 | Operational Status | Google Places API |
| 2 | ICP Flag | Google types + post-scrape override |
| 3 | Restaurant Name | Google API (matched name) |
| 4 | Google Page | Clickable hyperlink |
| 5 | Website | Clickable hyperlink |
| 6 | Phone | Google API → fallback to input CSV |
| 7 | Order Button Found | Scraper |
| 8 | Ordering Mode | Scraper (Delivery / Pickup / Both) |
| 9 | Online Ordering | Scraper |
| 10 | Ordering Platform | Scraper (direct platforms) |
| 11 | Outbound Ordering Links | Scraper (delivery marketplaces) |
| 12 | Mentions Platforms | All platforms detected on site |
| 13 | POS Ordering | Toast, Square, Clover, etc. |
| 14 | Offers Catering | Scraper |
| 15 | Catering Method | EzCater / Form / Phone / Redirect |
| 16 | Email Pitch | Generated (rule-based) |
| 17–21 | Address, Cuisine, URLs, Dine-In | Google API + input CSV |

---

## Setup

```bash
python3 -m venv venv
source venv/bin/activate
pip install playwright httpx pandas openpyxl requests playwright-stealth
playwright install chromium
```

```bash
export GOOGLE_API_KEY=your_key_here
mkdir -p input output
```

## Usage

```bash
# Auto-picks latest CSV from input/
python3 pipeline.py

# Explicit file
python3 pipeline.py input/my_restaurants.csv
```

**Input CSV format:**
```
Restaurant Name,Phone,Address
Pita Paradise,(407) 555-1234,"123 Main St, Orlando FL 32801"
Athens Greek,,"456 Bay Ave, Tampa FL 33601"
```

Column names are auto-detected (case-insensitive). Phone is optional — falls back to Google.

## Optional: Telegram Notifications

Set `TELEGRAM_TOKEN` and `TELEGRAM_CHAT_ID` environment variables to receive progress updates during a run.

---

## Tech Stack

- **Python 3.12**
- **Playwright** — headless Chromium with stealth mode, mobile UA fallback
- **httpx / requests** — async HTTP + Google Places API
- **pandas + openpyxl** — XLSX generation with formatting
- **Google Places API (New)** — Text Search endpoint, cached to minimize cost

---

## Part of a Larger System

This pipeline is one component of a production multi-agent AI system:

- An AI supervisor receives natural language requests over Telegram
- It delegates to specialist agents based on task type
- Agents use this pipeline for restaurant lead generation and enrichment
- Results are delivered back to the operator automatically

The broader system spans model routing, autonomous cron-triggered agents, Gmail/Calendar tool use, and a multi-LLM research pipeline.
