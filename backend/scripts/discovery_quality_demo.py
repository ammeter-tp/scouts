#!/usr/bin/env python3
"""
Run discovery and print lead quality metrics + compact table.

Flow:
1) register/login
2) launch discovery (website-first source priority)
3) poll status
4) fetch results
5) fetch company detail for linked canonical companies
6) print density metrics: website/description/email/phone/social coverage
"""
from __future__ import annotations

import argparse
import sys
import time
import uuid

import httpx


def _register_login(base_url: str, email: str, password: str) -> str:
    with httpx.Client(timeout=30.0) as client:
        reg = client.post(f"{base_url}/auth/register", json={"email": email, "password": password})
        if reg.status_code not in (201, 400):
            raise RuntimeError(f"register failed: {reg.status_code} {reg.text}")
        login = client.post(f"{base_url}/auth/login", json={"email": email, "password": password})
        if login.status_code != 200:
            raise RuntimeError(f"login failed: {login.status_code} {login.text}")
        return login.json()["access_token"]


def _launch_discovery(base_url: str, token: str, query: str, max_results: int, timeout_seconds: int) -> str:
    payload = {
        "query": query,
        "max_results": max_results,
        "max_pages": 3,
        "source_ids": [
            "clutch",
            "yc_companies",
            "product_hunt",
            "search_api",
            "hn_algolia_api",
            "duckduckgo_web",
        ],
        "timeout_seconds": timeout_seconds,
    }
    with httpx.Client(timeout=60.0) as client:
        resp = client.post(
            f"{base_url}/search/discovery",
            headers={"Authorization": f"Bearer {token}"},
            json=payload,
        )
        if resp.status_code != 202:
            raise RuntimeError(f"discovery launch failed: {resp.status_code} {resp.text}")
        return str(resp.json()["job_id"])


def _poll_job(base_url: str, token: str, job_id: str, max_wait: int, poll_sec: float) -> dict:
    terminal = {"completed", "failed", "partial", "cancelled", "stuck"}
    deadline = time.time() + max_wait
    with httpx.Client(timeout=30.0) as client:
        while time.time() < deadline:
            resp = client.get(
                f"{base_url}/search/discovery/{job_id}",
                headers={"Authorization": f"Bearer {token}"},
            )
            if resp.status_code != 200:
                raise RuntimeError(f"poll failed: {resp.status_code} {resp.text}")
            row = resp.json()
            print(
                f"[poll] status={row.get('status')} progress={row.get('progress_pct')} "
                f"results={row.get('result_count')}"
            )
            if row.get("status") in terminal:
                return row
            time.sleep(poll_sec)
    raise TimeoutError(f"job {job_id} not finished in {max_wait}s")


def _fetch_results(base_url: str, token: str, job_id: str, limit: int) -> list[dict]:
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(
            f"{base_url}/search/discovery/{job_id}/results?page=1&limit={limit}",
            headers={"Authorization": f"Bearer {token}"},
        )
        if resp.status_code != 200:
            raise RuntimeError(f"results failed: {resp.status_code} {resp.text}")
        return resp.json().get("items", [])


def _fetch_company_detail(base_url: str, token: str, company_id: int) -> dict | None:
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(
            f"{base_url}/companies/{company_id}",
            headers={"Authorization": f"Bearer {token}"},
        )
        if resp.status_code != 200:
            return None
        return resp.json()


def _social_count(detail: dict) -> int:
    if not detail:
        return 0
    count = 0
    if detail.get("linkedin_url"):
        count += 1
    for signal in detail.get("signals", []):
        key = (signal.get("key") or "").lower()
        if key in {"has_facebook", "has_instagram", "has_twitter", "has_linkedin"}:
            count += 1
    return count


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--query", default="b2b saas companies germany")
    parser.add_argument("--max-results", type=int, default=20)
    parser.add_argument("--timeout-seconds", type=int, default=240)
    parser.add_argument("--poll-sec", type=float, default=3.0)
    parser.add_argument("--max-wait-sec", type=int, default=300)
    parser.add_argument("--enrichment-wait-sec", type=int, default=20)
    args = parser.parse_args()

    email = f"qualitybot_{uuid.uuid4().hex[:8]}@outlook.com"
    password = "scouts123"
    token = _register_login(args.base_url, email, password)
    print(f"[auth] {email}")

    job_id = _launch_discovery(args.base_url, token, args.query, args.max_results, args.timeout_seconds)
    print(f"[launch] job_id={job_id}")
    final = _poll_job(args.base_url, token, job_id, args.max_wait_sec, args.poll_sec)
    print(f"[done] status={final.get('status')} result_count={final.get('result_count')}")

    if args.enrichment_wait_sec > 0:
        print(f"[wait] allow enrichment for {args.enrichment_wait_sec}s")
        time.sleep(args.enrichment_wait_sec)

    items = _fetch_results(args.base_url, token, job_id, args.max_results)
    if not items:
        print("[error] no leads")
        return 2

    rows: list[dict] = []
    stats = {
        "total": len(items),
        "with_website": 0,
        "with_description": 0,
        "with_email": 0,
        "with_phone": 0,
        "with_socials": 0,
        "thin": 0,
        "enriched": 0,
    }
    for item in items:
        c = item.get("candidate") or {}
        cid = item.get("company_id")
        detail = _fetch_company_detail(args.base_url, token, cid) if cid else None
        contacts = detail.get("contacts", []) if detail else []
        email_count = sum(1 for x in contacts if x.get("email"))
        phone_count = sum(1 for x in contacts if x.get("phone"))
        social_count = _social_count(detail)
        website = c.get("website")
        desc = c.get("description")
        if website:
            stats["with_website"] += 1
        if desc:
            stats["with_description"] += 1
        if email_count > 0:
            stats["with_email"] += 1
        if phone_count > 0:
            stats["with_phone"] += 1
        if social_count > 0:
            stats["with_socials"] += 1
        richness = sum(
            int(v)
            for v in [bool(website), bool(desc), email_count > 0, phone_count > 0, social_count > 0]
        )
        if richness <= 2:
            stats["thin"] += 1
        else:
            stats["enriched"] += 1
        rows.append(
            {
                "name": c.get("company_name") or "-",
                "domain": c.get("domain") or "-",
                "website": website or "-",
                "desc": "yes" if desc else "no",
                "emails": email_count,
                "phones": phone_count,
                "socials": social_count,
                "source": c.get("source_id") or "-",
            }
        )

    print("\nLead Quality Summary:")
    for key in [
        "total",
        "with_website",
        "with_description",
        "with_email",
        "with_phone",
        "with_socials",
        "thin",
        "enriched",
    ]:
        print(f"- {key}: {stats[key]}")

    print("\nTop leads:")
    print("name | domain | website | desc | emails | phones | socials | source")
    for row in rows[:20]:
        print(
            f"{row['name']} | {row['domain']} | {row['website']} | {row['desc']} | "
            f"{row['emails']} | {row['phones']} | {row['socials']} | {row['source']}"
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
