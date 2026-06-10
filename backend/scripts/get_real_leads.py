#!/usr/bin/env python3
"""
Run real lead discovery end-to-end and print results.

Flow:
1) register/login test user
2) launch /search/discovery with real website-bearing adapters
3) poll job status until terminal
4) fetch and print discovered leads
"""
from __future__ import annotations

import argparse
import sys
import time
import uuid

import httpx


def register_and_login(base_url: str, email: str, password: str) -> str:
    with httpx.Client(timeout=30.0) as client:
        reg = client.post(
            f"{base_url}/auth/register",
            json={"email": email, "password": password},
        )
        if reg.status_code not in (201, 400):
            raise RuntimeError(f"register failed: {reg.status_code} {reg.text}")

        login = client.post(
            f"{base_url}/auth/login",
            json={"email": email, "password": password},
        )
        if login.status_code != 200:
            raise RuntimeError(f"login failed: {login.status_code} {login.text}")
        return login.json()["access_token"]


def run_discovery(
    base_url: str,
    token: str,
    query: str,
    max_results: int,
    timeout_seconds: int,
) -> str:
    with httpx.Client(timeout=60.0) as client:
        resp = client.post(
            f"{base_url}/search/discovery",
            headers={"Authorization": f"Bearer {token}"},
            json={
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
            },
        )
        if resp.status_code != 202:
            raise RuntimeError(f"discovery launch failed: {resp.status_code} {resp.text}")
        payload = resp.json()
        return str(payload["job_id"])


def poll_job(base_url: str, token: str, job_id: str, poll_sec: float, max_wait_sec: int) -> dict:
    terminal = {"completed", "failed", "partial", "cancelled", "stuck"}
    deadline = time.time() + max_wait_sec
    last = {}
    with httpx.Client(timeout=30.0) as client:
        while time.time() < deadline:
            resp = client.get(
                f"{base_url}/search/discovery/{job_id}",
                headers={"Authorization": f"Bearer {token}"},
            )
            if resp.status_code != 200:
                raise RuntimeError(f"poll failed: {resp.status_code} {resp.text}")
            last = resp.json()
            status = last.get("status")
            print(
                f"[poll] status={status} progress={last.get('progress_pct')} "
                f"results={last.get('result_count')}"
            )
            if status in terminal:
                return last
            time.sleep(poll_sec)
    raise TimeoutError(f"job {job_id} did not finish in {max_wait_sec}s; last={last}")


def fetch_results(base_url: str, token: str, job_id: str, limit: int) -> list[dict]:
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(
            f"{base_url}/search/discovery/{job_id}/results?page=1&limit={limit}",
            headers={"Authorization": f"Bearer {token}"},
        )
        if resp.status_code != 200:
            raise RuntimeError(f"results failed: {resp.status_code} {resp.text}")
        return resp.json().get("items", [])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--query", default="b2b saas companies europe")
    parser.add_argument("--max-results", type=int, default=20)
    parser.add_argument("--timeout-seconds", type=int, default=240)
    parser.add_argument("--poll-sec", type=float, default=3.0)
    parser.add_argument("--max-wait-sec", type=int, default=300)
    args = parser.parse_args()

    email = f"leadbot_{uuid.uuid4().hex[:8]}@outlook.com"
    password = "scouts123"

    token = register_and_login(args.base_url, email, password)
    print(f"[auth] logged in as {email}")

    job_id = run_discovery(
        args.base_url,
        token,
        args.query,
        args.max_results,
        args.timeout_seconds,
    )
    print(f"[launch] job_id={job_id}")

    final = poll_job(
        args.base_url,
        token,
        job_id,
        args.poll_sec,
        args.max_wait_sec,
    )
    print(f"[done] status={final.get('status')} results={final.get('result_count')}")

    items = fetch_results(args.base_url, token, job_id, args.max_results)
    if not items:
        print("[error] no leads returned")
        return 2

    print("\nLeads:")
    for idx, row in enumerate(items, start=1):
        c = row.get("candidate") or {}
        name = c.get("company_name") or "-"
        domain = c.get("domain") or "-"
        email_val = c.get("email") or "-"
        print(f"{idx:02d}. {name} | {domain} | {email_val}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
