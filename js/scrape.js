import fs from "node:fs";
import readline from "node:readline";
import { parse as csvParse } from "csv-parse";
import { setTimeout as sleep } from "node:timers/promises";
import { fetch } from "undici";
import * as cheerio from "cheerio";
import { JSDOM } from "jsdom";
import { Readability } from "@mozilla/readability";
import { getDomain, getHostname } from "tldts";
import pLimit from "p-limit";
import { chromium } from "playwright";

const IN_FILE = process.env.IN_FILE || "./databricks-company-dataset.csv";
const OUT_FILE = process.env.OUT_FILE || "./out.jsonl";

const TEST_WEBSITE = process.env.TEST_WEBSITE || "";
const LIMIT_ROWS = process.env.LIMIT_ROWS ? Number(process.env.LIMIT_ROWS) : null;

const FAST_MODE =
  process.env.FAST_MODE === "1" || String(process.env.FAST_MODE || "").toLowerCase() === "true";
const SKIP_PLAYWRIGHT =
  FAST_MODE ||
  process.env.SKIP_PLAYWRIGHT === "1" ||
  String(process.env.SKIP_PLAYWRIGHT || "").toLowerCase() === "true";

const HTTP_CONCURRENCY = Number(process.env.HTTP_CONCURRENCY || (FAST_MODE ? 50 : 100));
const MAX_PAGES_PER_DOMAIN = Number(process.env.MAX_PAGES_PER_DOMAIN || (FAST_MODE ? 1 : 5));
const MAX_DEPTH = Number(process.env.MAX_DEPTH || (FAST_MODE ? 0 : 2));
const MAX_DISCOVERED_DOMAINS = Number(process.env.MAX_DISCOVERED_DOMAINS || 200);

const REQUEST_TIMEOUT_MS = Number(process.env.REQUEST_TIMEOUT_MS || (FAST_MODE ? 6000 : 12_000));
const PLAYWRIGHT_CONCURRENCY = Number(process.env.PLAYWRIGHT_CONCURRENCY || 3);

const playwrightLimit = pLimit(Math.max(1, PLAYWRIGHT_CONCURRENCY));
const RETRIES = 1;
const MIN_VISIBLE_TEXT_CHARS = 600;
const MIN_READABILITY_CHARS = Number(process.env.MIN_READABILITY_CHARS || 300);

const USER_AGENT =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123 Safari/537.36";

const EXCLUDE_URL_PATTERNS = [
  /\/(logout|log-out|signout|sign-out)\b/i,
  /\/(cart|checkout|basket)\b/i,
  /\/(wp-admin|wp-login)\b/i,
  /\/(search|s)\b/i,
  /calendar/i,
  /\/feed\b/i,
  /\/tag\//i,
  /\/category\//i,
];

const EXCLUDE_QUERY_KEYS = new Set([
  "utm_source",
  "utm_medium",
  "utm_campaign",
  "utm_term",
  "utm_content",
  "gclid",
  "fbclid",
  "yclid",
  "mc_cid",
  "mc_eid",
  "ref",
  "ref_src",
  "sort",
  "order",
  "page",
]);

function nowIso() {
  return new Date().toISOString();
}

function normalizeWebsiteToUrl(websiteRaw) {
  if (!websiteRaw) return null;
  let s = String(websiteRaw).trim();
  if (!s || s.toLowerCase() === "null") return null;
  if (s.includes("@")) return null;

  if (/^https?:\/\//i.test(s)) return s;
  s = s.replace(/^www\./i, "");
  return `https://${s}`;
}

function websiteKey(v) {
  if (!v) return "";
  let s = String(v).trim().toLowerCase();
  if (!s || s === "null") return "";
  s = s.replace(/^https?:\/\//i, "");
  s = s.replace(/^www\./i, "");
  // strip path/query/fragment if someone stored full URL
  s = s.split(/[/?#]/)[0] || s;
  return s;
}

function canonicalizeUrl(u) {
  try {
    const url = new URL(u);
    url.hash = "";
    for (const k of [...url.searchParams.keys()]) {
      if (EXCLUDE_QUERY_KEYS.has(k.toLowerCase())) url.searchParams.delete(k);
    }
    if (url.pathname !== "/" && url.pathname.endsWith("/")) {
      url.pathname = url.pathname.slice(0, -1);
    }
    return url.toString();
  } catch {
    return null;
  }
}

async function findRowByWebsiteKey(inFile, key) {
  if (!key) return null;
  const parser = fs
    .createReadStream(inFile)
    .pipe(
      csvParse({
        columns: true,
        relax_quotes: true,
        relax_column_count: true,
        skip_empty_lines: true,
        trim: true,
      })
    );

  for await (const row of parser) {
    const k = websiteKey(row?.website);
    if (k && k === key) return row;
  }
  return null;
}

function isExcludedUrl(u) {
  if (!u) return true;
  for (const re of EXCLUDE_URL_PATTERNS) {
    if (re.test(u)) return true;
  }
  return false;
}

function registrableDomain(u) {
  const d = getDomain(u);
  if (d) return d;
  return getHostname(u);
}

function sameRegistrableDomain(a, b) {
  const da = registrableDomain(a);
  const db = registrableDomain(b);
  if (!da || !db) return false;
  return da === db;
}

function toAbsoluteUrl(href, baseUrl) {
  if (!href) return null;
  const h = String(href).trim();
  if (!h) return null;
  if (h.startsWith("#")) return null;
  if (h.startsWith("javascript:")) return null;
  if (h.startsWith("mailto:") || h.startsWith("tel:")) return null;
  try {
    return new URL(h, baseUrl).toString();
  } catch {
    return null;
  }
}

function cleanText(s) {
  return String(s || "").replace(/\s+/g, " ").trim();
}

function sectionOfElement($, el) {
  const $el = $(el);
  if ($el.closest("footer, #footer, .footer").length) return "footer";
  if ($el.closest("header, #header, .header").length) return "header";
  if ($el.closest("nav, #nav, .nav, .navbar, .menu").length) return "nav";
  if ($el.closest("main, article, #main, .main, .content, #content").length) return "main";
  return "other";
}

function splitCandidateAddresses(text) {
  const t = cleanText(text);
  if (!t) return [];

  // Try "A | B" patterns commonly seen in footers
  const parts = t.split("|").map((x) => cleanText(x)).filter(Boolean);
  const candidates = parts.length >= 2 ? parts : [t];

  const out = new Set();
  // US-ish street, city, state, ZIP (ZIP optional)
  const usAddrRe =
    /\b(\d{1,6}\s+[A-Za-z0-9.'’\- ]{2,60}?,\s*[A-Za-z.'’\- ]{2,40},\s*[A-Z]{2}\s*\d{5}(?:-\d{4})?)\b/g;
  const usAddrNoZipRe =
    /\b(\d{1,6}\s+[A-Za-z0-9.'’\- ]{2,60}?,\s*[A-Za-z.'’\- ]{2,40},\s*[A-Z]{2})\b/g;

  for (const c of candidates) {
    for (const m of c.matchAll(usAddrRe)) out.add(cleanText(m[1]));
    for (const m of c.matchAll(usAddrNoZipRe)) out.add(cleanText(m[1]));
  }
  // Fix common "fax number glued before address": "... 932-6900 4440 Creek Road, ..."
  const fixed = [...out].map((a) =>
    cleanText(a).replace(/^(\d{3,5})\s+(\d{3,6}\s+)/, "$2")
  );
  return [...new Set(fixed)];
}

async function fetchWithTimeout(url, opts = {}) {
  const controller = new AbortController();
  const t = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
  try {
    const res = await fetch(url, {
      ...opts,
      signal: controller.signal,
      headers: {
        "user-agent": USER_AGENT,
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "accept-language": "en-US,en;q=0.9",
        ...(opts.headers || {}),
      },
    });
    const contentType = res.headers.get("content-type") || "";
    const body = await res.text().catch(() => "");
    return { ok: res.ok, status: res.status, finalUrl: res.url, body, contentType };
  } finally {
    clearTimeout(t);
  }
}

async function fetchHtml(url) {
  const tries = [];
  tries.push(url);
  if (url.startsWith("https://")) tries.push(url.replace("https://", "http://"));

  let lastErr = null;
  for (const candidate of tries) {
    for (let attempt = 0; attempt <= RETRIES; attempt++) {
      try {
        const out = await fetchWithTimeout(candidate, { redirect: "follow" });
        return { ...out, used: "http" };
      } catch (e) {
        lastErr = e;
        await sleep(250 * (attempt + 1));
      }
    }
  }
  throw lastErr || new Error("fetch failed");
}

function looksLikeJsOnly(html) {
  if (!html) return true;
  const lower = html.toLowerCase();
  if (lower.includes("enable javascript")) return true;
  if (lower.includes("please enable javascript")) return true;

  const spaSignals = ['id="__next"', 'id="root"', "data-reactroot", "__NEXT_DATA__", "webpackJsonp"];
  let hits = 0;
  for (const s of spaSignals) if (lower.includes(s.toLowerCase())) hits++;

  const $ = cheerio.load(html);
  const text = $("body").text().replace(/\s+/g, " ").trim();
  if (text.length < MIN_VISIBLE_TEXT_CHARS) return true;

  return hits >= 2;
}

function isAntiBotPage(html, status = 0) {
  const lower = String(html || "").toLowerCase();
  if (status === 403 || status === 429) return true;
  const markers = [
    "cloudflare",
    "just a moment",
    "security verification",
    "enable javascript and cookies to continue",
    "__cf_chl_",
    "cf-challenge",
    "captcha",
    "perimeterx",
    "incapsula",
    "datadome",
    "attention required",
  ];
  return markers.some((m) => lower.includes(m));
}

let sharedBrowser = null;

async function getSharedBrowser() {
  if (!sharedBrowser) {
    sharedBrowser = await chromium.launch({
      headless: true,
      args: [
        "--disable-blink-features=AutomationControlled",
        "--no-default-browser-check",
        "--disable-dev-shm-usage",
      ],
    });
  }
  return sharedBrowser;
}

async function closeSharedBrowser() {
  if (sharedBrowser) {
    await sharedBrowser.close().catch(() => {});
    sharedBrowser = null;
  }
}

async function fetchWithPlaywrightInner(url) {
  const browser = await getSharedBrowser();
  const context = await browser.newContext({
    userAgent: USER_AGENT,
    viewport: { width: 1280, height: 720 },
    locale: "en-US",
    timezoneId: "America/New_York",
    extraHTTPHeaders: {
      "accept-language": "en-US,en;q=0.9",
      "upgrade-insecure-requests": "1",
      "sec-ch-ua-platform": '"Windows"',
      "sec-ch-ua-mobile": "?0",
    },
  });
  await context.addInitScript(() => {
    Object.defineProperty(navigator, "webdriver", { get: () => undefined });
  });
  const page = await context.newPage();
  try {
    let resp = await page.goto(url, { waitUntil: "domcontentloaded", timeout: REQUEST_TIMEOUT_MS });
    await page.waitForLoadState("networkidle", { timeout: REQUEST_TIMEOUT_MS }).catch(() => {});
    let html = await page.content();

    // Anti-bot pages often need extra wait + reload cycles before challenge is solved.
    for (let i = 0; i < 2 && isAntiBotPage(html, resp ? resp.status() : 0); i++) {
      await page.waitForTimeout(6000 + i * 2000);
      resp = await page.reload({ waitUntil: "domcontentloaded", timeout: REQUEST_TIMEOUT_MS }).catch(() => resp);
      await page.waitForLoadState("networkidle", { timeout: REQUEST_TIMEOUT_MS }).catch(() => {});
      html = await page.content();
    }

    const finalUrl = page.url();
    return {
      ok: !!resp && resp.ok(),
      status: resp ? resp.status() : 0,
      finalUrl,
      body: html,
      contentType: "text/html",
      used: "playwright",
    };
  } finally {
    await page.close().catch(() => {});
    await context.close().catch(() => {});
  }
}

function fetchWithPlaywright(url) {
  return playwrightLimit(() => fetchWithPlaywrightInner(url));
}

function extractMetaTextAndJsonLd(html, pageUrl) {
  const $ = cheerio.load(html);

  const title = ($("title").first().text() || "").trim();
  const metaDescription = ($('meta[name="description"]').attr("content") || "").trim();
  const ogTitle = ($('meta[property="og:title"]').attr("content") || "").trim();
  const ogDescription = ($('meta[property="og:description"]').attr("content") || "").trim();
  const lang = ($("html").attr("lang") || "").trim();

  const jsonLdRaw = [];
  $('script[type="application/ld+json"]').each((_, el) => {
    const t = $(el).text();
    if (t && t.trim()) jsonLdRaw.push(t.trim());
  });

  const bodyText = cleanText($("body").text());
  const footerText = cleanText($("footer, #footer, .footer").first().text());
  const headerText = cleanText($("header, #header, .header").first().text());

  let readabilityText = "";
  try {
    const dom = new JSDOM(html, { url: pageUrl });
    const reader = new Readability(dom.window.document);
    const article = reader.parse();
    if (article?.textContent) readabilityText = cleanText(article.textContent);
  } catch {
    // ignore
  }

  // Fallback: if Readability returns too little (or junk), use full body text for entity extraction
  const mainText = readabilityText && readabilityText.length >= MIN_READABILITY_CHARS ? readabilityText : bodyText;
  const snippet = mainText.slice(0, 5000);
  return {
    $,
    meta: { title, metaDescription, ogTitle, ogDescription, lang },
    jsonLdRaw,
    mainText,
    bodyText,
    footerText,
    headerText,
    snippet,
  };
}

function extractContactsSocialOfferings({ $, text, baseUrl }) {
  const emails = new Set();
  const phones = new Set();
  const phonesRaw = new Set();
  const fax = new Set();

  const emailRe = /([a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,})/gi;
  for (const m of text.matchAll(emailRe)) {
    const e = m[1].toLowerCase();
    if (!e.includes("example.") && !e.endsWith(".png") && !e.endsWith(".jpg")) emails.add(e);
  }
  $("a[href^='mailto:']").each((_, el) => {
    const href = ($(el).attr("href") || "").trim();
    const v = href.replace(/^mailto:/i, "").split("?")[0].trim().toLowerCase();
    if (v) emails.add(v);
  });

  const normalizedText = text.replace(/\u00a0/g, " ");

  // Numeric phones (US-ish): (513) 933-8206, 513-933-8206, 800 252 7365, +1 513 933 8206
  const phoneRe = /(\+?\d{0,2}[\s.-]?\(?\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4})/g;
  for (const m of normalizedText.matchAll(phoneRe)) {
    const p = cleanText(m[1]);
    if (p.length >= 10 && p.length <= 22) phones.add(p);
  }

  // Toll-free alpha phones: only keep if prefixed by 800/888/877/866/855/844/833/822 and contains letters
  const alphaPhoneRe = /(\(?\b(800|888|877|866|855|844|833|822)\b\)?[\s.-]*[A-Za-z0-9]{3,12})/g;
  for (const m of normalizedText.matchAll(alphaPhoneRe)) {
    const p = cleanText(m[1]);
    if (/[A-Za-z]/.test(p) && p.length >= 7 && p.length <= 22) phonesRaw.add(p);
  }

  // Fax lines (best-effort): "Faxing (513) 932-6900"
  const faxLineRe = /(fax|faxing)[^0-9+]*(\+?\d{0,2}[\s.-]?\(?\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4})/gi;
  for (const m of normalizedText.matchAll(faxLineRe)) {
    const p = cleanText(m[2]);
    if (p.length >= 10 && p.length <= 22) fax.add(p);
  }
  $("a[href^='tel:']").each((_, el) => {
    const href = ($(el).attr("href") || "").trim();
    const v = href.replace(/^tel:/i, "").split("?")[0].trim();
    if (v) phones.add(v);
  });

  const social = {};
  const socialDomains = {
    linkedin: /linkedin\.com/i,
    facebook: /facebook\.com/i,
    instagram: /instagram\.com/i,
    x: /(twitter\.com|x\.com)/i,
    youtube: /youtube\.com|youtu\.be/i,
    github: /github\.com/i,
    crunchbase: /crunchbase\.com/i,
  };
  $("a[href]").each((_, el) => {
    const abs = toAbsoluteUrl($(el).attr("href"), baseUrl);
    if (!abs) return;
    for (const [k, re] of Object.entries(socialDomains)) {
      if (re.test(abs) && !social[k]) social[k] = abs;
    }
  });

  const offerings = new Set();
  $("h1,h2,h3").each((_, el) => {
    const t = ($(el).text() || "").replace(/\s+/g, " ").trim();
    if (t && t.length >= 3 && t.length <= 80) offerings.add(t);
  });
  // lightweight keyword-like phrases from prominent elements
  $("a,li").each((_, el) => {
    const t = ($(el).text() || "").replace(/\s+/g, " ").trim();
    if (!t) return;
    if (t.length < 3 || t.length > 60) return;
    if (/^(home|about|contact|privacy|terms|login|sign in)$/i.test(t)) return;
    if (/[©]/.test(t)) return;
    // keep a small sample; final dedupe happens later
    if (offerings.size < 200) offerings.add(t);
  });

  return {
    emails: [...emails],
    phones: [...phones],
    phones_raw: [...phonesRaw],
    fax: [...fax],
    social,
    offerings: [...offerings].slice(0, 200),
  };
}

function extractLinks($, baseUrl) {
  const internal = new Set();
  const external = new Set();
  $("a[href]").each((_, el) => {
    const abs = toAbsoluteUrl($(el).attr("href"), baseUrl);
    const can = abs ? canonicalizeUrl(abs) : null;
    if (!can) return;
    if (isExcludedUrl(can)) return;
    if (sameRegistrableDomain(can, baseUrl)) internal.add(can);
    else external.add(can);
  });
  return { internal: [...internal], external: [...external] };
}

function extractLinkObjects($, baseUrl) {
  const links = [];
  $("a[href]").each((_, el) => {
    const href = $(el).attr("href");
    const abs = toAbsoluteUrl(href, baseUrl);
    const can = abs ? canonicalizeUrl(abs) : null;
    if (!can) return;
    if (isExcludedUrl(can)) return;
    const text = cleanText($(el).text());
    links.push({
      url: can,
      text,
      section: sectionOfElement($, el),
    });
  });
  return links;
}

function pickImportantInternalPages(internalUrls) {
  const bumps = [
    ["contact", 50],
    ["about", 40],
    ["services", 35],
    ["service", 35],
    ["products", 35],
    ["product", 35],
    ["solutions", 30],
    ["pricing", 20],
    ["team", 20],
    ["leadership", 20],
    ["careers", 15],
    ["jobs", 15],
    ["impressum", 50],
    ["terms", 10],
    ["privacy", 10],
  ];

  return internalUrls
    .map((u) => {
      let p = "";
      try {
        p = new URL(u).pathname.toLowerCase();
      } catch {}
      let score = 0;
      for (const [kw, s] of bumps) if (p.includes(kw)) score += s;
      const depth = p.split("/").filter(Boolean).length;
      score += Math.max(0, 10 - depth);
      return { u, score };
    })
    .sort((a, b) => b.score - a.score)
    .map((x) => x.u);
}

function parseJsonLd(rawList) {
  const out = [];
  for (const raw of rawList) {
    try {
      const v = JSON.parse(raw);
      if (Array.isArray(v)) out.push(...v);
      else out.push(v);
    } catch {
      // some sites include multiple JSON objects without array; ignore
    }
  }
  return out;
}

function extractFromJsonLd(jsonLd) {
  const sameAs = new Set();
  const addresses = [];
  let name = null;
  let url = null;
  let telephone = null;

  const nodes = Array.isArray(jsonLd) ? jsonLd : [];
  for (const n of nodes) {
    if (!n || typeof n !== "object") continue;
    const type = n["@type"];
    const types = Array.isArray(type) ? type : type ? [type] : [];
    const isOrg = types.some((t) => String(t).toLowerCase().includes("organization"));
    if (isOrg) {
      if (!name && n.name) name = String(n.name);
      if (!url && n.url) url = String(n.url);
      if (!telephone && n.telephone) telephone = String(n.telephone);
      const sa = n.sameAs;
      if (Array.isArray(sa)) sa.forEach((x) => x && sameAs.add(String(x)));
      else if (typeof sa === "string") sameAs.add(sa);
      const addr = n.address;
      if (addr && typeof addr === "object") addresses.push(addr);
      if (Array.isArray(addr)) addresses.push(...addr.filter((x) => x && typeof x === "object"));
    }
  }
  return {
    name,
    url,
    telephone,
    sameAs: [...sameAs],
    addresses,
  };
}

function extractDiscoveredDomains(externalUrls, baseUrl) {
  const base = registrableDomain(baseUrl);
  const domains = new Set();
  for (const u of externalUrls) {
    const d = registrableDomain(u);
    if (!d) continue;
    if (base && d === base) continue;
    domains.add(d);
    if (domains.size >= MAX_DISCOVERED_DOMAINS) break;
  }
  return [...domains];
}

async function loadAlreadyProcessedIds(outFile) {
  const ids = new Set();
  if (!fs.existsSync(outFile)) return ids;

  const rl = readline.createInterface({
    input: fs.createReadStream(outFile, { encoding: "utf8" }),
    crlfDelay: Infinity,
  });

  for await (const line of rl) {
    const t = line.trim();
    if (!t) continue;
    try {
      const obj = JSON.parse(t);
      const id = obj?.input?.id ?? obj?.id;
      if (id) ids.add(String(id));
    } catch {
      // ignore bad lines
    }
  }
  return ids;
}

async function crawlDomain({ startUrl, inputRow }) {
  const start = canonicalizeUrl(startUrl);
  if (!start) {
    return {
      input: inputRow,
      crawl: { ts: nowIso(), normalized_url: startUrl, final_url: null, status: 0, error: "bad_url" },
    };
  }

  const queue = [{ url: start, depth: 0 }];
  const seen = new Set([start]);

  const pages = [];
  const emails = new Set();
  const phones = new Set();
  const social = {};
  const offerings = new Set();
  const externalUrls = new Set();
  const importantPages = new Set();
  const jsonLdAll = [];
  const addressesText = new Set();
  const phonesRaw = new Set();
  const fax = new Set();
  const linkObjects = [];
  const productLinks = new Map();

  let finalUrl = null;
  let usedJsRendering = false;
  let status = 0;
  let error = null;
  let antiBotDetected = false;

  while (queue.length && pages.length < MAX_PAGES_PER_DOMAIN) {
    const { url, depth } = queue.shift();
    if (depth > MAX_DEPTH) continue;

    let res;
    try {
      res = await fetchHtml(url);
      status = res.status || status;
      finalUrl = finalUrl || res.finalUrl || url;
    } catch (e) {
      error = String(e?.message || e);
      continue;
    }

    let html = res.body || "";
    let used = res.used;
    let responseStatus = res.status || 0;

    if (
      depth === 0 &&
      !SKIP_PLAYWRIGHT &&
      (looksLikeJsOnly(html) || isAntiBotPage(html, responseStatus))
    ) {
      try {
        const pw = await fetchWithPlaywright(url);
        html = pw.body || html;
        used = "playwright";
        usedJsRendering = true;
        responseStatus = pw.status || responseStatus;
        status = pw.status || status;
        finalUrl = pw.finalUrl || finalUrl;
      } catch (e) {
        // keep HTTP html if Playwright fails
        error = error || `playwright_failed:${String(e?.message || e)}`;
      }
    }

    const { $, meta, jsonLdRaw, mainText, bodyText, footerText, headerText, snippet } = extractMetaTextAndJsonLd(
      html,
      url
    );

    const antiBot = isAntiBotPage(bodyText || mainText, responseStatus);
    if (antiBot) antiBotDetected = true;

    pages.push({
      url,
      final_url: res.finalUrl || url,
      depth,
      status: responseStatus,
      used,
      meta,
      snippet,
      text_chars: mainText.length,
      anti_bot: antiBot,
    });

    if (!antiBot) {
      splitCandidateAddresses(footerText).forEach((a) => addressesText.add(a));
      splitCandidateAddresses(headerText).forEach((a) => addressesText.add(a));
      splitCandidateAddresses(bodyText).forEach((a) => addressesText.add(a));

      const jsonLd = parseJsonLd(jsonLdRaw);
      jsonLdAll.push(...jsonLd);
    }
    // Skip entity extraction on anti-bot challenge pages to avoid noisy fake data.
    if (!antiBot) {
      // Entity extraction should use full body text (more complete), not only readability text
      const ent = extractContactsSocialOfferings({ $, text: bodyText || mainText, baseUrl: url });
      ent.emails.forEach((e) => emails.add(e));
      ent.phones.forEach((p) => phones.add(p));
      (ent.phones_raw || []).forEach((p) => phonesRaw.add(p));
      (ent.fax || []).forEach((p) => fax.add(p));
      for (const [k, v] of Object.entries(ent.social)) {
        if (!social[k]) social[k] = v;
      }
      ent.offerings.forEach((t) => offerings.add(t));
    } else {
      error = error || "anti_bot_challenge";
    }

    if (!antiBot) {
      // Capture link objects (text + URL + section) to preserve structure like Products categories
      const los = extractLinkObjects($, url);
      for (const l of los) {
        linkObjects.push({ ...l, page_url: url });
        const path = (() => {
          try {
            return new URL(l.url).pathname.toLowerCase();
          } catch {
            return "";
          }
        })();
        if (path.includes("product")) {
          const name = l.text;
          if (name && name.length >= 3 && name.length <= 80) {
            if (!productLinks.has(l.url)) productLinks.set(l.url, name);
          }
        }
      }

      const links = extractLinks($, url);
      links.external.forEach((x) => externalUrls.add(x));

      const internal = links.internal.filter((u) => !seen.has(u));
      const prioritized = pickImportantInternalPages(internal);
      prioritized.slice(0, 25).forEach((u) => importantPages.add(u));

      for (const next of prioritized) {
        if (pages.length + queue.length >= MAX_PAGES_PER_DOMAIN) break;
        if (seen.has(next)) continue;
        seen.add(next);
        queue.push({ url: next, depth: depth + 1 });
      }
    }

    // polite jitter
    await sleep(50 + Math.floor(Math.random() * 100));
  }

  const jsonLdExtract = extractFromJsonLd(jsonLdAll);
  if (jsonLdExtract.telephone) phones.add(jsonLdExtract.telephone);
  for (const s of jsonLdExtract.sameAs) {
    // populate socials from sameAs if possible
    if (/linkedin\.com/i.test(s) && !social.linkedin) social.linkedin = s;
    if (/facebook\.com/i.test(s) && !social.facebook) social.facebook = s;
    if (/instagram\.com/i.test(s) && !social.instagram) social.instagram = s;
    if (/(twitter\.com|x\.com)/i.test(s) && !social.x) social.x = s;
    if (/(youtube\.com|youtu\.be)/i.test(s) && !social.youtube) social.youtube = s;
    if (/github\.com/i.test(s) && !social.github) social.github = s;
  }

  const discoveredDomains = extractDiscoveredDomains([...externalUrls], finalUrl || start);

  const bestDescription =
    pages
      .filter((p) => !p.anti_bot)
      .map((p) => p.snippet || "")
      .filter(Boolean)
      .sort((a, b) => b.length - a.length)[0] || "";

  return {
    input: inputRow,
    crawl: {
      ts: nowIso(),
      normalized_url: start,
      final_url: finalUrl,
      status,
      pages_crawled: pages.length,
      used_js_rendering: usedJsRendering,
      anti_bot: antiBotDetected || error === "anti_bot_challenge",
      error,
    },
    company: {
      name_detected: jsonLdExtract.name || null,
      description: bestDescription || null,
      website_from_jsonld: jsonLdExtract.url || null,
    },
    contacts: {
      emails: [...emails].slice(0, 50),
      phones: [...phones].slice(0, 50),
      phones_raw: [...phonesRaw].slice(0, 50),
      fax: [...fax].slice(0, 50),
      addresses: jsonLdExtract.addresses?.slice(0, 10) || [],
      addresses_text: [...addressesText].slice(0, 50),
    },
    social,
    offerings: {
      keywords: [...offerings].slice(0, 200),
      important_pages: [...importantPages].slice(0, 50),
      product_links: [...productLinks.entries()].slice(0, 200).map(([url, text]) => ({ url, text })),
    },
    discovered_domains: discoveredDomains,
    debug: {
      pages,
      links: linkObjects.slice(0, 2000),
    },
  };
}

async function main() {
  console.log(`[${nowIso()}] start`);
  console.log(`IN_FILE=${IN_FILE}`);
  console.log(`OUT_FILE=${OUT_FILE}`);
  if (TEST_WEBSITE) console.log(`TEST_WEBSITE=${TEST_WEBSITE}`);
  if (LIMIT_ROWS !== null) console.log(`LIMIT_ROWS=${LIMIT_ROWS}`);
  console.log(
    `FAST_MODE=${FAST_MODE} SKIP_PLAYWRIGHT=${SKIP_PLAYWRIGHT} REQUEST_TIMEOUT_MS=${REQUEST_TIMEOUT_MS} PLAYWRIGHT_CONCURRENCY=${PLAYWRIGHT_CONCURRENCY}`
  );
  console.log(
    `HTTP_CONCURRENCY=${HTTP_CONCURRENCY} MAX_PAGES_PER_DOMAIN=${MAX_PAGES_PER_DOMAIN} MAX_DEPTH=${MAX_DEPTH} MAX_DISCOVERED_DOMAINS=${MAX_DISCOVERED_DOMAINS}`
  );

  const processedIds = await loadAlreadyProcessedIds(OUT_FILE);
  if (processedIds.size) console.log(`resume: loaded ${processedIds.size} processed ids from ${OUT_FILE}`);

  const out = fs.createWriteStream(OUT_FILE, { flags: "a", encoding: "utf8" });

  const limit = pLimit(HTTP_CONCURRENCY);

  let total = 0;
  let skipped = 0;
  let done = 0;

  if (TEST_WEBSITE) {
    const startUrl = normalizeWebsiteToUrl(TEST_WEBSITE) || TEST_WEBSITE;
    const key = websiteKey(TEST_WEBSITE);
    const matched = await findRowByWebsiteKey(IN_FILE, key).catch(() => null);
    const inputRow =
      matched ||
      ({
        country: null,
        founded: null,
        id: `test:${startUrl}`,
        industry: null,
        linkedin_url: null,
        locality: null,
        name: null,
        region: null,
        size: null,
        website: TEST_WEBSITE,
      });
    const result = await crawlDomain({ startUrl, inputRow }).catch((e) => ({
      input: inputRow,
      crawl: {
        ts: nowIso(),
        normalized_url: startUrl,
        final_url: null,
        status: 0,
        error: String(e?.message || e),
      },
    }));
    out.write(JSON.stringify(result) + "\n");
    out.end();
    await closeSharedBrowser();
    console.log(`[${nowIso()}] finished TEST_WEBSITE`);
    return;
  }

  const parser = fs
    .createReadStream(IN_FILE)
    .pipe(
      csvParse({
        columns: true,
        relax_quotes: true,
        relax_column_count: true,
        skip_empty_lines: true,
        trim: true,
      })
    );

  const tasks = [];

  for await (const row of parser) {
    if (LIMIT_ROWS !== null && total >= LIMIT_ROWS) break;
    total++;
    const id = row?.id ? String(row.id) : null;
    if (id && processedIds.has(id)) {
      skipped++;
      continue;
    }

    const startUrl = normalizeWebsiteToUrl(row.website);
    if (!startUrl) {
      skipped++;
      out.write(
        JSON.stringify({
          input: row,
          crawl: { ts: nowIso(), normalized_url: null, final_url: null, status: 0, error: "missing_website" },
        }) + "\n"
      );
      continue;
    }

    const t = limit(async () => {
      const result = await crawlDomain({ startUrl, inputRow: row }).catch((e) => ({
        input: row,
        crawl: {
          ts: nowIso(),
          normalized_url: startUrl,
          final_url: null,
          status: 0,
          error: String(e?.message || e),
        },
      }));
      out.write(JSON.stringify(result) + "\n");
      if (id) processedIds.add(id);
      done++;

      if (done % 100 === 0) {
        console.log(`[${nowIso()}] done=${done} skipped=${skipped} total_seen=${total}`);
      }
    });

    tasks.push(t);

    // backpressure: avoid unbounded memory
    if (tasks.length >= HTTP_CONCURRENCY * 20) {
      await Promise.all(tasks.splice(0, HTTP_CONCURRENCY * 10));
    }
  }

  await Promise.all(tasks);
  out.end();
  await closeSharedBrowser();
  console.log(`[${nowIso()}] finished done=${done} skipped=${skipped} total_seen=${total}`);
}

await main();

