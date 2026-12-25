import csv
import html
import io
import json
import os
import re
import unicodedata
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import quote_plus
import feedparser
import requests
from ddgs import DDGS
from jobspy import scrape_jobs

SEEN_FILE = "jobs.json"
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"].strip()
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"].strip()

HEADERS = {"User-Agent": "B2BSaaSJobRadar/5.0 (+https://github.com)"}
NOW_UTC = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

JOBSPY_SEARCH_TERMS = [
    "B2B SaaS Account Executive",
    "Customer Success Manager SaaS",
    "Account Manager B2B SaaS",
    "Enterprise Sales SaaS",
    "Sales Development Representative SaaS",
    "Business Development Manager SaaS",
    "Partnerships Alliances SaaS",
    "Solutions Consultant Presales SaaS",
]

ROLE_INCLUDE_KEYWORDS = [
    "account executive", "mid-market ae", "enterprise ae", "smb ae", "commercial ae",
    "strategic account executive", "founding ae", "founding sales", "saas sales",
    "b2b sales", "software sales", "enterprise sales", "commercial sales",
    "inside sales", "regional sales", "territory sales", "sales manager",
    "sales director", "head of sales", "vp sales", "vp of sales", "sales lead",
    "sales executive", "sales specialist", "new business", "revenue manager",
    "customer success", "csm", "account manager", "key account manager",
    "strategic account manager", "client partner", "client success",
    "client relationship", "customer experience", "renewals manager",
    "renewal specialist", "expansion manager", "onboarding manager",
    "implementation manager", "technical account manager",
    "sales development", "sdr", "business development", "bdr", "bdm",
    "solutions consultant", "solution consultant", "presales", "pre-sales",
    "sales engineer", "partnerships", "channel sales", "alliances",
    "alliance manager", "gtm", "go-to-market", "revenue operations", "revops",
]

ROLE_REGEX_ACRONYMS = re.compile(r"\b(ae|csm|kam|sdr|bdr|bdm|tam|gtm)\b", re.IGNORECASE)

ROLE_EXCLUDE_KEYWORDS = [
    "intern", "internship", "retail sales", "store manager", "real estate",
    "property", "insurance", "pharma", "medical representative", "telecaller",
    "telesales", "field collection", "door to door", "loan officer", "credit card",
    "bancassurance", "automotive", "car sales", "jewellery", "jewelry",
    "academic counselor", "admission counselor", "edtech counselor",
    "counter sales", "showroom", "merchandising", "fmcg", "distributor",
]

INDIA_OR_REMOTE_INCLUDE = [
    "india", "bengaluru", "bangalore", "mumbai", "delhi", "ncr", "gurgaon",
    "gurugram", "hyderabad", "pune", "chennai", "noida", "kolkata", "ahmedabad",
    "kochi", "jaipur", "indore", "chandigarh", "apac", "asia", "emea",
    "worldwide", "global", "anywhere", "work from anywhere", "distributed",
    "international", "ist", "utc+5", "remote",
]

GEO_EXCLUDE_KEYWORDS = [
    "us only", "usa only", "u.s. only", "united states only", "north america only",
    "canada only", "uk only", "united kingdom only", "eu only", "europe only",
    "latam only", "brazil only", "germany only", "france only", "australia only",
    "must reside in the us", "must be located in the us", "remote - us",
    "remote (us)", "remote, us", "remote - usa", "remote (usa)", "remote - uk",
    "remote - europe", "remote - latam", "remote - americas", "us remote",
]

HIRING_INTENT_PHRASES = [
    "we're hiring", "we are hiring", "i'm hiring", "i am hiring", "hiring for",
    "looking for an", "looking for a", "join our team", "open role", "open roles",
    "dm me", "send your resume", "apply here", "apply below", "comment interested",
    "referral", "building our sales team", "expanding our team", "urgently hiring",
]

JOB_SEEKER_NOISE = [
    "open to work", "#opentowork", "i am looking for a job", "looking for my next role",
    "seeking new opportunities", "hire me", "laid off", "actively looking for a role",
]

GREENHOUSE_BOARDS = [
    "grafanalabs", "databricks", "snowflake", "postman", "browserstack", "stripe",
    "datadog", "figma", "hubspot", "chargebee", "freshworks", "razorpay", "rippling",
    "zscaler", "cloudflare", "gitlab", "snyk", "amplitude", "mongodb", "twilio",
    "okta", "dropbox", "atlassian", "intercom", "calendly", "miro", "airtable",
    "brex", "rubrik", "confluent", "elastic", "hashicorp", "celonis", "harness",
    "anthropic", "scaleai", "gong", "klaviyo", "braze", "segment", "algolia",
    "launchdarkly", "pagerduty", "newrelic", "dynatrace", "sentinelone", "wiz",
    "cohesity", "druva", "icertis", "zenoti", "mindtickle", "capillarytech",
]

LEVER_BOARDS = [
    "whatfix", "moengage", "clevertap", "darwinbox", "highradius", "leadsquare",
    "sprinklr", "attentive", "plaid", "rokt", "outreach", "kustomer", "coupa",
    "g2", "hevo", "hasura", "gupshup", "leenaai", "sirionlabs", "farEye",
]

ASHBY_BOARDS = [
    "deel", "linear", "notion", "ramp", "vanta", "posthog", "supabase",
    "retool", "vercel", "clay", "elevenlabs", "perplexity", "cursor",
    "openai", "cohere", "sierra", "harvey", "glean", "crusoe",
]

SMARTRECRUITERS_BOARDS = [
    "servicenow", "sap", "linkedin", "visa", "adobe", "freshworks", "bosch",
]

WORKABLE_BOARDS = [
    "wingify", "vwo", "webengage", "yellowai", "exotel", "haptik", "keka",
]

NEWSLETTER_RSS_FEEDS = [
    ("We Work Remotely", "https://weworkremotely.com/remote-jobs.rss"),
    ("RemoteOK Sales RSS", "https://remoteok.com/remote-sales-jobs.rss"),
    ("Remotive Sales RSS", "https://remotive.com/remote-jobs/feed/sales-business"),
]

GITHUB_CSV_REPOS = [
    ("GitHub: Remote Sales Jobs", "https://raw.githubusercontent.com/HeadcountLabs/remote-sales-jobs/main/data/jobs.csv"),
]

GITHUB_JSON_REPOS = []


def normalize_text(text: str) -> str:
    if not text:
        return ""
    return unicodedata.normalize("NFKD", str(text)).encode("ascii", "ignore").decode("ascii")


def strip_html(raw: str) -> str:
    if not raw:
        return ""
    text = html.unescape(str(raw))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return normalize_text(text)


def extract_experience(text: str) -> str:
    patterns = [
        r"(\d{1,2}\s*(?:-|–|to)\s*\d{1,2}\+?\s*(?:years?|yrs?))",
        r"((?:minimum|min\.?|at least)\s*\d{1,2}\+?\s*(?:years?|yrs?))",
        r"(\d{1,2}\+\s*(?:years?|yrs?))",
        r"(\d{1,2}\s*(?:years?|yrs?)\s*(?:of\s+)?(?:experience|exp))",
    ]
    for p in patterns:
        m = re.search(p, text, re.IGNORECASE)
        if m:
            return re.sub(r"\s+", " ", m.group(1)).strip()
    return "Not specified"


def extract_package(text: str, raw_salary: str = "") -> str:
    if raw_salary and raw_salary.lower() not in ("nan", "none", ""):
        return raw_salary.strip()
    patterns = [
        r"((?:INR|Rs\.?|₹)\s*\d[\d,\.]*\s*(?:-|–|to)\s*\d[\d,\.]*\s*(?:LPA|Lakhs?|L|Cr)?)",
        r"(\d{1,2}(?:\.\d)?\s*(?:-|–|to)\s*\d{1,2}(?:\.\d)?\s*(?:LPA|Lakhs?))",
        r"(\$\s*\d{2,3}[,\d]*k?\s*(?:-|–|to)\s*\$?\s*\d{2,3}[,\d]*k?(?:\s*(?:OTE|USD|base|/yr))?)",
        r"((?:USD|EUR|GBP|€|£)\s*\d{2,3}[,\d]*k?\s*(?:-|–|to)\s*\d{2,3}[,\d]*k?)",
    ]
    for p in patterns:
        m = re.search(p, text, re.IGNORECASE)
        if m:
            return re.sub(r"\s+", " ", m.group(1)).strip()
    if re.search(r"\b(ote|uncapped commission|equity|esop)\b", text, re.IGNORECASE):
        return "Disclosed as OTE / Equity (see link)"
    return "Not disclosed"


def extract_market_type(title: str, text: str) -> str:
    blob = f"{title} {text}".lower()
    segments = []
    if any(k in blob for k in ["enterprise", "strategic accounts", "fortune 500", "large accounts"]):
        segments.append("Enterprise")
    if any(k in blob for k in ["mid-market", "mid market", "mm ae", "commercial"]):
        segments.append("Mid-Market")
    if any(k in blob for k in ["smb", "small business", "velocity", "high-velocity"]):
        segments.append("SMB")
    if any(k in blob for k in ["founding", "0 to 1", "0-1", "first sales"]):
        segments.append("Founding / 0-to-1")

    geos = []
    if any(k in blob for k in ["north america", "us market", "usa", "americas", "us/canada"]):
        geos.append("US / NA")
    if any(k in blob for k in ["emea", "europe", "uk market", "middle east"]):
        geos.append("EMEA")
    if any(k in blob for k in ["apac", "sea", "southeast asia", "anz"]):
        geos.append("APAC")
    if any(k in blob for k in ["india market", "domestic", "bengaluru", "mumbai", "delhi"]):
        geos.append("India")
    if any(k in blob for k in ["global", "worldwide", "international"]):
        geos.append("Global")

    seg_str = " / ".join(segments[:2]) if segments else "B2B SaaS"
    geo_str = " / ".join(geos[:2]) if geos else "India / Remote"
    return f"{seg_str} · {geo_str}"


def build_standout_angle(title: str, tag: str) -> str:
    t = title.lower()
    if tag == "Hiring Post":
        return "Bypass the portal: comment briefly & DM the poster with a 3-line pitch on your relevant B2B wins."
    if any(k in t for k in ["customer success", "csm", "account manager", "renewal", "expansion", "client"]):
        return "Lead with NRR/GRR retention %, upsell/expansion revenue, and how you prevent churn."
    if any(k in t for k in ["sdr", "bdr", "sales development", "business development"]):
        return "Send a mock cold email or 3 target accounts you'd prospect for them on Day 1."
    if any(k in t for k in ["presales", "solution", "sales engineer"]):
        return "Highlight technical discovery, demo-to-close conversion, and POC win rates."
    return "Lead with quota attainment %, average ACV/deal cycle, and a 2-sentence hypothesis on their buyer's pain."


def build_summary(description: str, fallback: str) -> str:
    clean = strip_html(description)
    if len(clean) < 25:
        return fallback
    return clean[:175].rsplit(" ", 1)[0] + "..."


def hiring_manager_search_url(company: str, title: str) -> str:
    if not company or company.lower() in ("direct / social", "linkedin feed post", "direct career page", "unknown company"):
        return ""
    role_hint = "Customer Success" if any(k in title.lower() for k in ["success", "csm", "account manager"]) else "Sales"
    q = quote_plus(f"{company} (VP {role_hint} OR Head of {role_hint} OR Talent Acquisition)")
    return f"https://www.linkedin.com/search/results/people/?keywords={q}"


def is_relevant_role(title: str) -> bool:
    t = normalize_text(title).lower()
    if any(bad in t for bad in ROLE_EXCLUDE_KEYWORDS):
        return False
    if any(good in t for good in ROLE_INCLUDE_KEYWORDS):
        return True
    return bool(ROLE_REGEX_ACRONYMS.search(t))


def is_india_or_remote_eligible(location: str) -> bool:
    loc = normalize_text(location).lower().strip()
    if any(bad in loc for bad in GEO_EXCLUDE_KEYWORDS):
        return False
    if not loc:
        return True
    return any(ok in loc for ok in INDIA_OR_REMOTE_INCLUDE)


def load_seen():
    if os.path.exists(SEEN_FILE):
        with open(SEEN_FILE, encoding="utf-8") as f:
            return json.load(f)
    return []


seen = load_seen()
seen_urls = {j["url"] for j in seen}
new_jobs = []


def add_job(title, company, location, source, url, date_posted="", tag="Job", description="", raw_salary=""):
    url = str(url or "").strip()
    if not url or url.lower() == "nan" or url in seen_urls:
        return
    seen_urls.add(url)
    clean_title = normalize_text(title or "Untitled Role").strip()[:150]
    clean_company = normalize_text(company or "Direct / Social").strip()[:70]
    clean_loc = normalize_text(location or "India / Remote").strip()[:70]
    clean_desc = strip_html(description)

    job = {
        "id": url,
        "title": clean_title,
        "company": clean_company,
        "location": clean_loc,
        "source": str(source).strip(),
        "tag": tag,
        "url": url,
        "date_posted": str(date_posted or "").strip()[:20],
        "fetched_at": NOW_UTC,
        "status": "New",
        "experience": extract_experience(f"{clean_title} {clean_desc}"),
        "package": extract_package(clean_desc, raw_salary),
        "market_type": extract_market_type(clean_title, clean_desc),
        "summary": build_summary(clean_desc, f"{clean_title} opening at {clean_company} ({clean_loc})."),
        "standout_angle": build_standout_angle(clean_title, tag),
        "hm_search_url": hiring_manager_search_url(clean_company, clean_title),
    }
    new_jobs.append(job)
    seen.insert(0, job)


# LAYER 1: MAJOR BOARDS + GOOGLE JOBS
for term in JOBSPY_SEARCH_TERMS:
    try:
        df = scrape_jobs(
            site_name=["linkedin", "indeed", "naukri", "glassdoor"],
            search_term=term,
            location="India",
            hours_old=8,
            results_wanted=10,
            country_indeed="India",
        )
        for _, row in df.iterrows():
            title, loc = str(row.get("title", "")), str(row.get("location", "India"))
            if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                min_a, max_a = row.get("min_amount"), row.get("max_amount")
                curr = str(row.get("currency", "") or "")
                sal = f"{curr} {int(min_a):,}–{int(max_a):,}".strip() if (str(min_a) not in ("nan", "None", "") and str(max_a) not in ("nan", "None", "")) else ""
                add_job(title, row.get("company"), loc, str(row.get("site", "Board")).capitalize(), row.get("job_url"), row.get("date_posted", ""), description=str(row.get("description", "") or ""), raw_salary=sal)
    except Exception as e:
        print(f"[Layer 1] Board error ({term}): {e}")

for gq in [
    "B2B SaaS Account Executive OR Customer Success Manager jobs in India",
    "SaaS Account Manager OR Enterprise Sales OR SDR remote India",
]:
    try:
        df_g = scrape_jobs(site_name=["google"], google_search_term=gq, location="India", hours_old=24, results_wanted=15)
        for _, row in df_g.iterrows():
            title, loc = str(row.get("title", "")), str(row.get("location", "India"))
            if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                add_job(title, row.get("company"), loc, "Google Jobs", row.get("job_url"), row.get("date_posted", ""), description=str(row.get("description", "") or ""))
    except Exception as e:
        print(f"[Layer 1] Google Jobs error: {e}")

# LAYER 2: ATS-WIDE + VC PORTFOLIO SEARCH DORKING
ATS_WIDE_QUERIES = [
    '(site:boards.greenhouse.io OR site:job-boards.greenhouse.io) ("Account Executive" OR "Customer Success" OR "Account Manager") ("India" OR "Bengaluru" OR "Remote")',
    'site:jobs.lever.co ("Account Executive" OR "Customer Success" OR "Enterprise Sales" OR "SDR") ("India" OR "Bengaluru" OR "Remote")',
    'site:jobs.ashbyhq.com ("Account Executive" OR "Customer Success" OR "Sales" OR "Account Manager") ("India" OR "APAC" OR "Remote")',
    'site:myworkdayjobs.com ("Account Executive" OR "Customer Success Manager" OR "Enterprise Sales") ("India" OR "Bengaluru")',
    '(site:workatastartup.com OR site:jobs.sequoiacap.com OR site:jobs.accel.com) ("Account Executive" OR "Customer Success" OR "Sales") ("India" OR "Remote")',
]
try:
    with DDGS() as ddgs:
        for query in ATS_WIDE_QUERIES:
            for r in ddgs.text(query, timelimit="w", max_results=15) or []:
                title, body = r.get("title", ""), r.get("body", "")
                if is_relevant_role(title) and is_india_or_remote_eligible(f"{title} {body}"):
                    add_job(title, "Direct Career Page", "India / Remote", "ATS-Wide Search", r.get("href"), NOW_UTC[:10], tag="Direct ATS", description=body)
except Exception as e:
    print(f"[Layer 2] ATS-Wide error: {e}")

# LAYER 3: LINKEDIN HIRING POSTS SCOUT
LINKEDIN_POST_QUERIES = [
    'site:linkedin.com/posts ("hiring" OR "looking for") ("Account Executive" OR "Customer Success") ("SaaS" OR "B2B") ("India" OR "Bengaluru" OR "Remote")',
    'site:linkedin.com/posts ("hiring" OR "open role") ("Account Manager" OR "SDR" OR "BDR" OR "Enterprise Sales") ("SaaS" OR "B2B") ("India" OR "Bengaluru" OR "Remote")',
    'site:linkedin.com/feed/update ("we\'re hiring" OR "hiring") ("Account Executive" OR "Customer Success Manager") ("SaaS") ("India" OR "Remote")',
]
try:
    with DDGS() as ddgs:
        for query in LINKEDIN_POST_QUERIES:
            for r in ddgs.text(query, timelimit="d", max_results=15) or []:
                title, body = r.get("title", "LinkedIn Hiring Post"), r.get("body", "")
                clean_text = normalize_text(f"{title} {body}").lower()
                if any(noise in clean_text for noise in JOB_SEEKER_NOISE):
                    continue
                if not any(phrase in clean_text for phrase in HIRING_INTENT_PHRASES):
                    continue
                if not is_relevant_role(clean_text):
                    continue
                add_job(title, "LinkedIn Feed Post", "India / Remote", "LinkedIn Hiring Post", r.get("href"), NOW_UTC[:10], tag="Hiring Post", description=body)
except Exception as e:
    print(f"[Layer 3] LinkedIn Posts error: {e}")

# LAYER 4: PARALLEL DIRECT ATS POLLING
def fetch_greenhouse(board):
    out = []
    try:
        r = requests.get(f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs?content=true", timeout=10)
        if r.status_code == 200:
            for j in r.json().get("jobs", []):
                title, loc = j.get("title", ""), j.get("location", {}).get("name", "")
                if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                    out.append((title, board.capitalize(), loc, "Greenhouse", j.get("absolute_url"), str(j.get("updated_at", ""))[:10], j.get("content", ""), ""))
    except Exception:
        pass
    return out


def fetch_lever(board):
    out = []
    try:
        r = requests.get(f"https://api.lever.co/v0/postings/{board}?mode=json", timeout=10)
        if r.status_code == 200:
            for j in r.json():
                title, loc = j.get("text", ""), j.get("categories", {}).get("location", "")
                if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                    out.append((title, board.capitalize(), loc, "Lever", j.get("hostedUrl"), "", j.get("descriptionPlain", ""), ""))
    except Exception:
        pass
    return out


def fetch_ashby(board):
    out = []
    try:
        r = requests.get(f"https://api.ashbyhq.com/posting-api/job-board/{board}?includeCompensation=true", timeout=10)
        if r.status_code == 200:
            for j in r.json().get("jobs", []):
                if j.get("isListed") is False:
                    continue
                title, loc = j.get("title", ""), j.get("location", "")
                if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                    comp = j.get("compensation", {}) or {}
                    sal = comp.get("compensationTierSummary", "") or ""
                    out.append((title, board.capitalize(), loc, "Ashby", j.get("jobUrl"), str(j.get("publishedAt", ""))[:10], j.get("descriptionPlain", ""), sal))
    except Exception:
        pass
    return out


def fetch_smartrecruiters(board):
    out = []
    try:
        r = requests.get(f"https://api.smartrecruiters.com/v1/companies/{board}/postings?limit=50", timeout=10)
        if r.status_code == 200:
            for j in r.json().get("content", []):
                title = j.get("name", "")
                loc_obj = j.get("location", {})
                loc = f"{loc_obj.get('city', '')} {loc_obj.get('country', '')}".strip()
                if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                    out.append((title, board.capitalize(), loc, "SmartRecruiters", f"https://jobs.smartrecruiters.com/{board}/{j.get('id', '')}", str(j.get("releasedDate", ""))[:10], "", ""))
    except Exception:
        pass
    return out


def fetch_workable(board):
    out = []
    try:
        r = requests.get(f"https://www.workable.com/api/accounts/{board}?details=false", timeout=10)
        if r.status_code == 200:
            for j in r.json().get("jobs", []):
                title = j.get("title", "")
                loc = f"{j.get('city', '')} {j.get('country', '')}".strip() or ("Remote" if j.get("telecommuting") else "")
                if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                    out.append((title, board.capitalize(), loc, "Workable", j.get("url"), str(j.get("published_on", ""))[:10], "", ""))
    except Exception:
        pass
    return out


with ThreadPoolExecutor(max_workers=20) as pool:
    futures = (
        [pool.submit(fetch_greenhouse, b) for b in GREENHOUSE_BOARDS]
        + [pool.submit(fetch_lever, b) for b in LEVER_BOARDS]
        + [pool.submit(fetch_ashby, b) for b in ASHBY_BOARDS]
        + [pool.submit(fetch_smartrecruiters, b) for b in SMARTRECRUITERS_BOARDS]
        + [pool.submit(fetch_workable, b) for b in WORKABLE_BOARDS]
    )
    for f in as_completed(futures):
        for title, comp, loc, src, url, dt, desc, sal in f.result():
            add_job(title, comp, loc, src, url, dt, tag="Direct ATS", description=desc, raw_salary=sal)

# LAYER 5: GLOBAL REMOTE-FROM-INDIA BOARDS
REMOTE_APIS = [
    ("Himalayas", "https://himalayas.app/jobs/api?limit=50"),
    ("Remotive", "https://remotive.com/api/remote-jobs?category=sales-business&limit=40"),
    ("Jobicy", "https://jobicy.com/api/v2/remote-jobs?count=50&industry=sales"),
    ("RemoteOK", "https://remoteok.com/api"),
    ("Arbeitnow", "https://www.arbeitnow.com/api/job-board-api"),
    ("Working Nomads", "https://www.workingnomads.com/api/exposed_jobs/"),
]
for name, url in REMOTE_APIS:
    try:
        r = requests.get(url, headers=HEADERS, timeout=10)
        if r.status_code != 200:
            continue
        data = r.json()
        if name == "Himalayas":
            for j in data.get("jobs", []):
                t, l = j.get("title", ""), ", ".join(j.get("locationRestrictions", [])) or "Worldwide Remote"
                if is_relevant_role(t) and is_india_or_remote_eligible(l):
                    sal = f"${j['minSalary']:,}–${j['maxSalary']:,}" if j.get("minSalary") and j.get("maxSalary") else ""
                    add_job(t, j.get("companyName"), l, name, j.get("applicationLink") or j.get("guid"), description=j.get("description", ""), raw_salary=sal)
        elif name == "Remotive":
            for j in data.get("jobs", []):
                t, l = j.get("title", ""), j.get("candidate_required_location", "")
                if is_relevant_role(t) and is_india_or_remote_eligible(l):
                    add_job(t, j.get("company_name"), l, name, j.get("url"), str(j.get("publication_date", ""))[:10], description=j.get("description", ""), raw_salary=j.get("salary", ""))
        elif name == "Jobicy":
            for j in data.get("jobs", []):
                t, l = j.get("jobTitle", ""), j.get("jobGeo", "")
                if is_relevant_role(t) and is_india_or_remote_eligible(l):
                    sal = f"{j.get('salaryCurrency', '')} {j.get('annualSalaryMin')}–{j.get('annualSalaryMax')}".strip() if j.get("annualSalaryMin") else ""
                    add_job(t, j.get("companyName"), l, name, j.get("url"), str(j.get("pubDate", ""))[:10], description=j.get("jobExcerpt", ""), raw_salary=sal)
        elif name == "RemoteOK":
            for j in data[1:80]:
                t, l = j.get("position", ""), j.get("location", "Remote")
                if is_relevant_role(t) and is_india_or_remote_eligible(l):
                    sal = f"${j['salary_min']:,}–${j['salary_max']:,}" if j.get("salary_min") and j.get("salary_max") else ""
                    add_job(t, j.get("company"), l, name, j.get("url"), str(j.get("date", ""))[:10], description=j.get("description", ""), raw_salary=sal)
        elif name == "Arbeitnow":
            for j in data.get("data", []):
                t, l = j.get("title", ""), ("Remote" if j.get("remote") else j.get("location", ""))
                if is_relevant_role(t) and is_india_or_remote_eligible(l):
                    add_job(t, j.get("company_name"), l, name, j.get("url"), description=j.get("description", ""))
        elif name == "Working Nomads":
            for j in data[:100]:
                t, l = j.get("title", ""), j.get("location", "Worldwide")
                if is_relevant_role(t) and is_india_or_remote_eligible(l):
                    add_job(t, j.get("company_name"), l, name, j.get("url"), str(j.get("pub_date", ""))[:10], description=j.get("description", ""))
    except Exception as e:
        print(f"[Layer 5] {name} error: {e}")

# LAYER 6: NEWSLETTERS & RSS FEEDS
for feed_name, feed_url in NEWSLETTER_RSS_FEEDS:
    try:
        feed = feedparser.parse(feed_url)
        for entry in feed.entries[:50]:
            title = entry.get("title", "")
            loc = entry.get("region", "Remote / Global")
            if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                add_job(title, feed_name, loc, f"RSS: {feed_name}", entry.get("link"), tag="Newsletter", description=entry.get("summary", ""))
    except Exception as e:
        print(f"[Layer 6] RSS ({feed_name}): {e}")

# LAYER 7: OTHER PUBLIC GITHUB JOB REPOSITORIES
for repo_name, raw_url in GITHUB_CSV_REPOS:
    try:
        r = requests.get(raw_url, headers=HEADERS, timeout=15)
        if r.status_code != 200:
            continue
        for row in csv.DictReader(io.StringIO(r.text)):
            title = row.get("title") or row.get("job_title") or row.get("Role") or ""
            company = row.get("company") or row.get("Company") or repo_name
            loc = row.get("location") or row.get("Location") or "Remote"
            link = row.get("url") or row.get("apply_url") or row.get("Link") or ""
            sal = row.get("salary") or row.get("pay") or ""
            desc = row.get("description") or row.get("summary") or ""
            if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                add_job(title, company, loc, repo_name, link, tag="GitHub Repo", description=desc, raw_salary=sal)
    except Exception as e:
        print(f"[Layer 7] GitHub CSV ({repo_name}): {e}")

for repo_name, raw_url in GITHUB_JSON_REPOS:
    try:
        r = requests.get(raw_url, headers=HEADERS, timeout=15)
        if r.status_code != 200:
            continue
        items = r.json()
        if isinstance(items, dict):
            items = items.get("jobs", []) or items.get("data", [])
        for row in items:
            title = row.get("title") or row.get("job_title") or row.get("role") or ""
            company = row.get("company") or row.get("company_name") or repo_name
            loc = row.get("location") or "Remote"
            link = row.get("url") or row.get("apply_url") or row.get("link") or ""
            sal = row.get("salary") or row.get("package") or ""
            desc = row.get("description") or row.get("summary") or ""
            if is_relevant_role(title) and is_india_or_remote_eligible(loc):
                add_job(title, company, loc, repo_name, link, tag="GitHub Repo", description=desc, raw_salary=sal)
    except Exception as e:
        print(f"[Layer 7] GitHub JSON ({repo_name}): {e}")

# LAYER 8: TELEGRAM INTELLIGENCE ALERTS + SAVE LIVE FEED
priority = {"Hiring Post": 0, "Direct ATS": 1, "GitHub Repo": 2, "Newsletter": 3, "Job": 4}
new_jobs.sort(key=lambda x: priority.get(x["tag"], 4))

for j in new_jobs[:20]:
    badge_map = {
        "Hiring Post": "🔥 HIRING POST",
        "Direct ATS": "🎯 DIRECT ATS",
        "GitHub Repo": "📦 GITHUB REPO",
        "Newsletter": "📰 NEWSLETTER",
    }
    badge = badge_map.get(j["tag"], "🚀 NEW ROLE")
    e = html.escape
    hm_link = f' | 🔍 <a href="{e(j["hm_search_url"], quote=True)}">Find Hiring Manager</a>' if j["hm_search_url"] else ""

    msg = (
        f"<b>{badge} | {e(j['market_type'])}</b>\n"
        f"<b>{e(j['title'])} — {e(j['company'])}</b>\n"
        f"📍 {e(j['location'])} | 📌 {e(j['source'])}\n\n"
        f"<b>📊 Quick Intel:</b>\n"
        f"• <b>Exp:</b> {e(j['experience'])}\n"
        f"• <b>Package:</b> {e(j['package'])}\n"
        f"• <b>Summary:</b> {e(j['summary'])}\n\n"
        f"<b>⚡ Standout Move:</b>\n"
        f"• {e(j['standout_angle'])}\n"
        f"• 🔗 <a href=\"{e(j['url'], quote=True)}\">Apply / View Post</a>{hm_link}"
    )

    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": msg,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=15,
        )
        if resp.status_code != 200:
            print(f"Telegram API error ({resp.status_code}): {resp.text}")
    except Exception as e_err:
        print(f"Telegram send error: {e_err}")

with open(SEEN_FILE, "w", encoding="utf-8") as f:
    json.dump(seen[:800], f, indent=2)

print(f"Done. Discovered {len(new_jobs)} new roles across all 8 layers.")
