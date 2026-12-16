"""Ingest historical world-championship & rated boxing bout ledger from Wikipedia.

Pure-CPU ingestion via the official Wikipedia MediaWiki batch API:
  1. Seeds the boxer universe from Wikipedia's 14 world-championship lineage lists
     (Heavyweight through Flyweight) PLUS all fighters in `southpawdata/cv_bouts.parquet`.
  2. Batch-fetches standardized `== Professional boxing record ==` wikitables
     (50 pages per API request, automatically following `{{Main|...}}` record subpages).
  3. Canonicalizes fighter names via Wikipedia redirects, deduplicates mirrored bouts,
     cross-links onto `southpawdata/cv_bouts.parquet` via `pair_key`, and computes
     Boxing Elo ratings via `southpaw_py.calculate_boxing_elo()`.

Writes typed Zstd Parquet files:
  - southpawdata/bouts.parquet        (chronological rated boxing bouts + cv_bout_id link)
  - southpawdata/elo_ratings.parquet  (Boxing Elo ratings via southpaw_py.calculate_boxing_elo)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
import unicodedata
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from southpaw_py.paths import DATA_DIR, ROOT
from southpaw_py.ratings import calculate_boxing_elo

WIKI_API = "https://en.wikipedia.org/w/api.php"
CACHE_DIR = ROOT / "raw_cache" / "wiki_boxing"
HEADERS = {
    "User-Agent": "southpawverse-ingest/1.0 (https://github.com/peteowen1/southpawverse; research)"
}

DIVISION_PAGES: list[tuple[str, str]] = [
    ("Heavyweight", "List of world heavyweight boxing champions"),
    ("Cruiserweight", "List of world cruiserweight boxing champions"),
    ("Light Heavyweight", "List of world light-heavyweight boxing champions"),
    ("Super Middleweight", "List of world super-middleweight boxing champions"),
    ("Middleweight", "List of world middleweight boxing champions"),
    ("Jr Middleweight", "List of world light-middleweight boxing champions"),
    ("Welterweight", "List of world welterweight boxing champions"),
    ("Jr Welterweight", "List of world light-welterweight boxing champions"),
    ("Lightweight", "List of world lightweight boxing champions"),
    ("Super Featherweight", "List of world super-featherweight boxing champions"),
    ("Featherweight", "List of world featherweight boxing champions"),
    ("Super Bantamweight", "List of world super-bantamweight boxing champions"),
    ("Bantamweight", "List of world bantamweight boxing champions"),
    ("Flyweight", "List of world flyweight boxing champions"),
]

KO_TYPES = {"KO", "TKO", "RTD"}
VALID_DEC_TYPES = {"UD", "SD", "MD", "PTS", "DQ", "TD", "NWS", "TKO-I", "WF", "DEC"}

NON_FIGHTER_SUBSTRINGS = (
    "world boxing",
    "international boxing",
    "the ring",
    "championship",
    "champions",
    "category:",
    "file:",
    "image:",
    "template:",
    "wikipedia:",
    "list of ",
    "boxing at ",
    "heavyweight",
    "middleweight",
    "welterweight",
    "lightweight",
    "featherweight",
    "bantamweight",
    "flyweight",
    "cruiserweight",
    "strawweight",
    "vacant",
    "stripped",
    "retired",
    "interim",
    "lineal",
    "undisputed",
    "super title",
    "regular title",
)


def make_session() -> requests.Session:
    sess = requests.Session()
    retry = Retry(total=4, backoff_factor=0.6, status_forcelist=[429, 500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry)
    sess.mount("https://", adapter)
    sess.headers.update(HEADERS)
    return sess


def strip_disambiguator(title: str) -> str:
    """Remove Wikipedia disambiguators like '(boxer)' or '(athlete)'."""
    t = re.sub(r"\s*\([^)]*(?:boxer|fighter|athlete|born \d+)[^)]*\)\s*$", "", title, flags=re.I)
    return re.sub(r"\s+", " ", t).strip()


def norm_ascii(text: str) -> str:
    s = unicodedata.normalize("NFKD", str(text))
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", s).strip()


def norm_fighter_key(name: str) -> str:
    s = norm_ascii(strip_disambiguator(name)).lower()
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def extract_last_name(name: str) -> str:
    """Extract lowercase ASCII last name matching southpawdata/cv_bouts.parquet pair_key."""
    s = norm_ascii(strip_disambiguator(name))
    s = re.sub(r"[^A-Za-z\s\-']", " ", s)
    tokens = [t.strip("-'") for t in s.split() if t.strip("-'")]
    suffixes = {"jr", "sr", "ii", "iii", "iv", "v", "vi"}
    while len(tokens) > 1 and tokens[-1].lower() in suffixes:
        tokens.pop()
    if not tokens:
        return ""
    last = tokens[-1].lower()
    last = re.sub(r"[^a-z]", "", last)
    return last


def make_pair_key(year: int, fa: str, fb: str) -> str:
    la = extract_last_name(fa)
    lb = extract_last_name(fb)
    if not la or not lb:
        return ""
    a, b = sorted([la, lb])
    return f"{int(year)}_{a}_{b}"


def fetch_wiki_batch(
    sess: requests.Session,
    titles: list[str],
    batch_size: int = 50,
    refresh: bool = False,
) -> tuple[dict[str, str], dict[str, str]]:
    """Batch-fetch Wikipedia wikitext for a list of titles.

    Returns:
      - pages_map: {canonical_title: wikitext}
      - alias_map: {input_or_redirect_title_lower: canonical_title}
    """
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    pages_map: dict[str, str] = {}
    alias_map: dict[str, str] = {}

    clean_titles = list(dict.fromkeys([t.strip() for t in titles if t and t.strip()]))

    for i in range(0, len(clean_titles), batch_size):
        chunk = clean_titles[i : i + batch_size]
        key = hashlib.sha1("|".join(chunk).encode("utf-8")).hexdigest()[:16]
        cache_path = CACHE_DIR / f"batch_{len(chunk)}_{key}.json"

        if cache_path.exists() and not refresh:
            data = json.loads(cache_path.read_text(encoding="utf-8"))
        else:
            params = {
                "action": "query",
                "format": "json",
                "prop": "revisions",
                "rvprop": "content",
                "rvslots": "main",
                "redirects": 1,
                "titles": "|".join(chunk),
            }
            resp = sess.post(WIKI_API, data=params, timeout=40)
            resp.raise_for_status()
            data = resp.json()
            cache_path.write_text(json.dumps(data), encoding="utf-8")
            time.sleep(0.08)

        q = data.get("query", {})
        # Track normalizations and redirects
        norm_map = {n["from"]: n["to"] for n in q.get("normalized", [])}
        redir_map = {r["from"]: r["to"] for r in q.get("redirects", [])}

        for orig in chunk:
            cur = norm_map.get(orig, orig)
            seen = {cur}
            while cur in redir_map and redir_map[cur] not in seen:
                cur = redir_map[cur]
                seen.add(cur)
            alias_map[orig.lower()] = cur
            alias_map[strip_disambiguator(orig).lower()] = cur

        for _pid, page in q.get("pages", {}).items():
            if "missing" in page:
                continue
            title = page.get("title", "")
            revs = page.get("revisions", [])
            if not title or not revs:
                continue
            slot = revs[0].get("slots", {}).get("main", {})
            txt = slot.get("*") or slot.get("content") or ""
            if txt:
                pages_map[title] = txt
                alias_map[title.lower()] = title
                alias_map[strip_disambiguator(title).lower()] = title

    return pages_map, alias_map


def extract_champion_titles(div_pages: dict[str, str]) -> dict[str, str]:
    """Extract linked boxer titles and their primary division from world-champion lists."""
    title_to_div: dict[str, str] = {}
    page_to_div = {pg: div for div, pg in DIVISION_PAGES}

    for pg_title, wikitext in div_pages.items():
        div = page_to_div.get(pg_title, "Unknown")
        # Scan wikitable rows only
        in_table = False
        for line in wikitext.splitlines():
            ls = line.strip()
            if ls.startswith("{|"):
                in_table = True
                continue
            if ls.startswith("|}"):
                in_table = False
                continue
            if not in_table or ls.startswith("!"):
                continue

            # Extract wikilinks in champion cells (avoid flagicon/country links)
            cleaned_line = re.sub(r"\{\{flag(?:icon|u|country)?\|[^}]+\}\}", "", line, flags=re.I)
            for tgt, _disp in re.findall(r"\[\[([^|\]]+)(?:\|([^\]]+))?\]\]", cleaned_line):
                tgt = tgt.split("#")[0].strip()
                if not tgt or len(tgt) < 4 or len(tgt) > 55:
                    continue
                tl = tgt.lower()
                if any(bad in tl for bad in NON_FIGHTER_SUBSTRINGS):
                    continue
                # Person titles normally have 2-4 words and no digits (unless disambiguator)
                base = strip_disambiguator(tgt)
                words = base.split()
                if not (2 <= len(words) <= 5) or re.search(r"\d", base):
                    continue
                if tgt not in title_to_div:
                    title_to_div[tgt] = div

    return title_to_div


def clean_wiki_cell(cell: str) -> str:
    """Strip wiki markup from a single table cell and return clean text."""
    s = re.sub(r"<!--.*?-->", "", cell, flags=re.S)
    s = re.sub(r"<ref[^>]*>.*?</ref>", "", s, flags=re.S)
    s = re.sub(r"<ref[^/]*/>", "", s)
    s = re.sub(r"<br\s*/?>", " ", s, flags=re.I)
    s = re.sub(r"<[^>]+>", "", s)
    # Strip style attributes before a single pipe (avoid matching inside [[...]] or {{...}})
    if "|" in s and not s.lstrip().startswith(("[[", "{{")):
        head, tail = s.split("|", 1)
        if any(k in head.lower() for k in ("style", "align", "bgcolor", "rowspan", "colspan", "class", "data-sort")):
            s = tail
    # Handle {{dts|YYYY|MM|DD}} and {{Date table sorting|...}}
    s = re.sub(
        r"\{\{(?:dts|date table sorting)\|(?:format=[^|]+\|)?(\d{4})\|(\d{1,2})\|(\d{1,2})[^}]*\}\}",
        r"\1-\2-\3",
        s,
        flags=re.I,
    )
    s = re.sub(r"\{\{(?:dts|date table sorting)\|([^|}]+)[^}]*\}\}", r"\1", s, flags=re.I)
    # Handle {{sortname|First|Last...}}
    s = re.sub(r"\{\{sortname\|([^|}]+)\|([^|}]+)[^}]*\}\}", r"\1 \2", s, flags=re.I)
    # Extract wikilink display text BEFORE template stripping so [[Target|Disp]] inside {{small|...}} stays intact
    s = re.sub(r"\[\[[^|\]]+\|([^\]]+)\]\]", r"\1", s)
    s = re.sub(r"\[\[([^\]]+)\]\]", r"\1", s)
    # Handle {{small|text}}, {{nowrap|text}}, {{abbr|text|...}}
    for _ in range(3):
        s = re.sub(r"\{\{(?:small|nowrap|abbr|sort)\|([^|}]+)(?:\|[^}]*)?\}\}", r"\1", s, flags=re.I)
    # Remove remaining templates like {{yes2}}, {{no2}}, {{draw}}, {{flagicon|...}}
    s = re.sub(r"\{\{[^{}]*\}\}", " ", s)
    s = s.replace("'''", "").replace("''", "").replace("&nbsp;", " ")
    s = re.sub(r"\s+", " ", s).strip()
    return s


def extract_opponent_from_cell(cell: str) -> tuple[str, str, bool]:
    """Return (display_name, wiki_target_title, is_linked) from an opponent cell."""
    cleaned = re.sub(r"<!--.*?-->", "", cell, flags=re.S)
    cleaned = re.sub(r"\{\{flag(?:icon|u|country)?\|[^}]+\}\}", "", cleaned, flags=re.I)
    # Check for {{sortname|First|Last|OptionalLink}}
    sm = re.search(r"\{\{sortname\|([^|}]+)\|([^|}]+)(?:\|([^|}]+))?[^}]*\}\}", cleaned, flags=re.I)
    if sm:
        disp = f"{sm.group(1).strip()} {sm.group(2).strip()}"
        tgt = (sm.group(3) or disp).strip()
        is_linked = "nolink=1" not in cleaned.lower()
        return strip_disambiguator(disp), tgt, is_linked

    # Check for first wikilink [[Target|Display]] or [[Target]]
    lm = re.search(r"\[\[([^|\]]+)(?:\|([^\]]+))?\]\]", cleaned)
    if lm:
        tgt = lm.group(1).split("#")[0].strip()
        disp = (lm.group(2) or tgt).strip()
        return strip_disambiguator(disp), tgt, True

    plain = clean_wiki_cell(cell)
    return strip_disambiguator(plain), plain, False


def infer_division(notes: str, fallback: str) -> str:
    nl = notes.lower()
    checks = [
        ("light heavyweight", "Light Heavyweight"),
        ("light-heavyweight", "Light Heavyweight"),
        ("super middleweight", "Super Middleweight"),
        ("super-middleweight", "Super Middleweight"),
        ("cruiserweight", "Cruiserweight"),
        ("heavyweight", "Heavyweight"),
        ("light middleweight", "Jr Middleweight"),
        ("super welterweight", "Jr Middleweight"),
        ("junior middleweight", "Jr Middleweight"),
        ("middleweight", "Middleweight"),
        ("light welterweight", "Jr Welterweight"),
        ("super lightweight", "Jr Welterweight"),
        ("junior welterweight", "Jr Welterweight"),
        ("welterweight", "Welterweight"),
        ("super featherweight", "Super Featherweight"),
        ("junior lightweight", "Super Featherweight"),
        ("lightweight", "Lightweight"),
        ("super bantamweight", "Super Bantamweight"),
        ("junior featherweight", "Super Bantamweight"),
        ("featherweight", "Featherweight"),
        ("super flyweight", "Bantamweight"),
        ("bantamweight", "Bantamweight"),
        ("flyweight", "Flyweight"),
    ]
    for pat, label in checks:
        if pat in nl:
            return label
    return fallback


def find_record_section(wikitext: str) -> tuple[str, str | None]:
    """Locate the Professional boxing record section and any {{Main|...}} subpage."""
    m = re.search(r"==+\s*Professional boxing record\s*==+", wikitext, flags=re.I)
    if m:
        start = m.end()
        nxt = re.search(r"\n==[^=].*?==", wikitext[start:])
        section = wikitext[start : start + nxt.start()] if nxt else wikitext[start:]
        if "{|" in section and re.search(r"!\s*Result", section, re.I) and re.search(r"!\s*Opponent", section, re.I):
            return section, None
        mm = re.search(r"\{\{(?:Main|See also|Further)\|([^|}#]+)", section, flags=re.I)
        if mm:
            return "", mm.group(1).strip()
        return section, None

    # Dedicated subpages that contain the record table directly
    if "wikitable" in wikitext and re.search(r"!\s*Result", wikitext, re.I) and re.search(r"!\s*Opponent", wikitext, re.I):
        return wikitext, None

    # Follow {{Main|Boxing career of ...}} or {{Main|Professional boxing record of ...}}
    for mm in re.finditer(r"\{\{(?:Main|See also|Further)\|([^}]+)\}\}", wikitext, flags=re.I):
        for part in mm.group(1).split("|"):
            cand = part.split("#")[0].strip()
            if "=" in cand:
                continue
            if re.search(r"\b(boxing career|boxing record|career of|fights of)\b", cand, re.I):
                return "", cand
    return "", None


def parse_boxing_record_table(
    boxer_name: str,
    section_text: str,
    fallback_division: str,
) -> tuple[list[dict[str, Any]], int]:
    """Parse Wikipedia's standardized Professional boxing record wikitable."""
    tb_match = re.search(r"\{\|.*?\n\|\}", section_text, flags=re.S)
    if not tb_match:
        return [], 0

    table = tb_match.group(0)
    raw_rows = re.split(r"\n\|-[^\n]*\n", table)

    # Identify column indices from header row
    col_map: dict[str, int] = {}
    header_found = False
    bouts: list[dict[str, Any]] = []
    n_excluded = 0

    for raw_row in raw_rows:
        lines = [ln for ln in raw_row.splitlines() if ln.strip() and not ln.strip().startswith("{|") and not ln.strip().startswith("|}")]
        if not lines:
            continue

        # Header row detection
        if not header_found and any(ln.lstrip().startswith("!") for ln in lines):
            headers: list[str] = []
            for ln in lines:
                s = ln.lstrip()
                if s.startswith("!"):
                    parts = s[1:].split("!!")
                    for p in parts:
                        headers.append(clean_wiki_cell(p).lower())
            for idx, h in enumerate(headers):
                if "result" in h:
                    col_map["result"] = idx
                elif "opponent" in h:
                    col_map["opponent"] = idx
                elif "type" in h or "method" in h:
                    col_map["type"] = idx
                elif "round" in h:
                    col_map["round"] = idx
                elif "date" in h:
                    col_map["date"] = idx
                elif "location" in h or "venue" in h:
                    col_map["location"] = idx
                elif "note" in h:
                    col_map["notes"] = idx
            if {"result", "opponent", "type", "date"} <= set(col_map.keys()):
                header_found = True
            continue

        if not header_found:
            continue

        # Extract cells from data row
        cells: list[str] = []
        for ln in lines:
            s = ln.lstrip()
            if s.startswith("|"):
                # Split inline || separators (but not inside [[...]] or {{...}})
                parts = re.split(r"\|\|", s[1:])
                cells.extend(parts)
            elif cells:
                cells[-1] += " " + s

        if len(cells) < max(col_map["result"], col_map["opponent"], col_map["type"], col_map["date"]) + 1:
            continue

        res_raw = clean_wiki_cell(cells[col_map["result"]]).lower()
        if res_raw.startswith("win"):
            result_a = 1.0
        elif res_raw.startswith("loss"):
            result_a = 0.0
        elif res_raw.startswith("draw"):
            result_a = 0.5
        elif any(k in res_raw for k in ("nc", "no contest", "nd", "nws")):
            n_excluded += 1
            continue
        else:
            continue

        opp_disp, opp_tgt, opp_linked = extract_opponent_from_cell(cells[col_map["opponent"]])
        if not opp_disp or len(opp_disp) < 3 or opp_disp.lower() in ("tba", "tbd", "unknown"):
            continue

        method_raw = clean_wiki_cell(cells[col_map["type"]]).upper()
        method_code = re.split(r"[\s,(/]+", method_raw)[0].strip() if method_raw else "UNK"
        is_ko = method_code in KO_TYPES

        date_raw = clean_wiki_cell(cells[col_map["date"]])
        # Require an explicit 4-digit historical year so year-less cells never default to current year
        if not re.search(r"\b(18\d{2}|19\d{2}|20[0-2]\d)\b", date_raw):
            continue
        dt = pd.to_datetime(date_raw, format="mixed", errors="coerce")
        if pd.isna(dt) or not (1880 <= dt.year <= 2026):
            continue

        rnd_raw = clean_wiki_cell(cells[col_map["round"]]) if "round" in col_map and col_map["round"] < len(cells) else ""
        loc_raw = clean_wiki_cell(cells[col_map["location"]]) if "location" in col_map and col_map["location"] < len(cells) else ""
        notes_raw = clean_wiki_cell(cells[col_map["notes"]]) if "notes" in col_map and col_map["notes"] < len(cells) else ""

        rnd_m = re.match(r"(\d+)", rnd_raw)
        round_num = int(rnd_m.group(1)) if rnd_m else None

        is_title = bool(re.search(r"\b(title|championship|wba|wbc|ibf|wbo|the ring|lineal|undisputed)\b", notes_raw, re.I))
        division = infer_division(notes_raw, fallback_division)

        bouts.append({
            "date": dt.strftime("%Y-%m-%d"),
            "year": int(dt.year),
            "fighter_a": boxer_name,
            "fighter_b": opp_disp,
            "opp_wiki_target": opp_tgt,
            "opp_is_linked": opp_linked,
            "result_a": result_a,
            "method": method_code,
            "is_ko": is_ko,
            "round": round_num,
            "division": division,
            "is_title_bout": is_title,
            "location": loc_raw[:160],
            "notes": notes_raw[:240],
        })

    return bouts, n_excluded


def enrich_elo_table(bouts: pd.DataFrame, elo_df: pd.DataFrame) -> pd.DataFrame:
    """Add career record, KO wins, peak Elo, title bouts, CV linkage, and active flag."""
    ratings: dict[str, float] = {}
    peak: dict[str, float] = {}
    k, ko_mult, init_elo = 32.0, 1.25, 1500.0
    for row in bouts.itertuples(index=False):
        fa, fb, sa = str(row.fighter_a), str(row.fighter_b), float(row.result_a)
        ra = ratings.get(fa, init_elo)
        rb = ratings.get(fb, init_elo)
        ea = 1.0 / (1.0 + 10.0 ** ((rb - ra) / 400.0))
        ko_flag = bool(row.is_ko) and sa != 0.5
        k_eff = k * ko_mult if ko_flag else k
        ra_new = ra + k_eff * (sa - ea)
        rb_new = rb + k_eff * ((1.0 - sa) - (1.0 - ea))
        ratings[fa] = ra_new
        ratings[fb] = rb_new
        peak[fa] = max(peak.get(fa, init_elo), ra_new)
        peak[fb] = max(peak.get(fb, init_elo), rb_new)

    side_a = pd.DataFrame({
        "fighter": bouts["fighter_a"],
        "date": bouts["date"],
        "division": bouts["division"],
        "win": (bouts["result_a"] == 1.0).astype(int),
        "loss": (bouts["result_a"] == 0.0).astype(int),
        "draw": (bouts["result_a"] == 0.5).astype(int),
        "ko_win": ((bouts["result_a"] == 1.0) & bouts["is_ko"]).astype(int),
        "title_bout": bouts["is_title_bout"].astype(int),
        "cv_linked": bouts["cv_bout_id"].notna().astype(int),
    })
    side_b = pd.DataFrame({
        "fighter": bouts["fighter_b"],
        "date": bouts["date"],
        "division": bouts["division"],
        "win": (bouts["result_a"] == 0.0).astype(int),
        "loss": (bouts["result_a"] == 1.0).astype(int),
        "draw": (bouts["result_a"] == 0.5).astype(int),
        "ko_win": ((bouts["result_a"] == 0.0) & bouts["is_ko"]).astype(int),
        "title_bout": bouts["is_title_bout"].astype(int),
        "cv_linked": bouts["cv_bout_id"].notna().astype(int),
    })
    long_df = pd.concat([side_a, side_b], ignore_index=True)

    stats = long_df.groupby("fighter", as_index=False).agg(
        wins=("win", "sum"),
        losses=("loss", "sum"),
        draws=("draw", "sum"),
        ko_wins=("ko_win", "sum"),
        title_bouts=("title_bout", "sum"),
        cv_bouts_linked=("cv_linked", "sum"),
        first_bout_date=("date", "min"),
        last_bout_date=("date", "max"),
        primary_division=("division", lambda s: s[s != "Unknown"].mode().iloc[0] if (s != "Unknown").any() else "Unknown"),
    )

    max_date = pd.to_datetime(bouts["date"]).max()
    active_cutoff = (max_date - pd.Timedelta(days=730)).strftime("%Y-%m-%d")

    out = elo_df.merge(stats, on="fighter", how="left")
    out["peak_elo"] = out["fighter"].map(peak).astype("float64")
    out["is_active"] = out["last_bout_date"] >= active_cutoff
    out["rank_all_time"] = np.arange(1, len(out) + 1, dtype=np.int32)
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Wikipedia boxing records and compute Boxing Elo.")
    parser.add_argument("--refresh", action="store_true", help="Re-fetch Wikipedia pages ignoring cache.")
    args = parser.parse_args()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    sess = make_session()

    # 1. Fetch 14 world championship lineage lists
    print("Fetching 14 Wikipedia world-championship lineage pages...", flush=True)
    div_titles = [pg for _div, pg in DIVISION_PAGES]
    div_pages, _ = fetch_wiki_batch(sess, div_titles, batch_size=20, refresh=args.refresh)
    champ_to_div = extract_champion_titles(div_pages)
    print(f"Extracted {len(champ_to_div):,} champion page links across {len(div_pages)} divisions.", flush=True)

    # 2. Load cv_bouts.parquet fighters to maximize cross-link coverage
    cv_pq = DATA_DIR / "cv_bouts.parquet"
    cv_df = pd.read_parquet(cv_pq) if cv_pq.exists() else pd.DataFrame()
    cv_fighter_div: dict[str, str] = {}
    if not cv_df.empty:
        for col in ("fighter_a", "fighter_b"):
            for fname, div in zip(cv_df[col].dropna(), cv_df["division"].fillna("Unknown")):
                fn = str(fname).strip()
                if fn and len(fn) >= 4 and fn not in cv_fighter_div:
                    cv_fighter_div[fn] = str(div)
        print(f"Loaded {len(cv_df):,} CV bouts ({len(cv_fighter_div):,} unique CV fighters) for seeding & cross-linking.", flush=True)

    # Combine seeds (champions + CV fighters)
    seed_to_div: dict[str, str] = dict(champ_to_div)
    for fn, div in cv_fighter_div.items():
        if fn not in seed_to_div:
            seed_to_div[fn] = div

    seed_titles = list(seed_to_div.keys())
    print(f"Batch-fetching {len(seed_titles):,} boxer Wikipedia pages (50 per API request)...", flush=True)
    pages_map, alias_map = fetch_wiki_batch(sess, seed_titles, batch_size=50, refresh=args.refresh)
    print(f"Fetched {len(pages_map):,} resolved Wikipedia articles.", flush=True)

    # Map canonical titles back to fallback division
    canon_div: dict[str, str] = {}
    for orig, div in seed_to_div.items():
        c = alias_map.get(orig.lower(), orig)
        if c not in canon_div or canon_div[c] == "Unknown":
            canon_div[c] = div

    # Identify any {{Main|...}} subpages for boxers whose record table lives on a dedicated subpage
    subpage_to_boxer: dict[str, str] = {}
    inline_sections: dict[str, str] = {}
    for title, wikitext in pages_map.items():
        sec, sub = find_record_section(wikitext)
        if sec and "{|" in sec:
            inline_sections[title] = sec
        elif sub:
            subpage_to_boxer[sub] = title

    if subpage_to_boxer:
        print(f"Following {len(subpage_to_boxer):,} dedicated `Professional boxing record` subpages...", flush=True)
        sub_pages, sub_alias = fetch_wiki_batch(sess, list(subpage_to_boxer.keys()), batch_size=50, refresh=args.refresh)
        for sub_req, boxer_title in subpage_to_boxer.items():
            resolved = sub_alias.get(sub_req.lower(), sub_req)
            if resolved in sub_pages:
                sub_sec, _ = find_record_section(sub_pages[resolved])
                if sub_sec and "{|" in sub_sec:
                    inline_sections[boxer_title] = sub_sec

    print(f"Parsing boxing record wikitables across {len(inline_sections):,} boxer pages...", flush=True)

    # Build canonical fighter name map (strip "(boxer)" disambiguators)
    canon_name_map: dict[str, str] = {}
    for k_low, tgt in alias_map.items():
        canon_name_map[k_low] = strip_disambiguator(tgt)
    for title in pages_map:
        clean = strip_disambiguator(title)
        canon_name_map[title.lower()] = clean
        canon_name_map[clean.lower()] = clean

    raw_bouts: list[dict[str, Any]] = []
    total_nc = 0
    parsed_boxers = 0
    for title, sec_txt in inline_sections.items():
        boxer_clean = strip_disambiguator(title)
        fallback_div = canon_div.get(title, "Unknown")
        rows, n_exc = parse_boxing_record_table(boxer_clean, sec_txt, fallback_div)
        total_nc += n_exc
        if rows:
            parsed_boxers += 1
            raw_bouts.extend(rows)

    print(f"Parsed {len(raw_bouts):,} raw bout rows from {parsed_boxers:,} boxers ({total_nc:,} NC/ND excluded).", flush=True)

    # Compute each primary boxer's own-page career year span to guard against unlinked namesakes
    # (e.g., an unlinked 1966 Filipino club fighter named "Joe Louis" vs 1934-1951 Joe Louis)
    own_span: dict[str, tuple[int, int]] = {}
    for r in raw_bouts:
        ka = norm_fighter_key(r["fighter_a"])
        yr = r["year"]
        if ka not in own_span:
            own_span[ka] = (yr, yr)
        else:
            lo, hi = own_span[ka]
            own_span[ka] = (min(lo, yr), max(hi, yr))

    # Canonicalize opponent names using Wikipedia redirect map and deduplicate within <= 7 days
    pair_records: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for r in raw_bouts:
        fa = r["fighter_a"]
        opp_tgt_low = r["opp_wiki_target"].lower()
        opp_disp_low = r["fighter_b"].lower()
        if r["opp_is_linked"]:
            fb = canon_name_map.get(opp_tgt_low) or canon_name_map.get(opp_disp_low) or r["fighter_b"]
        else:
            cand_fb = canon_name_map.get(opp_disp_low)
            if cand_fb:
                ck = norm_fighter_key(cand_fb)
                if ck in own_span and not (own_span[ck][0] - 5 <= r["year"] <= own_span[ck][1] + 5):
                    # Unlinked namesake from a completely different era — keep distinct!
                    fb = f"{r['fighter_b']} ({r['year']})"
                else:
                    fb = cand_fb
            else:
                fb = r["fighter_b"]

        ka = norm_fighter_key(fa)
        kb = norm_fighter_key(fb)
        if not ka or not kb or ka == kb:
            continue

        dt_ord = pd.Timestamp(r["date"]).toordinal()
        if ka <= kb:
            pkey = (ka, kb)
            cand = {
                "date": r["date"],
                "dt_ord": dt_ord,
                "year": r["year"],
                "fighter_a": fa,
                "fighter_b": fb,
                "result_a": r["result_a"],
                "method": r["method"],
                "is_ko": r["is_ko"],
                "round": r["round"],
                "division": r["division"],
                "is_title_bout": r["is_title_bout"],
                "location": r["location"],
                "notes": r["notes"],
            }
        else:
            pkey = (kb, ka)
            cand = {
                "date": r["date"],
                "dt_ord": dt_ord,
                "year": r["year"],
                "fighter_a": fb,
                "fighter_b": fa,
                "result_a": 1.0 - r["result_a"],
                "method": r["method"],
                "is_ko": r["is_ko"],
                "round": r["round"],
                "division": r["division"],
                "is_title_bout": r["is_title_bout"],
                "location": r["location"],
                "notes": r["notes"],
            }

        bucket = pair_records.setdefault(pkey, [])
        matched = None
        for prev in bucket:
            if abs(prev["dt_ord"] - cand["dt_ord"]) <= 7:
                matched = prev
                break
        if matched is None:
            bucket.append(cand)
        else:
            if cand["is_title_bout"] and not matched["is_title_bout"]:
                matched["is_title_bout"] = True
            if matched["division"] == "Unknown" and cand["division"] != "Unknown":
                matched["division"] = cand["division"]
            if len(cand["notes"]) > len(matched["notes"]):
                matched["notes"] = cand["notes"]
            if not matched["location"] and cand["location"]:
                matched["location"] = cand["location"]
            if matched["round"] is None and cand["round"] is not None:
                matched["round"] = cand["round"]

    dedup_rows = [rec for bucket in pair_records.values() for rec in bucket]
    for rec in dedup_rows:
        rec.pop("dt_ord", None)

    bouts = pd.DataFrame(dedup_rows)
    bouts = bouts.sort_values(["date", "fighter_a", "fighter_b"]).reset_index(drop=True)

    bouts["winner"] = np.where(
        bouts["result_a"] == 1.0,
        bouts["fighter_a"],
        np.where(bouts["result_a"] == 0.0, bouts["fighter_b"], "Draw"),
    )
    bouts["pair_key"] = [
        make_pair_key(y, fa, fb)
        for y, fa, fb in zip(bouts["year"], bouts["fighter_a"], bouts["fighter_b"])
    ]
    bouts["bout_key"] = [
        f"{d}_{norm_fighter_key(fa).replace(' ', '_')}_vs_{norm_fighter_key(fb).replace(' ', '_')}"
        for d, fa, fb in zip(bouts["date"], bouts["fighter_a"], bouts["fighter_b"])
    ]

    # Cross-link with southpawdata/cv_bouts.parquet on pair_key
    bouts["cv_bout_id"] = pd.Series([None] * len(bouts), dtype="object")
    n_cv_exact = 0
    n_cv_unique_bouts = 0
    if not cv_df.empty and "pair_key" in cv_df.columns:
        cv_pk_map = cv_df.drop_duplicates("pair_key").set_index("pair_key")["bout_id"].to_dict()
        bouts["cv_bout_id"] = bouts["pair_key"].map(cv_pk_map)
        n_cv_exact = int(bouts["cv_bout_id"].notna().sum())
        n_cv_unique_bouts = int(bouts["cv_bout_id"].dropna().nunique())

    # Clean dtypes
    bouts["year"] = bouts["year"].astype("int32")
    bouts["result_a"] = bouts["result_a"].astype("float64")
    bouts["is_ko"] = bouts["is_ko"].astype("bool")
    bouts["is_title_bout"] = bouts["is_title_bout"].astype("bool")
    bouts["round"] = pd.to_numeric(bouts["round"], errors="coerce").astype("Int64")

    col_order = [
        "bout_key",
        "pair_key",
        "cv_bout_id",
        "date",
        "year",
        "division",
        "is_title_bout",
        "fighter_a",
        "fighter_b",
        "result_a",
        "winner",
        "method",
        "is_ko",
        "round",
        "location",
        "notes",
    ]
    bouts = bouts[col_order].copy()

    bouts_pq = DATA_DIR / "bouts.parquet"
    bouts.to_parquet(bouts_pq, index=False, compression="zstd")
    print(
        f"Saved {len(bouts):,} deduplicated rated boxing bouts ({bouts['date'].min()} to {bouts['date'].max()}, "
        f"{int(bouts['is_title_bout'].sum()):,} title bouts) -> {bouts_pq} ({bouts_pq.stat().st_size / 1024:.1f} KB)",
        flush=True,
    )
    if not cv_df.empty:
        print(
            f"Cross-linked {n_cv_unique_bouts:,} / {len(cv_df):,} cv_bouts.parquet bouts "
            f"({100.0 * n_cv_unique_bouts / len(cv_df):.1f}%, {n_cv_exact:,} ledger rows) via exact pair_key!",
            flush=True,
        )

    elo_base = calculate_boxing_elo(bouts)
    elo_full = enrich_elo_table(bouts, elo_base)
    elo_pq = DATA_DIR / "elo_ratings.parquet"
    elo_full.to_parquet(elo_pq, index=False, compression="zstd")
    print(
        f"Saved {len(elo_full):,} rated boxers -> {elo_pq} ({elo_pq.stat().st_size / 1024:.1f} KB)",
        flush=True,
    )

    print("\n=== Top 20 All-Time Boxing Elo (Final Rating) ===")
    cols = ["rank_all_time", "fighter", "elo", "peak_elo", "bouts", "wins", "losses", "draws", "ko_wins", "primary_division", "last_bout_date"]
    print(elo_full[cols].head(20).to_string(index=False))

    print("\n=== Top 20 All-Time Peak Boxing Elo ===")
    peak_top = elo_full.sort_values("peak_elo", ascending=False).reset_index(drop=True)
    peak_top.insert(0, "rank_peak", np.arange(1, len(peak_top) + 1))
    print(peak_top[["rank_peak", "fighter", "peak_elo", "elo", "bouts", "wins", "losses", "draws", "primary_division", "last_bout_date"]].head(20).to_string(index=False))

    print("\n=== Top 15 Active Boxing Elo (Fought within 2 years) ===")
    active = elo_full[elo_full["is_active"]].reset_index(drop=True)
    active.insert(0, "rank_active", np.arange(1, len(active) + 1))
    print(active[["rank_active", "fighter", "elo", "peak_elo", "bouts", "wins", "losses", "primary_division", "last_bout_date"]].head(15).to_string(index=False))


if __name__ == "__main__":
    main()
