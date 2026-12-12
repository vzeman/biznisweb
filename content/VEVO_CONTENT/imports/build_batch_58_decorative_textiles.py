#!/usr/bin/env python3
"""Build VEVO batch 58 from authored topic modules and the existing HTML components."""
from __future__ import annotations

import json
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urljoin

from build_batch_45_fabric_structures import BASE, article_hrefs, fetch_status
from build_batch_49_household_material_systems import render_article
from build_batch_51_woven_surfaces_and_yarns import WORD_RE, jaccard, seven_word_shingles, visible_text
from build_batch_57_surface_colour_denim_peaching_pleats import add_cards

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from vevo_duplicate_guard import slugify

from batch_58_ikat import ARTICLE as IKAT
from batch_58_calender import ARTICLE as CALENDER
from batch_58_devore import ARTICLE as DEVORE
from batch_58_flock import ARTICLE as FLOCK

DATE = "2026-12-12"
BATCH = f"batch-58-{DATE}"
CANDIDATES = ROOT / "batches" / f"batch-58-candidates-{DATE}.txt"
ARTICLES = ROOT / "imports" / f"{BATCH}-articles.json"
EXPORTS = ROOT / "exports"
CARE = ("GINETEX: symboly ošetrovania textilu", "https://www.ginetex.net/share/article/4201/care-symbols")
LABEL = ("Ako čítať ošetrovací štítok", "/n/ako-citat-stitok-na-obleceni-material-symboly-prania-a-spravny-program")
COLOR = ("Stálofarebnosť pri praní a trení", "/n/stalofarebnost-textilu-preco-farby-blednu-pri-prani-svetle-a-treni")
DRY = ("Ako sušiť bielizeň bez zatuchnutia", "/n/ako-susit-bielizen-v-malom-byte-bez-zatuchnutia")


def build():
    source = (IKAT, CALENDER, DEVORE, FLOCK)
    if [a["title"] for a in source] != CANDIDATES.read_text(encoding="utf-8").splitlines():
        raise ValueError("Candidate list differs from authored titles")
    result = []
    similarities = []
    for authored in source:
        article = dict(authored)
        add_cards(article, product_heading=article["product_heading"], product_limit=article["product_limit"])
        article.update(authored["card_copy"])
        article["sources"] = [*article["sources"], CARE]
        article["related"] = [*article["related"], LABEL, COLOR, DRY]
        article["sections"] = [
            {"heading": heading, "paragraphs": paragraphs.split("\n\n")}
            for heading, paragraphs in article["sections"]
        ]
        for index, (title, items) in authored["notes"].items():
            article["sections"][index]["callout"] = {"title": title, "items": items}
        body = render_article(article)
        words = len(WORD_RE.findall(visible_text(body)))
        headings = len(re.findall(r"<h2\b", body))
        print(f"{words} words, {headings} sections: {article['title']}")
        if words < 3000 or headings < 25 or len(article["faq"]) < 12:
            raise ValueError(f"Depth gate failed: {article['title']}")
        shingle = seven_word_shingles(visible_text(body))
        for older in similarities:
            if jaccard(older, shingle) >= 0.13:
                raise ValueError(f"Excessive wording overlap: {article['title']}")
        similarities.append(shingle)
        result.append({
            "title": article["title"], "short": article["short"], "long": body,
            "link": slugify(article["title"]), "date_posted": DATE, "commenting": False,
            "title_tag": article["title"], "description": article["meta"],
        })
    return result


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def outgoing_urls(articles):
    return {urljoin(BASE, href) for article in articles for href in article_hrefs(article["long"])}


def main():
    articles = build()
    write_json(ARTICLES, articles)
    targets = {f"{BASE}/n/{a['link']}" for a in articles}
    outgoing = outgoing_urls(articles)
    with ThreadPoolExecutor(max_workers=6) as pool:
        checks = list(pool.map(fetch_status, sorted(targets | outgoing)))
    for check in checks:
        if check["url"] in targets:
            check["ok"] = check["status"] == 404
        else:
            check["ok"] = check["status"] == 200
    write_json(EXPORTS / f"{BATCH}-link-preflight.json", checks)
    failed = [check for check in checks if not check["ok"]]
    if failed:
        raise SystemExit(json.dumps(failed, ensure_ascii=False, indent=2))
    print(f"Link preflight: {len(outgoing)} outgoing links, {len(targets)} unused slugs")


if __name__ == "__main__":
    main()
