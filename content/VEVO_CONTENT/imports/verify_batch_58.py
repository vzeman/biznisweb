#!/usr/bin/env python3
"""Read back batch 58 directly from VEVO admin and the public storefront."""
from concurrent.futures import ThreadPoolExecutor

import json
from build_batch_58_decorative_textiles import ARTICLES, BATCH, EXPORTS, outgoing_urls, write_json
from scan_batch_57_admin_candidates import SECTIONS, contains_phrase, load_mcp, normalize
from verify_batch_45_public import verify_article, verify_link

ALIASES = (
    ("ikat", "ikkat", "ikatova tkanina", "ikatovy vzor"),
    ("kalandrovana tkanina", "kalandrovany textil", "kalandrovanie textilu", "calendered fabric", "chintz", "glazovana bavlna"),
    ("devore", "burn out fabric", "burnout fabric", "ausbrenner", "vyzierana potlac"),
    ("flockova potlac", "flokovana potlac", "flokova potlac", "flock print", "flocked fabric", "flokovanie", "zamatova potlac"),
)
EXPLORATORY = (
    ("batika", "batik"), ("mercerizacia", "mercerovana bavlna", "mercerized cotton"),
    ("smocking", "smokovanie"), ("broderie anglaise", "dierkovana vysivka"),
    ("brokat", "brocade"),
)


def scan(articles, *, published):
    mcp = load_mcp()
    expected = ALIASES if published else ALIASES + EXPLORATORY
    sections = {}
    for name, block in SECTIONS.items():
        rows = mcp.admin_list_news_posts(block, limit=mcp.DUPLICATE_SCAN_LIMIT)
        matches = []
        for row in rows:
            title, link = row.get("title"), row.get("link")
            text = normalize(f"{title} {link}")
            hits = [i for i, group in enumerate(expected) if any(contains_phrase(text, alias) for alias in group)]
            for i, article in enumerate(articles):
                if (title == article["title"] or link == article["link"]) and i not in hits:
                    hits.append(i)
            if hits:
                matches.append({key: row.get(key) for key in ("news_id", "title", "link", "active")} | {"subjects": hits})
        sections[name] = {"block": block, "records": len(rows), "matches": matches}

    for i, article in enumerate(articles):
        selected = [(name, row) for name, section in sections.items() for row in section["matches"] if i in row["subjects"]]
        if not published:
            if selected:
                raise ValueError(f"Unresolved duplicate: {article['title']}")
            continue
        if len(selected) != 1:
            raise ValueError(f"Expected one live match: {article['title']}")
        name, row = selected[0]
        if (name, row["title"], row["link"], str(row["active"])) != ("blog", article["title"], article["link"], "1"):
            raise ValueError(f"Unexpected live match: {row}")
    return sections


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--published", action="store_true")
    args = parser.parse_args()
    articles = json.loads(ARTICLES.read_text(encoding="utf-8"))
    sections = scan(articles, published=args.published)
    print(json.dumps(sections, ensure_ascii=False))
    if not args.published:
        write_json(EXPORTS / f"{BATCH}-admin-candidates.json", sections)
        return
    with ThreadPoolExecutor(max_workers=6) as pool:
        public = list(pool.map(verify_article, articles))
        links = list(pool.map(verify_link, sorted(outgoing_urls(articles))))
    for check in public:
        check["ok"] = (
            check["ok"] and check["visible_word_count"] >= 3000
            and check["short_paragraph_count"] == 0 and check["url"] == check["final_url"]
        )
    all_ok = all(check["ok"] for check in public) and all(check["status"] == 200 and check["ok"] for check in links)
    write_json(EXPORTS / f"{BATCH}-publication-verify.json", {
        "batch": BATCH, "all_ok": all_ok, "admin": sections, "article_count": len(public),
        "articles": public, "link_checks": links,
    })
    print(json.dumps({"articles": len(public), "links": len(links), "all_ok": all_ok}))
    if not all_ok:
        raise SystemExit("Independent publication verification failed")


if __name__ == "__main__":
    main()
