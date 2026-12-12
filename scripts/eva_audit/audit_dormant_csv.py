"""Audit dormant non-frozen MAPPED rows in docs/eva_category_mapping.csv.

Checks:
1. Unknown/unopened eva_id or mismatched eva_name against docs/eva_categories.csv.
2. Cross-supplier consensus conflicts for the same normalized cat_name.
3. Semantic/token mismatch heuristics (zero overlap + suspicious fallback buckets like
   104056 Органайзери, 116270 Ліхтарі, 122926 Намети, 120703 Іграшкові машинки,
   food/alcohol/tobacco/hardware/auto/military/weapons/medical drugs mapped to EVA).
4. Optional `--strict` gate exits non-zero if any critical structural issue exists.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import re
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MAPPING_CSV = ROOT / "docs" / "eva_category_mapping.csv"
EVA_CATS_CSV = ROOT / "docs" / "eva_categories.csv"
DEFAULT_XML = ROOT / "Masterevanew.xml"
FROZEN_PREFIXES = ("1000", "1111", "2222", "2000")

STOPWORDS = {
    "та", "і", "й", "в", "у", "для", "до", "з", "із", "зі", "на", "по", "від",
    "під", "над", "без", "про", "при", "аксесуари", "товари", "інші", "інше",
    "все", "всі", "дом", "дому", "дім", "набори", "набір", "комплект",
    "комплекти", "засоби", "засіб", "вироби", "приладдя", "и", "с", "к", "от",
    "из", "о", "об", "не", "новинки", "sale", "акція", "распродажа",
}

RU_UA_MAP = [
    ("ы", "и"), ("э", "е"), ("ё", "е"), ("ъ", ""), ("ь", ""),
    ("і", "и"), ("ї", "и"), ("є", "е"), ("ґ", "г"),
]

NON_EVA_SUSPECT_RE = re.compile(
    r"\b("
    r"тактич\w*|военн\w*|військов\w*|оружи\w*|збро\w*|кобур\w*|подсумок\w*|підсумок\w*|"
    r"плитоноск\w*|бронежилет\w*|пневматич\w*|патрон\w*|мислив\w*|охот\w*|"
    r"рибал\w*|рыбал\w*|удоч\w*|вудк\w*|спінінг\w*|спиннинг\w*|воблер\w*|котушк\w*риб|"
    r"сигарет\w*|вейп\w*|vape|кальян\w*|табак\w*|тютюн\w*|алкогол\w*|вино|пиво|водк\w*|"
    r"шины|шини|автозапчаст\w*|аккумулятор\w*авто|мотошлем\w*|болгарк\w*|перфоратор\w*|"
    r"сварк\w*|зварюван\w*|бетономешалк\w*|сантехник\w*|унитаз\w*|смесител\w*|радиатор\w*|"
    r"бензопил\w*|мотокос\w*|газонокосилк\w*|генератор\w*|инвертор\w*|стабилизатор\w*"
    r")\b",
    re.IGNORECASE,
)


def is_frozen_row(row: dict) -> bool:
    return row["cat_id"].startswith(FROZEN_PREFIXES) or row["supplier"] == "yavshoke"


def norm_text(s: str) -> str:
    s = (s or "").lower().strip()
    for a, b in RU_UA_MAP:
        s = s.replace(a, b)
    s = re.sub(r"[^a-zа-я0-9]+", " ", s)
    return " ".join(s.split())


def tokenize(s: str) -> list[str]:
    toks = []
    for t in norm_text(s).split():
        if len(t) >= 3 and t not in STOPWORDS:
            toks.append(t[:5])
    return toks


def load_live_cat_ids(xml_path: Path) -> set[str]:
    if not xml_path.exists():
        return set()
    live = set()
    for _, elem in ET.iterparse(str(xml_path), events=("end",)):
        if elem.tag == "offer":
            cid = elem.findtext("categoryId")
            if cid:
                live.add(cid.strip())
            elem.clear()
    return live


def load_trace_cat_ids(trace_path: Path | None) -> set[str]:
    if not trace_path or not trace_path.exists():
        return set()
    seen = set()
    with trace_path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            for key in ("orig_cat_id", "layer1_cid", "layer3_cid", "final_xml_cid"):
                val = str(rec.get(key) or "").strip()
                if val:
                    seen.add(val)
    return seen


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--xml", type=Path, default=DEFAULT_XML)
    ap.add_argument("--trace", type=Path, default=None)
    ap.add_argument("--limit", type=int, default=80)
    ap.add_argument("--strict", action="store_true")
    args = ap.parse_args()

    with EVA_CATS_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        eva_rows = list(csv.DictReader(f))
    eva_by_id = {}
    for r in eva_rows:
        eid = r["eva_id"].strip()
        if eid:
            eva_by_id[eid] = r

    # Build BM25-like IDF over EVA categories
    eva_docs = {}
    df = Counter()
    for eid, r in eva_by_id.items():
        if "відкриті наступними" in r.get("notes", "").lower():
            continue
        toks = set(tokenize(r["eva_name"] + " " + r["eva_path"]))
        eva_docs[eid] = toks
        for t in toks:
            df[t] += 1
    N = max(len(eva_docs), 1)
    idf = {t: math.log((N - c + 0.5) / (c + 0.5) + 1.0) for t, c in df.items()}

    with MAPPING_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))

    live_cids = load_live_cat_ids(args.xml)
    trace_cids = load_trace_cat_ids(args.trace)
    active_cids = live_cids | trace_cids

    dormant_mapped = [
        r for r in rows
        if not is_frozen_row(r)
        and r["status"] == "MAPPED"
        and r["cat_id"] not in live_cids
        and not r["cat_id"].startswith("3000")  # raw supplier cat names check separately too
    ]
    all_non_frozen_mapped = [
        r for r in rows
        if not is_frozen_row(r) and r["status"] == "MAPPED"
    ]
    dormant_all = [
        r for r in all_non_frozen_mapped if r["cat_id"] not in active_cids
    ]

    structural_errors = []
    suspicious_generic = []
    non_eva_suspects = []
    zero_overlap_suspects = []
    name_groups = defaultdict(list)

    GENERIC_DUMP_IDS = {"104056", "101094", "116270", "122926", "120703", "104008", "122905"}

    for r in dormant_all:
        cid = r["cat_id"]
        eid = r["eva_id"].strip()
        cname = r["cat_name"].strip()
        if eid not in eva_by_id:
            structural_errors.append((cid, r["supplier"], cname, eid, "MISSING_EVA_ID"))
            continue
        meta = eva_by_id[eid]
        if "відкриті наступними" in meta.get("notes", "").lower():
            structural_errors.append((cid, r["supplier"], cname, eid, "UNOPENED_EVA_ID"))
            continue
        if r["eva_name"].strip() != meta["eva_name"].strip():
            structural_errors.append((cid, r["supplier"], cname, eid, f"NAME_MISMATCH:{r['eva_name']}!={meta['eva_name']}"))

        name_groups[norm_text(cname)].append(r)

        if NON_EVA_SUSPECT_RE.search(cname):
            non_eva_suspects.append((cid, r["supplier"], cname, eid, meta["eva_name"]))

        ctoks = set(tokenize(cname))
        etoks = eva_docs.get(eid, set())
        overlap = ctoks & etoks

        if eid in GENERIC_DUMP_IDS and not overlap:
            suspicious_generic.append((cid, r["supplier"], cname, eid, meta["eva_name"]))
        elif ctoks and not overlap:
            # Find best BM25-like candidate
            best_eid, best_score = None, 0.0
            for cand_id, cand_toks in eva_docs.items():
                shared = ctoks & cand_toks
                if shared:
                    score = sum(idf[t] for t in shared) / (len(cand_toks) ** 0.25)
                    if score > best_score:
                        best_score = score
                        best_eid = cand_id
            if best_score >= 3.5 and best_eid != eid:
                zero_overlap_suspects.append(
                    (best_score, cid, r["supplier"], cname, eid, meta["eva_name"], best_eid, eva_by_id[best_eid]["eva_name"])
                )

    consensus_conflicts = []
    for k, grp in name_groups.items():
        eids = Counter(x["eva_id"] for x in grp)
        if len(eids) > 1:
            consensus_conflicts.append((k, dict(eids), [(x["cat_id"], x["supplier"], x["eva_id"], x["eva_name"]) for x in grp]))

    trace_info = f" (trace_active={len([r for r in all_non_frozen_mapped if r['cat_id'] in trace_cids])})" if args.trace else ""
    print(f"Total non-frozen MAPPED: {len(all_non_frozen_mapped)} | Dormant (not in XML): {len(dormant_all)}{trace_info}")
    print(f"Structural errors: {len(structural_errors)}")
    for x in structural_errors[:25]:
        print("  STRUCT:", x)
    print(f"\nNon-EVA regex suspects: {len(non_eva_suspects)}")
    for x in non_eva_suspects[:args.limit]:
        print("  NON_EVA:", x)
    print(f"\nGeneric dump (104056/101094/116270/122926/120703) w/o overlap: {len(suspicious_generic)}")
    for x in suspicious_generic[:args.limit]:
        print("  GENERIC:", x)
    print(f"\nCross-supplier consensus conflicts: {len(consensus_conflicts)}")
    for k, counts, items in sorted(consensus_conflicts, key=lambda z: -sum(z[1].values()))[:40]:
        print(f"  CONFLICT '{k}': {counts} -> sample: {items[:4]}")
    print(f"\nZero-overlap high-BM25-alternative suspects: {len(zero_overlap_suspects)}")
    for row in sorted(zero_overlap_suspects, reverse=True)[:args.limit]:
        print(f"  BM25={row[0]:.2f} | {row[1]} ({row[2]}) '{row[3]}' -> CUR {row[4]} ({row[5]}) | BEST {row[6]} ({row[7]})")

    if args.strict and structural_errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
