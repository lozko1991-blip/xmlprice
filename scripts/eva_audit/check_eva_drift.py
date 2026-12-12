"""Anti-drift verification gate for canonical EVA taxonomy, locks, CSV, and XML."""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import eva_taxonomy
import masterevaxml

MAPPING_CSV = ROOT / "docs" / "eva_category_mapping.csv"
TREE_LOCK_JSON = ROOT / "docs" / "eva_tree_lock.json"
SKU_OVERRIDES_JSON = ROOT / "docs" / "eva_sku_overrides.json"
SHEET_CACHE_JSON = ROOT / "scratch" / "eva_sheet_cache.json"
DEFAULT_XML = ROOT / "Masterevanew.xml"

FROZEN_PREFIXES = ("1000", "1111", "2222", "2000")
EMBEDDED_ID_RE = re.compile(
    r"^(?:1100|1200|1300|1400|3000|3333|4444|5555|7777|8888|9999|kievopt_v)(\d{6})$"
)


def build_tree_lock_payload() -> dict:
    """Build deterministic lockfile payload preserving current 910*/900* mappings."""
    tax = eva_taxonomy.load_eva_taxonomy()
    ancestors_by_path = {
        info["path"]: {
            "xml_id": xml_id,
            "name": info["name"],
            "parent_xml_id": info["parent_xml_id"],
        }
        for xml_id, info in sorted(tax["ancestors"].items(), key=lambda kv: kv[1]["path"])
    }
    leaves_by_id = {
        eva_id: {
            "xml_id": info["xml_id"],
            "name": info["name"],
            "path": info["path"],
            "parent_xml_id": info["parent_xml_id"],
        }
        for eva_id, info in sorted(tax["leaves"].items())
    }
    return {
        "_notes": (
            "Canonical EVA 910XXXXXX ancestor and 900<eva_id> leaf ID lockfile. "
            "Generated from docs/eva_categories.csv to prevent ID drift across CSV row reordering or edits."
        ),
        "ancestors": ancestors_by_path,
        "leaves": leaves_by_id,
    }


def _collect_virtual_dicts() -> dict[str, dict]:
    return {
        name: val
        for name, val in vars(masterevaxml).items()
        if re.fullmatch(r"_SUPPLIER_[A-Z0-9]+_VIRTUAL_CATEGORIES", name) and isinstance(val, dict)
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Check EVA anti-drift invariants.")
    ap.add_argument("--xml", type=Path, default=DEFAULT_XML)
    ap.add_argument("--update-locks", action="store_true")
    args = ap.parse_args()

    if args.update_locks:
        payload = build_tree_lock_payload()
        TREE_LOCK_JSON.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(
            f"Updated {TREE_LOCK_JSON}: ancestors={len(payload['ancestors'])}, leaves={len(payload['leaves'])}"
        )

    errors: list[str] = []

    # 1. No UTF-8 BOM on mapping CSV and 1,398 frozen rows identical to git HEAD
    raw_csv = MAPPING_CSV.read_bytes()
    if raw_csv.startswith(b"\xef\xbb\xbf"):
        errors.append("docs/eva_category_mapping.csv contains a UTF-8 BOM")

    with MAPPING_CSV.open("r", encoding="utf-8", newline="") as f:
        cur_rows = list(csv.DictReader(f))
    csv_by_id = {r["cat_id"].strip(): r for r in cur_rows if r.get("cat_id")}

    if (ROOT / ".git").exists():
        head_bytes = subprocess.check_output(
            ["git", "show", "HEAD:docs/eva_category_mapping.csv"], cwd=ROOT
        )
        head_rows = list(csv.DictReader(io.StringIO(head_bytes.decode("utf-8-sig"))))
        hf = [r for r in head_rows if r["cat_id"].startswith(FROZEN_PREFIXES) or r["supplier"] == "yavshoke"]
        cf = [r for r in cur_rows if r["cat_id"].startswith(FROZEN_PREFIXES) or r["supplier"] == "yavshoke"]
        if hf != cf or len(cf) != 1398:
            errors.append(f"Frozen CSV mismatch vs HEAD: head={len(hf)} cur={len(cf)}")

    # 2. load_eva_taxonomy() vs docs/eva_tree_lock.json AND XML categories vs lockfile
    if not TREE_LOCK_JSON.exists():
        errors.append(f"Missing tree lockfile: {TREE_LOCK_JSON}")
        return 1

    lock_doc = json.loads(TREE_LOCK_JSON.read_text(encoding="utf-8"))
    lock_anc = lock_doc.get("ancestors", {})
    lock_leaves = lock_doc.get("leaves", {})
    tax = eva_taxonomy.load_eva_taxonomy()

    tax_anc_by_path = {info["path"]: (xml_id, info["name"]) for xml_id, info in tax["ancestors"].items()}
    if len(tax_anc_by_path) != len(lock_anc):
        errors.append(f"Ancestor count drift: taxonomy={len(tax_anc_by_path)} vs lock={len(lock_anc)}")
    for p, (xid, nm) in tax_anc_by_path.items():
        lk = lock_anc.get(p)
        if not lk or lk.get("xml_id") != xid or lk.get("name") != nm:
            errors.append(f"Ancestor drift at path={p!r}: tax=({xid}, {nm}) vs lock={lk}")
            break

    if set(tax["leaves"].keys()) != set(lock_leaves.keys()):
        errors.append(f"Leaf set drift: tax={len(tax['leaves'])} vs lock={len(lock_leaves)}")
    for eid, info in tax["leaves"].items():
        lk = lock_leaves.get(eid)
        if not lk or lk.get("xml_id") != info["xml_id"] or lk.get("parent_xml_id") != info["parent_xml_id"]:
            errors.append(f"Leaf drift at eva_id={eid}: tax={info} vs lock={lk}")
            break

    open_eids = set(tax["leaves"].keys())
    if "106316" in open_eids:
        errors.append("Unopened category 106316 present in open EVA taxonomy")

    # 3. Every _SUPPLIER_*_VIRTUAL_CATEGORIES key maps cleanly in CSV + matches embedded 6-digit open EVA ID
    vdicts = _collect_virtual_dicts()
    if len(vdicts) == 0:
        errors.append("No _SUPPLIER_*_VIRTUAL_CATEGORIES dicts found in masterevaxml")
    for dict_name, vmap in sorted(vdicts.items()):
        for key in vmap:
            row = csv_by_id.get(key)
            if not row or row.get("status") not in ("MAPPED", "NO_EVA_CATEGORY"):
                errors.append(f"Virtual key {key} from {dict_name} missing or invalid status in CSV")
                continue
            eid = (row.get("eva_id") or "").strip()
            if row.get("status") == "NO_EVA_CATEGORY":
                if eid:
                    errors.append(f"NO_EVA_CATEGORY key {key} ({dict_name}) has non-empty eva_id={eid!r}")
                continue
            if eid not in open_eids or eid == "106316":
                errors.append(f"Virtual key {key} from {dict_name} targets invalid eva_id={eid!r}")
                continue
            m = EMBEDDED_ID_RE.match(key)
            if m and m.group(1) in open_eids and eid != m.group(1):
                errors.append(
                    f"Embedded EVA ID mismatch for {key} ({dict_name}): csv eva_id={eid} != {m.group(1)}"
                )

    # 4. Sheet cache for 4444 & kievopt + SKU overrides checks
    if SHEET_CACHE_JSON.exists():
        raw_cache = json.loads(SHEET_CACHE_JSON.read_text(encoding="utf-8"))
        cache_ids = (
            {str(k) for k in raw_cache}
            if isinstance(raw_cache, dict)
            else {str(x.get("eva_id") or x.get("id")) for x in raw_cache}
        )
        for r in cur_rows:
            if r.get("status") != "MAPPED":
                continue
            cid = (r.get("cat_id") or "").strip()
            sup = (r.get("supplier") or "").strip()
            if sup in ("4444", "kievopt") or cid.startswith(("4444", "kievopt_")):
                eid = (r.get("eva_id") or "").strip()
                if eid not in cache_ids:
                    errors.append(f"{sup} row {cid} eva_id={eid} missing from scratch/eva_sheet_cache.json")

    sku_overrides = eva_taxonomy.load_eva_sku_overrides(SKU_OVERRIDES_JSON)
    for oid, tgt in sku_overrides.items():
        if eva_taxonomy.is_frozen_supplier(prefix=oid.split("_")[0] if "_" in oid else ""):
            errors.append(f"Frozen offer {oid} present in docs/eva_sku_overrides.json")
        if tgt != "NO_EVA_CATEGORY" and (tgt not in open_eids or tgt == "106316"):
            errors.append(f"SKU override {oid} targets invalid eva_id={tgt!r}")

    # 5. XML verification against tree lock & open non-frozen 900* leaves
    if not args.xml.exists():
        errors.append(f"XML file not found: {args.xml}")
    else:
        anc_lock_by_id = {v["xml_id"]: v["name"] for v in lock_anc.values()}
        leaf_lock_by_id = {v["xml_id"]: v["name"] for v in lock_leaves.values()}
        non_frozen_offers = 0
        bad_non_frozen = []
        xml_lock_mismatches = []

        for _, elem in ET.iterparse(str(args.xml), events=("end",)):
            if elem.tag == "category":
                cid = (elem.attrib.get("id") or "").strip()
                cname = (elem.text or "").strip()
                if cid.startswith("910") and len(cid) == 9:
                    if anc_lock_by_id.get(cid) != cname:
                        xml_lock_mismatches.append(("910", cid, cname, anc_lock_by_id.get(cid)))
                elif cid.startswith("900") and len(cid) == 9:
                    if leaf_lock_by_id.get(cid) != cname:
                        xml_lock_mismatches.append(("900", cid, cname, leaf_lock_by_id.get(cid)))
                elem.clear()
            elif elem.tag == "offer":
                oid = (elem.attrib.get("id") or "").strip()
                cid = (elem.findtext("categoryId") or "").strip()
                if not eva_taxonomy.is_frozen_supplier(
                    prefix=oid.split("_")[0] if "_" in oid else ""
                ) and not cid.startswith(("1000", "1111", "2222", "2000")):
                    non_frozen_offers += 1
                    if cid not in leaf_lock_by_id or cid == "900106316":
                        bad_non_frozen.append((oid, cid))
                elem.clear()

        if xml_lock_mismatches:
            errors.append(f"XML category lock mismatches: {len(xml_lock_mismatches)} sample={xml_lock_mismatches[:5]}")
        if bad_non_frozen:
            errors.append(f"Non-frozen XML offers outside open 900* leaves: {len(bad_non_frozen)} sample={bad_non_frozen[:5]}")
        print(f"Verified XML offers non_frozen={non_frozen_offers}, virtual_dicts={len(vdicts)}, sku_overrides={len(sku_overrides)}")

    if errors:
        print("EVA DRIFT CHECK FAILED:")
        for e in errors:
            print("  FAIL:", e)
        return 1

    print("EVA DRIFT CHECK PASSED (0 errors).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
