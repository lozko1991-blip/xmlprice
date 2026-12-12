"""Strict EVA XML compliance & frozen-immutability gate (exits 1 on any violation)."""
from __future__ import annotations

import csv
import io
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
XML_PATH = ROOT / "Masterevanew.xml"
EVA_CATS_CSV = ROOT / "docs" / "eva_categories.csv"
MAPPING_CSV = ROOT / "docs" / "eva_category_mapping.csv"
FROZEN_PREFIXES = ("1000", "1111", "2222", "2000")
FROZEN_OFFER_PREFIXES = ("1000_", "1111_", "2222_", "2000_")

_MEN_ONLY_RE = re.compile(r"(?<!\w)(?:чоловіч\w*|мужск\w*|pour\s+homme|for\s+men)(?!\w)", re.IGNORECASE)
_WOMEN_ONLY_RE = re.compile(r"(?<!\w)(?:жіноч\w*|женск\w*|pour\s+femme|for\s+women)(?!\w)", re.IGNORECASE)
_CAT_ONLY_RE = re.compile(r"(?<!\w)(?:кіш\w+|котів|котик\w*|кошен\w*|кошек|кошк\w*)(?!\w)", re.IGNORECASE)
_DOG_ONLY_RE = re.compile(r"(?<!\w)(?:собак\w*|цуцен\w*|щенк\w*)(?!\w)", re.IGNORECASE)
_ELECTRIC_COOKWARE_RE = re.compile(
    r"(?<!\w)(?:електрочайник|чайник\s+електричн\w*|аерогриль\w*|аерофрит\w*|"
    r"кавомашин\w*|кофемашин\w*|електрогриль|прес-гриль|мультиварк\w*|вакууматор\w*)(?!\w)",
    re.IGNORECASE,
)


def main() -> int:
    errors: list[str] = []

    if not XML_PATH.exists():
        print(f"ERROR: {XML_PATH} does not exist")
        return 1

    # Load open EVA categories (104080 keeps first row 'Художня література'; other duplicates last-row-wins)
    preferred_first = frozenset({"104080"})
    eva_meta: dict[str, str] = {}
    with EVA_CATS_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            eid = (r.get("eva_id") or "").strip()
            ename = (r.get("eva_name") or "").strip()
            notes = (r.get("notes") or "").strip().lower()
            if not eid or not ename:
                continue
            if "відкриті наступними" in notes:
                continue
            if eid in preferred_first and eid in eva_meta:
                continue
            eva_meta[eid] = ename

    # 1. XML header & DOCTYPE
    with XML_PATH.open("rb") as f:
        head_bytes = f.read(350).decode("utf-8", errors="replace")
    if '<?xml version="1.0" encoding="UTF-8"?>' not in head_bytes:
        errors.append("Missing XML 1.0 UTF-8 declaration")
    if '<!DOCTYPE yml_catalog SYSTEM "shops.dtd">' not in head_bytes:
        errors.append("Missing shops.dtd DOCTYPE")

    tree = ET.parse(str(XML_PATH))
    shop = tree.getroot().find("shop")
    if shop is None:
        print("ERROR: Missing <shop> element")
        return 1

    cats_el = shop.find("categories")
    offers_el = shop.find("offers")
    if cats_el is None or offers_el is None:
        print("ERROR: Missing <categories> or <offers>")
        return 1

    cats: dict[str, tuple[str, str, str]] = {}
    for c in cats_el.findall("category"):
        cid = (c.get("id") or "").strip()
        pid = (c.get("parentId") or "").strip()
        eid = (c.get("eva_id") or "").strip()
        cname = (c.text or "").strip()
        if cid in cats:
            errors.append(f"Duplicate category id {cid}")
        cats[cid] = (pid, eid, cname)

    for cid, (pid, eid, cname) in cats.items():
        if pid and pid not in cats:
            errors.append(f"Dangling parentId: category {cid} -> parent {pid}")

    direct_counts: defaultdict[str, int] = defaultdict(int)
    frozen_offer_counts: Counter[str] = Counter()
    seen_offer_ids: set[str] = set()
    duplicate_offer_ids: list[str] = []
    non_frozen_offer_count = 0

    dangling_cat_refs = 0
    missing_pics = 0
    missing_names = 0
    bad_prices = 0
    non_frozen_bad_cat_ids = []
    semantic_violations = []
    false_positives = []

    parent_ids = {pid for pid, _, _ in cats.values() if pid}
    canonical_leaf_eva_ids: Counter[str] = Counter()

    for cid, (pid, eid, cname) in cats.items():
        if cid.startswith(FROZEN_PREFIXES):
            continue
        if re.fullmatch(r"900\d{6}", cid):
            expected_eid = cid[3:]
            if eid != expected_eid or expected_eid not in eva_meta:
                errors.append(f"Invalid canonical leaf {cid}: eva_id={eid}")
            elif cname != eva_meta[expected_eid]:
                errors.append(f"Canonical leaf {cid} name mismatch: '{cname}' != '{eva_meta[expected_eid]}'")
            if eid == "106316":
                errors.append("Unopened EVA ID 106316 present in XML")
            canonical_leaf_eva_ids[eid] += 1
        elif re.fullmatch(r"910\d{6}", cid):
            if eid:
                errors.append(f"Canonical ancestor {cid} must not have eva_id={eid}")
            if cid not in parent_ids:
                errors.append(f"Empty canonical ancestor {cid} ({cname}) has no children")
        else:
            errors.append(f"Unexpected non-frozen non-canonical category id={cid} ({cname})")

    dup_canon_eids = [eid for eid, cnt in canonical_leaf_eva_ids.items() if cnt > 1]
    if dup_canon_eids:
        errors.append(f"Duplicate canonical leaf eva_ids: {dup_canon_eids[:10]}")

    for o in offers_el.findall("offer"):
        oid = (o.get("id") or "").strip()
        if oid in seen_offer_ids:
            duplicate_offer_ids.append(oid)
        else:
            seen_offer_ids.add(oid)
        cid = (o.findtext("categoryId") or "").strip()
        direct_counts[cid] += 1
        if cid not in cats:
            dangling_cat_refs += 1
        if not o.findall("picture"):
            missing_pics += 1
        name = (o.findtext("name_ua") or o.findtext("name") or "").strip()
        if not name:
            missing_names += 1
        try:
            p = float(o.findtext("price", "0"))
            po = float(o.findtext("price_old", "0"))
            if p <= 0 or po <= p:
                bad_prices += 1
        except ValueError:
            bad_prices += 1

        is_frozen = oid.startswith(FROZEN_OFFER_PREFIXES)
        if is_frozen:
            frozen_offer_counts[oid.split("_", 1)[0]] += 1
            continue

        non_frozen_offer_count += 1
        if not re.fullmatch(r"900\d{6}", cid):
            non_frozen_bad_cat_ids.append((oid, cid, name))
            continue

        eid = cid[3:]
        nl = name.lower()

        # Check empty/semantic policy invariants for non-frozen offers
        if eid == "106303" and _MEN_ONLY_RE.search(name) and not _WOMEN_ONLY_RE.search(name):
            semantic_violations.append(("men_perfume_in_women", oid, eid, name))
        if eid == "106304" and _WOMEN_ONLY_RE.search(name) and not _MEN_ONLY_RE.search(name):
            semantic_violations.append(("women_perfume_in_men", oid, eid, name))
        if eid in ("104026", "106109", "106954", "106110", "122867", "104302", "120010"):
            if _CAT_ONLY_RE.search(name) and not _DOG_ONLY_RE.search(name):
                semantic_violations.append(("cat_item_in_dog_bucket", oid, eid, name))
        if eid in ("104012", "115403", "106955", "104019", "122866", "104303", "120011"):
            if _DOG_ONLY_RE.search(name) and not _CAT_ONLY_RE.search(name):
                semantic_violations.append(("dog_item_in_cat_bucket", oid, eid, name))
        if eid in ("101008", "101094", "114002") and _ELECTRIC_COOKWARE_RE.search(name):
            semantic_violations.append(("electric_appliance_in_cookware", oid, eid, name))

        # Historical false-positive regression checks
        if "для миш" in nl and eid == "101232":
            false_positives.append(("mousepad_in_playmat", oid, cid, name))
        if "повербанк" in nl and nl.startswith("повербанк") and eid == "116270":
            false_positives.append(("powerbank_in_lantern", oid, cid, name))
        if re.match(r"^ак+умулятор\b.*18650", nl) and eid == "116270":
            false_positives.append(("battery_in_lantern", oid, cid, name))
        if "тримач для фена" in nl and eid == "104115":
            false_positives.append(("holder_in_straightener", oid, cid, name))
        if "настільна гра" in nl and "funko" in nl and eid == "120707":
            false_positives.append(("boardgame_in_figurines", oid, cid, name))
        if "відпарювач для одягу" in nl and eid == "122456":
            false_positives.append(("steamer_in_cleaner", oid, cid, name))
        if "мольберт" in nl and eid == "121898":
            false_positives.append(("easel_in_board", oid, cid, name))
        if any(w in nl for w in ("сендвичниц", "сендвічмейкер", "сендвичмейкер", "мультимейкер")) and eid == "122405":
            false_positives.append(("multimaker_in_crepe", oid, cid, name))
        if "камін-обігрівач" in nl and eid == "121271":
            false_positives.append(("heater_in_dryer", oid, cid, name))
        if "футболк" in nl and eid == "105923":
            false_positives.append(("tshirt_in_drawing", oid, cid, name))
        if "батут" in nl and eid == "121883":
            false_positives.append(("trampoline_in_inflatables", oid, cid, name))
        if "прикраса декоративна" in nl and eid == "102260":
            false_positives.append(("decor_in_makeup_organizers", oid, cid, name))
        if eid == "107703" and any(w in nl for w in ("багажник", "ваги для багажу", "термосумк", "комплект валіз", "валіза")):
            false_positives.append(("non_travel_bag_in_107703", oid, cid, name))
        if eid == "106052" and any(w in nl for w in ("лежак", "видалення шерсті")):
            false_positives.append(("misbucket_in_106052", oid, cid, name))
        if eid == "112110" and "підставка для прикрас" in nl:
            false_positives.append(("jewelry_stand_in_figurines", oid, cid, name))
        if eid == "121900" and "футболк" in nl and not any(w in nl for w in ("розмальов", "для розпису")):
            false_positives.append(("tshirt_in_playcenter", oid, cid, name))
        if eid == "122804" and "батут" in nl:
            false_positives.append(("trampoline_in_roleplay", oid, cid, name))
        if eid == "122267" and any(w in nl for w in ("шуруповерт", "гайковерт")):
            false_positives.append(("powertool_in_vacuum", oid, cid, name))
        if eid == "122875" and ("кантер" in nl or "hp-4-4" in nl or "для електрич" in nl):
            false_positives.append(("non_electric_or_scale_in_122875", oid, cid, name))
        if eid == "121553" and ('"сендвіч" дном' in nl or "сендвіч дном" in nl):
            false_positives.append(("sandwich_bottom_pan_in_121553", oid, cid, name))
        if eid == "116273" and any(w in nl for w in ("надувний матрац", "матрац надувний", "боксерська груша", "надувний човен")):
            false_positives.append(("non_massager_in_116273", oid, cid, name))
        if eid == "119658" and re.match(r"^кабель\s+usb\s+dc\b", nl):
            false_positives.append(("cable_in_powerbank", oid, cid, name))
        if eid == "100173" and any(w in nl for w in ("oled", "lcd", "tft", "екран", "об'єктив", "cleaning kit")):
            false_positives.append(("screen_cleaner_in_100173", oid, cid, name))
        if eid == "105855" and any(w in nl for w in ("шланг для полив", "садовий шланг", "xhose", "x hose")):
            false_positives.append(("garden_hose_in_105855", oid, cid, name))
        if eid == "112110" and any(w in nl for w in ("автомат калашникова", "набір магнітів")):
            false_positives.append(("weapon_or_magnet_in_112110", oid, cid, name))
        if eid == "116261" and any(w in nl for w in ("відеоспостережен", "ip-камера", "ip камера", "wifi камера")) and "радіонян" not in nl:
            false_positives.append(("cctv_in_116261", oid, cid, name))
        if eid == "120712" and any(w in nl for w in ("настільна лампа", "гірлянда", "дверний дзвінок", "скарбничка", "ваги електронні", "щітка для видалення шерсті")):
            false_positives.append(("powered_device_in_120712", oid, cid, name))
        if eid == "115814" and any(w in nl for w in ("велотренажер", "віброплатформ")):
            false_positives.append(("fitness_machine_in_115814", oid, cid, name))
        if eid in ("100946", "100935") and "кухонна мийка" in nl:
            false_positives.append(("kitchen_sink_in_glassware", oid, cid, name))
        if eid == "119658" and ("tws" in nl or "bluetooth" in nl) and any(w in nl for w in ("навушники", "наушники", "гарнітура")):
            false_positives.append(("tws_earbuds_in_119658", oid, cid, name))
        if eid == "108205" and any(w in nl for w in ("морських свин", "для щурів", "для гризунів")) and "собак" not in nl:
            false_positives.append(("rodent_harness_in_108205", oid, cid, name))

    # Every canonical 900* leaf must have >= 1 direct offer; every 910* ancestor must have 0 direct offers
    for cid in cats:
        if re.fullmatch(r"900\d{6}", cid) and direct_counts.get(cid, 0) < 1:
            errors.append(f"Canonical leaf {cid} has 0 direct offers")
        if re.fullmatch(r"910\d{6}", cid) and direct_counts.get(cid, 0) > 0:
            errors.append(f"Canonical ancestor {cid} has {direct_counts[cid]} direct offers")

    for sup in ("1000", "1111", "2222", "2000"):
        if frozen_offer_counts.get(sup, 0) == 0:
            errors.append(f"Frozen supplier {sup} has 0 offers in XML")

    if dangling_cat_refs:
        errors.append(f"Offers with dangling categoryId: {dangling_cat_refs}")
    if missing_pics:
        errors.append(f"Offers without pictures: {missing_pics}")
    if missing_names:
        errors.append(f"Offers without name_ua: {missing_names}")
    if bad_prices:
        errors.append(f"Offers with invalid price/price_old: {bad_prices}")
    if non_frozen_bad_cat_ids:
        errors.append(f"Non-frozen offers not in 900* canonical leaf: {len(non_frozen_bad_cat_ids)} sample={non_frozen_bad_cat_ids[:5]}")
    if duplicate_offer_ids:
        errors.append(f"Duplicate <offer id> entries in XML: {len(duplicate_offer_ids)} sample={duplicate_offer_ids[:10]}")
    if semantic_violations:
        errors.append(f"Semantic policy violations: {len(semantic_violations)} sample={semantic_violations[:10]}")
    if false_positives:
        errors.append(f"False-positive regressions: {len(false_positives)} sample={false_positives[:10]}")

    # 3. Frozen CSV immutability against git HEAD (1000, 1111, 2222, 2000/yavshoke)
    frozen_csv_match = None
    if (ROOT / ".git").exists():
        head_bytes = subprocess.check_output(
            ["git", "show", "HEAD:docs/eva_category_mapping.csv"], cwd=ROOT
        )
        head_rows = list(csv.DictReader(io.StringIO(head_bytes.decode("utf-8-sig"))))
        with MAPPING_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            cur_rows = list(csv.DictReader(f))

        def get_frozen(rows):
            return [r for r in rows if r["cat_id"].startswith(FROZEN_PREFIXES) or r["supplier"] == "yavshoke"]

        hf = get_frozen(head_rows)
        cf = get_frozen(cur_rows)
        frozen_csv_match = (hf == cf and len(cf) == 1398)
        if not frozen_csv_match:
            errors.append(f"Frozen CSV mismatch vs HEAD: head={len(hf)} cur={len(cf)}")

    canon_leaves_cnt = sum(1 for c in cats if re.fullmatch(r"900\d{6}", c))
    canon_anc_cnt = sum(1 for c in cats if re.fullmatch(r"910\d{6}", c))
    frozen_cats_cnt = sum(1 for c in cats if c.startswith(FROZEN_PREFIXES))
    print(
        f"XML Categories={len(cats)} (canonical_leaves={canon_leaves_cnt}, "
        f"canonical_ancestors={canon_anc_cnt}, frozen={frozen_cats_cnt})"
    )
    print(
        f"Offers non_frozen={non_frozen_offer_count} | frozen={dict(frozen_offer_counts)}"
    )
    print(
        f"Checks: dangling_refs={dangling_cat_refs}, missing_pics={missing_pics}, "
        f"bad_prices={bad_prices}, duplicate_offer_ids={len(duplicate_offer_ids)}, "
        f"semantic_violations={len(semantic_violations)}, "
        f"false_positives={len(false_positives)}, frozen_csv_head_match={frozen_csv_match}"
    )

    if errors:
        print("\nCOMPLIANCE GATE FAILED:")
        for e in errors:
            print("  FAIL:", e)
        return 1

    print("\nCOMPLIANCE GATE PASSED (0 errors).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
