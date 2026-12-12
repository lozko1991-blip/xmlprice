"""Canonical EVA taxonomy, semantic offer-level policy, and non-frozen XML canonicalization.

Python 3.10+ stdlib only (plus optional lxml/xml etree module passed by caller).
"""
from __future__ import annotations

import csv
import hashlib
import json
import re
from pathlib import Path
from typing import Any

FROZEN_EVA_PREFIXES = ("1000", "1111", "2222", "2000")
FROZEN_EVA_DOMAINS = frozenset(
    {
        "dropt.in.ua",
        "www.shkatulka.in.ua",
        "shkatulka.in.ua",
        "opt-drop.com",
        "crm.yavshoke.ua",
        "yavshoke.ua",
    }
)

DEFAULT_TAXONOMY_CSV = Path(__file__).resolve().parent / "docs" / "eva_categories.csv"
DEFAULT_SKU_OVERRIDES_JSON = Path(__file__).resolve().parent / "docs" / "eva_sku_overrides.json"
DEFAULT_TREE_LOCK_JSON = Path(__file__).resolve().parent / "docs" / "eva_tree_lock.json"

# Gender & age patterns (checked on combined title + normalized params + orig category)
_FEMALE_RE = re.compile(
    r"(?<!\w)(?:жіноч\w*|женск\w*|для\s+жінок|для\s+женщин|дівчат\w*|девоч\w*|"
    r"woman|women|wmn|lady|ladies|femme|pour\s+femme|for\s+women|girl\w*)(?!\w)",
    re.IGNORECASE,
)
_MALE_RE = re.compile(
    r"(?<!\w)(?:чоловіч\w*|мужск\w*|мужч\w*|для\s+чоловік\w*|для\s+мужчин\w*|"
    r"хлопч\w*|мальч\w*|homme|pour\s+homme|for\s+men|mens|men's)(?!\w)",
    re.IGNORECASE,
)
_CHILD_RE = re.compile(
    r"(?<!\w)(?:дитяч\w*|детск\w*|малюк\w*|малыш\w*|немовл\w*|младен\w*|"
    r"хлопч\w*|мальч\w*|дівчат\w*|девоч\w*|підліт\w*|подрост\w*)(?!\w)",
    re.IGNORECASE,
)
_GIRL_RE = re.compile(
    r"(?<!\w)(?:дівчат\w*|девоч\w*|для\s+дівчин\w*|для\s+девоч\w*)(?!\w)",
    re.IGNORECASE,
)
_BOY_RE = re.compile(
    r"(?<!\w)(?:хлопч\w*|мальч\w*|для\s+хлопч\w*|для\s+мальч\w*)(?!\w)",
    re.IGNORECASE,
)

# Pet species patterns
_CAT_RE = re.compile(
    r"(?<!\w)(?:кіш\w+|котів|котам|кота(?!лог)|котик\w*|кошен\w*|котяч\w*|"
    r"кошек|кошк\w*|кошач\w*|для\s+кота|для\s+кішок)(?!\w)",
    re.IGNORECASE,
)
_DOG_RE = re.compile(
    r"(?<!\w)(?:собак\w*|пес|пса|цуцен\w*|щенк\w*|щенят\w*|собач\w*|"
    r"для\s+собак\w*|для\s+пса)(?!\w)",
    re.IGNORECASE,
)

_COSMETIC_ORG_RE = re.compile(
    r"(?<!\w)(?:космет\w*|макіяж\w*|макияж\w*|помад\w*|пензл\w*|кист\w*|б'юті|бьюти)(?!\w)|"
    r"(?:органайзер\w*|підставк\w*|скриньк\w*|шкатулк\w*).{0,25}(?:прикрас\w*|біжутер\w*|бижутер\w*)",
    re.IGNORECASE,
)
_COSMETIC_BAG_RE = re.compile(
    r"(?<!\w)(?:косметичк\w*|б'юті-кейс\w*|бьюти-кейс\w*|сумочк\w*\s+для\s+космет\w*)(?!\w)",
    re.IGNORECASE,
)
_TRAVEL_BAG_EXPLICIT_RE = re.compile(
    r"(?<!\w)(?:дорожн\w*\s+сумк\w*|сумк\w*\s+дорожн\w*)(?!\w)",
    re.IGNORECASE,
)
_TRAVEL_EXCLUDE_ORG_RE = re.compile(
    r"(?<!\w)(?:органайзер\w*|багажник\w*|ваги|термосумк\w*)(?!\w)",
    re.IGNORECASE,
)
_TOY_PLAYSET_RE = re.compile(
    r"(?<!\w)(?:іграшк\w*|игрушк\w*|ігров\w*|игров\w*|сюжетн\w*|дитяч\w*|детск\w*|"
    r"лікар\w*|доктор\w*|перукар\w*|парикмахер\w*|інструмент\w*\s+дитяч\w*|трюмо)(?!\w)",
    re.IGNORECASE,
)
_ART_KIT_RE = re.compile(
    r"(?<!\w)(?:творч\w*|малюван\w*|рисован\w*|фломастер\w*|олівц\w*|карандаш\w*|"
    r"мозаїк\w*|мозаик\w*)(?!\w)",
    re.IGNORECASE,
)
_RC_TOY_RE = re.compile(
    r"(?<!\w)(?:радіокеров\w*|радиоуправ\w*|на\s+радіокеруванні|на\s+пульті|"
    r"р/у|р/к|rc)(?!\w)",
    re.IGNORECASE,
)

# Kitchen appliance detection inside cookware/tableware buckets
_ELECTRIC_HINT_RE = re.compile(
    r"(?<!\w)(?:електрич\w*|електро\w*|электрич\w*|электро\w*|220\s*[вv]|"
    r"аерогриль\w*|аерофрит\w*|аэрогриль\w*|кавомашин\w*|кофемашин\w*|"
    r"кавовар\w*|кофевар\w*|кавомолк\w*|кофемолк\w*|блендер\w*|міксер\w*|миксер\w*|"
    r"мультиварк\w*|вафельниц\w*|сендвічниц\w*|сендвічмейкер\w*|сендвичниц\w*|сендвичмейкер\w*|"
    r"бутербродниц\w*|мультипекар\w*|млинниц\w*|"
    r"тостер\w*|вакууматор\w*|мікрохвильов\w*|фритюрниц\w*|прес-гриль\w*)(?!\w)|"
    r"(?<![\w-])\d{3,4}\s*(?:вт|ват\w*)(?!\w)|(?<![\w-])\d{3,4}\s+w(?!\w)",
    re.IGNORECASE,
)

_STOVE_COMPAT_RE = re.compile(
    r"для\s+(?:всіх\s+видів\s+|газов\w*\s+(?:та|і)\s+|індукційн\w*\s+(?:та|і)\s+)?"
    r"електрич\w*(?:\s+(?:та|і)\s+газов\w*)?(?:\s+плит\w*)?|"
    r"каструл\w*[-\s]+фритюрниц\w*|"
    r"сковород\w*[-\s]+фритюрниц\w*|"
    r"сітк\w*\s+для\s+фритюр\w*(?:\s*\([^)]*\))?|"
    r"(?:в|для)\s+мікрохвильов\w*(?:\s+(?:піч\w*|печ\w*))?",
    re.IGNORECASE,
)


def _strip_stove_compat(text: str) -> str:
    return _STOVE_COMPAT_RE.sub(" ", text or "")


def is_frozen_supplier(prefix: str = "", domain: str = "") -> bool:
    """Return True if a supplier prefix or domain belongs to the frozen set."""
    p = (prefix or "").strip()
    d = (domain or "").strip().lower()
    if p and p.startswith(FROZEN_EVA_PREFIXES):
        return True
    if d and d in FROZEN_EVA_DOMAINS:
        return True
    return False


def _alloc_ancestor_id(path_key: str, used_ids: set[str]) -> str:
    """Deterministically allocate a 910XXXXXX ancestor XML id without collisions."""
    digest = hashlib.md5(path_key.encode("utf-8")).hexdigest()
    num = int(digest[:8], 16) % 900000 + 100000
    for _ in range(100000):
        cand = f"910{num:06d}"
        if cand not in used_ids:
            used_ids.add(cand)
            return cand
        num = (num - 100000 + 1) % 900000 + 100000
    raise RuntimeError(f"Exhausted ancestor XML IDs for {path_key}")


_PREFERRED_FIRST_ROW_EVA_IDS = frozenset({"104080"})


def load_eva_taxonomy(
    csv_path: str | Path | None = None,
    lock_path: str | Path | bool | None = None,
) -> dict[str, Any]:
    """Load deduplicated open EVA categories and deterministic 900*/910* tree."""
    path = Path(csv_path) if csv_path is not None else DEFAULT_TAXONOMY_CSV
    open_rows: dict[str, dict[str, str]] = {}

    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            eva_id = (row.get("eva_id") or "").strip()
            eva_name = (row.get("eva_name") or "").strip()
            notes = (row.get("notes") or "").strip().lower()
            if not eva_id or not eva_name:
                continue
            if "відкриті наступними" in notes:
                continue
            if eva_id in _PREFERRED_FIRST_ROW_EVA_IDS and eva_id in open_rows:
                continue
            # Match masterevaxml.load_eva_categories_meta: last row wins for remaining duplicate eva_ids
            open_rows[eva_id] = row

    locked_ancestors: dict[str, str] = {}
    used_anc_ids: set[str] = set()
    if lock_path is not False:
        lp = Path(lock_path) if isinstance(lock_path, (str, Path)) else DEFAULT_TREE_LOCK_JSON
        if lp.exists():
            with lp.open("r", encoding="utf-8-sig") as lf:
                lock_data = json.load(lf)
            raw_anc = lock_data.get("ancestors") if isinstance(lock_data, dict) else None
            if isinstance(raw_anc, dict):
                for seg_path, info in raw_anc.items():
                    if isinstance(info, dict):
                        xid = str(info.get("xml_id") or "").strip()
                        if xid:
                            locked_ancestors[str(seg_path)] = xid
                            used_anc_ids.add(xid)

    leaves: dict[str, dict[str, str]] = {}
    ancestors: dict[str, dict[str, str | None]] = {}
    path_to_xml_id: dict[str, str] = {}
    xml_to_eva: dict[str, str] = {}

    for eva_id in sorted(open_rows.keys()):
        row = open_rows[eva_id]
        eva_name = (row.get("eva_name") or "").strip()
        eva_path = (row.get("eva_path") or "").strip()

        segments = [s.strip() for s in eva_path.split("/") if s.strip()] if eva_path else []
        parent_xml_id: str | None = None
        acc_segments: list[str] = []
        for seg in segments:
            acc_segments.append(seg)
            seg_path = " / ".join(acc_segments)
            if seg_path not in path_to_xml_id:
                anc_xml_id = locked_ancestors.get(seg_path) or _alloc_ancestor_id(seg_path, used_anc_ids)
                path_to_xml_id[seg_path] = anc_xml_id
                ancestors[anc_xml_id] = {
                    "xml_id": anc_xml_id,
                    "name": seg,
                    "parent_xml_id": parent_xml_id,
                    "path": seg_path,
                }
            parent_xml_id = path_to_xml_id[seg_path]

        leaf_xml_id = f"900{eva_id}"
        leaves[eva_id] = {
            "eva_id": eva_id,
            "xml_id": leaf_xml_id,
            "name": eva_name,
            "path": eva_path,
            "parent_xml_id": parent_xml_id,
            "tariff_base": (row.get("tariff_base") or "").strip(),
            "tariff_promo": (row.get("tariff_promo") or "").strip(),
        }
        xml_to_eva[leaf_xml_id] = eva_id

    return {
        "leaves": leaves,
        "ancestors": ancestors,
        "xml_to_eva": xml_to_eva,
    }


def load_eva_sku_overrides(json_path: str | Path | None = None) -> dict[str, str]:
    """Load exact per-SKU EVA overrides keyed by final offer id."""
    path = Path(json_path) if json_path is not None else DEFAULT_SKU_OVERRIDES_JSON
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8-sig") as f:
        raw = json.load(f)
    if isinstance(raw, dict) and isinstance(raw.get("offers"), dict):
        data = raw["offers"]
    elif isinstance(raw, dict):
        data = raw
    else:
        return {}
    out: dict[str, str] = {}
    for k, v in data.items():
        if str(k).startswith("_"):
            continue
        val = str(v).strip()
        if val:
            out[str(k).strip()] = val
    return out


_STRUCTURED_PARAM_NAME_RE = re.compile(
    r"(?:стать|пол|для\s+кого|призначення|вік|вікова|категорія|тварин|вид\s+тварини|цільова)",
    re.IGNORECASE,
)


def _extract_structured_params(params: list[tuple[str, str]] | None) -> str:
    """Keep only demographic/target-audience/species <param> entries."""
    if not params:
        return ""
    parts = []
    for k, v in params:
        ks = str(k or "").strip()
        vs = str(v or "").strip()
        if ks and vs and _STRUCTURED_PARAM_NAME_RE.search(ks):
            parts.append(f"{ks} {vs}")
    return " ".join(parts)


def _detect_gender(text: str) -> str:
    """Return 'child_girl', 'child_boy', 'child', 'female', 'male', or ''."""
    if not text:
        return ""
    if _GIRL_RE.search(text):
        return "child_girl"
    if _BOY_RE.search(text):
        return "child_boy"
    has_child = bool(_CHILD_RE.search(text))
    has_f = bool(_FEMALE_RE.search(text))
    has_m = bool(_MALE_RE.search(text))
    if has_child and not (has_f or has_m):
        return "child"
    if has_f and not has_m:
        return "female"
    if has_m and not has_f:
        return "male"
    # If both female and male appear (unisex/ambiguous), do not guess
    return ""


def _detect_pet_species(text: str) -> str:
    """Return 'cat', 'dog', or '' without forcing ambiguous multi-species strings."""
    has_cat = bool(_CAT_RE.search(text))
    has_dog = bool(_DOG_RE.search(text))
    if has_cat and not has_dog:
        return "cat"
    if has_dog and not has_cat:
        return "dog"
    return ""


def _route_electric_cookware(text: str) -> str:
    if re.search(r"(?:аерогриль|аэрогриль|аерофрит)", text, re.IGNORECASE):
        return "110861"
    if re.search(r"кавомашин|кофемашин", text, re.IGNORECASE):
        return "122003"
    if re.search(r"(?:кавовар|кофевар|турк\w*\s+електр)", text, re.IGNORECASE):
        return "121557"
    if re.search(r"кавомолк|кофемолк", text, re.IGNORECASE):
        return "104068"
    if re.search(r"блендер", text, re.IGNORECASE):
        return "121456"
    if re.search(r"міксер|миксер", text, re.IGNORECASE):
        return "122806"
    if re.search(r"мультиварк", text, re.IGNORECASE):
        return "121555"
    if re.search(r"(?:вафельниц|сендвічниц|сендвічмейкер|сендвичниц|сендвичмейкер|бутербродниц|мультипекар|горішниц)", text, re.IGNORECASE):
        return "121553"
    if re.search(r"(?:прес-гриль|електрогриль|гриль\s+електр)", text, re.IGNORECASE):
        return "121552"
    if re.search(r"млинниц", text, re.IGNORECASE):
        return "122405"
    if re.search(r"тостер", text, re.IGNORECASE):
        return "122857"
    if re.search(r"фритюрниц", text, re.IGNORECASE):
        return "122868"
    if re.search(r"вакууматор", text, re.IGNORECASE):
        return "121459"
    if re.search(r"мікрохвильов|микроволнов", text, re.IGNORECASE):
        return "122803"
    if re.search(r"м'ясоруб|мясоруб", text, re.IGNORECASE):
        return "122805"
    if re.search(r"соковижим|соковыжим", text, re.IGNORECASE):
        return "122863"
    if re.search(r"(?:електрочайник|чайник\s+електр)", text, re.IGNORECASE):
        return "121458"
    if re.search(r"(?:кухонн\w*\s+ваг|весы\s+кухон)", text, re.IGNORECASE):
        return "122875"
    return "122875"


def apply_eva_semantic_policy(
    eva_id: str,
    name_ua: str,
    vendor: str = "",
    desc: str = "",
    params: list[tuple[str, str]] | None = None,
    orig_cat_name: str = "",
) -> str:
    """Refine a valid non-frozen EVA leaf id using strict-cascade product metadata."""
    eid = (eva_id or "").strip()
    if not eid or eid == "NO_EVA_CATEGORY":
        return ""

    title = (name_ua or "").strip()
    structured_params = _extract_structured_params(params)
    desc_clean = re.sub(r"\s+", " ", (desc or "")).strip()[:600]

    def _gender_cascade() -> str:
        return (
            _detect_gender(title)
            or _detect_gender(structured_params)
            or _detect_gender(desc_clean)
        )

    def _pet_cascade() -> str:
        return (
            _detect_pet_species(title)
            or _detect_pet_species(structured_params)
            or _detect_pet_species(desc_clean)
        )

    # 1. Perfume gender/age split
    if eid in ("106303", "106304", "106305"):
        g = _gender_cascade()
        if g in ("child", "child_girl", "child_boy"):
            return "106305"
        if g == "male":
            return "106304"
        if g == "female":
            return "106303"
        return eid

    # 2. Adult footwear gender pairs
    if eid in ("104003", "104002"):
        g = _gender_cascade()
        return "104002" if g == "male" else ("104003" if g == "female" else eid)
    if eid in ("106011", "106010"):
        g = _gender_cascade()
        return "106010" if g == "male" else ("106011" if g == "female" else eid)

    # 3. Pajamas & bathrobes (kids first, then adult gender)
    if eid in ("100289", "116804", "100360", "100365"):
        g = _gender_cascade()
        if g == "child_girl":
            return "100360"
        if g == "child_boy":
            return "100365"
        if g == "male":
            return "116804"
        if g == "female":
            return "100289"
        return eid
    if eid in ("100284", "112207", "112209", "112210"):
        g = _gender_cascade()
        if g == "child_girl":
            return "112209"
        if g == "child_boy":
            return "112210"
        if g == "male":
            return "112207"
        if g == "female":
            return "100284"
        return eid

    # 4. Thermal underwear, socks, underwear
    if eid in ("119361", "119362"):
        g = _gender_cascade()
        return "119362" if g == "male" else ("119361" if g == "female" else eid)
    if eid in ("100290", "100349"):
        g = _gender_cascade()
        return "100349" if g == "male" else ("100290" if g == "female" else eid)
    if eid in ("100293", "122945"):
        g = _gender_cascade()
        return "122945" if g == "male" else ("100293" if g == "female" else eid)

    # 5. Kids gendered pairs
    if eid in ("118512", "118513"):
        g = _gender_cascade()
        return "118513" if g == "child_boy" else ("118512" if g == "child_girl" else eid)
    if eid in ("118506", "118505"):
        g = _gender_cascade()
        return "118505" if g == "child_boy" else ("118506" if g == "child_girl" else eid)

    # 6. Pet species & sub-function split (collars/scratching-posts/feeders/carriers/beds/grooming/toys/shampoo/clothes)
    pet_pairs = {
        "122867": ("122867", "122866"),
        "122866": ("122867", "122866"),
        "106110": ("106110", "104019"),
        "104019": ("106110", "104019"),
        "104026": ("104026", "104012"),
        "104012": ("104026", "104012"),
        "106954": ("106954", "106955"),
        "106955": ("106954", "106955"),
        "106109": ("106109", "115403"),
        "115403": ("106109", "115403"),
        "104302": ("104302", "104303"),
        "104303": ("104302", "104303"),
        "120010": ("120010", "120011"),
        "120011": ("120010", "120011"),
    }
    if eid == "106052":
        species = _pet_cascade()
        if re.search(r"кігтеточ|когтеточ|дряпк|ігровий\s+комплекс", title, re.IGNORECASE):
            return "106057"
        if re.search(r"годівниц|кормушк|поїлк|поилк|миск|фонтан", title, re.IGNORECASE):
            return "122866" if species == "cat" else "122867"
        if re.search(r"переноск|рюкзак\s+для\s+(?:кіт|кот|собак)", title, re.IGNORECASE):
            return "115403" if species == "cat" else "106109"
        if re.search(r"лежанк|лежак|будиноч|домик", title, re.IGNORECASE):
            return "106955" if species == "cat" else "106954"
        if re.search(
            r"щітк\w*.*шерст|видалення\s+шерст|фурмінатор|пуходерк", title, re.IGNORECASE
        ):
            return "104019" if species == "cat" else "106110"
        if re.search(r"іграшк|игрушк|м'ячик|дражнил", title, re.IGNORECASE):
            return "104012" if species == "cat" else "104026"
        return eid
    if eid in pet_pairs:
        dog_id, cat_id = pet_pairs[eid]
        species = _pet_cascade()
        if species == "cat":
            return cat_id
        if species == "dog":
            return dog_id
        return eid

    # 7. RC toys split out of plain toy cars (title only)
    if eid == "120703" and _RC_TOY_RE.search(title):
        return "105752"

    # 8. Organizers, cosmetic cases, travel bags, thermobags, and kids playset suitcases (title only)
    if eid == "122918":
        if _COSMETIC_BAG_RE.search(title):
            return "101257"
        return eid
    if eid in ("102260", "104056", "107703", "101257"):
        if _TOY_PLAYSET_RE.search(title) and re.search(
            r"валіз|чемодан|рюкзак|набір|набор|саквояж", title, re.IGNORECASE
        ):
            if _ART_KIT_RE.search(title):
                return "105309"
            return "122804"
        if eid == "107703" and re.search(r"термосумк", title, re.IGNORECASE):
            return "122467"
        if _COSMETIC_BAG_RE.search(title):
            return "101257"
        if _COSMETIC_ORG_RE.search(title) and eid in ("104056", "107703"):
            return "102260"
        if (
            eid == "104056"
            and _TRAVEL_BAG_EXPLICIT_RE.search(title)
            and not _TRAVEL_EXCLUDE_ORG_RE.search(title)
        ):
            return "107703"
        return eid

    # 8b. Kids/school backpacks trapped in adult 122020 -> 106607 (Дитячі рюкзаки)
    if eid == "122020":
        g = _gender_cascade()
        if g in ("child", "child_girl", "child_boy") or re.search(
            r"(?<!\w)(?:шкільн\w*|школьн\w*)(?!\w)", title, re.IGNORECASE
        ):
            return "106607"

    # 9. Electric kitchen appliances trapped inside non-electric cookware categories (title only)
    if eid in ("101008", "101094", "114002", "101013", "100933", "113857"):
        cleaned_title = _strip_stove_compat(title)
        if _ELECTRIC_HINT_RE.search(cleaned_title):
            return _route_electric_cookware(cleaned_title)

    return eid


def canonicalize_non_frozen_eva_feed(
    valid_offers: list[Any],
    final_categories: dict[str, Any],
    eva_mapping: dict[str, dict[str, Any]],
    taxonomy: dict[str, Any],
    offer_meta: dict[str, dict[str, Any]],
    category_id_map: dict[str, str],
    sku_overrides: dict[str, str],
    et_module: Any,
    trace_path: str | Path | None = None,
) -> dict[str, int]:
    """Rewrite non-frozen offers to 900<eva_id> + 910XXXXXX tree and quarantine non-EVA offers."""
    leaves = taxonomy["leaves"]
    ancestors = taxonomy["ancestors"]

    kept_offers = []
    used_leaf_xml_ids: set[str] = set()
    kept_non_frozen = 0
    quarantined_non_frozen = 0
    frozen_offers = 0
    policy_rerouted = 0
    sku_overridden = 0

    trace_fh = None
    if trace_path:
        tp = Path(trace_path)
        tp.parent.mkdir(parents=True, exist_ok=True)
        trace_fh = tp.open("w", encoding="utf-8")

    def _emit_trace(
        oid: str,
        meta: dict[str, Any],
        domain: str,
        cid: str,
        csv_status: str,
        csv_eva_id: str,
        policy_eva_id: str,
        sku_ov: str,
        final_xml_cid: str,
        quarantine_reason: str,
    ) -> None:
        if trace_fh is None:
            return
        prefix = meta.get("prefix", "")
        sup = prefix or (
            "5555"
            if "royaltoys" in (domain or "").lower()
            else ("kievopt" if "kievopt" in (domain or "").lower() else (domain or ""))
        )
        raw_params = meta.get("params") or []
        compact_params = [[str(k)[:50], str(v)[:80]] for k, v in raw_params[:15] if k]
        rec = {
            "offer_id": oid,
            "supplier": sup,
            "domain": domain,
            "orig_cat_id": meta.get("orig_cat_id", ""),
            "orig_cat_name": meta.get("orig_cat_name", ""),
            "layer1_cid": meta.get("layer1_cid", ""),
            "layer3_cid": meta.get("layer3_cid", cid),
            "saved_fallback": bool(meta.get("saved_fallback", False)),
            "csv_status": csv_status,
            "csv_eva_id": csv_eva_id,
            "policy_eva_id": policy_eva_id,
            "sku_override": sku_ov,
            "final_xml_cid": final_xml_cid,
            "quarantine_reason": quarantine_reason,
            "name_ua": meta.get("name_ua", ""),
            "vendor": meta.get("vendor", ""),
            "params": compact_params,
        }
        trace_fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    try:
        for offer in valid_offers:
            oid = (offer.get("id") or "").strip()
            cat_el = offer.find("categoryId")
            cid = (cat_el.text or "").strip() if cat_el is not None and cat_el.text else ""
            meta = offer_meta.get(oid, {})
            prefix = meta.get("prefix", "")
            domain = meta.get("domain") or category_id_map.get(cid, "")

            if is_frozen_supplier(prefix, domain) or cid.startswith(FROZEN_EVA_PREFIXES):
                kept_offers.append(offer)
                frozen_offers += 1
                continue

            # Non-frozen offer: enforce valid MAPPED EVA leaf or quarantine
            info = eva_mapping.get(cid)
            csv_status = (info.get("status") or "") if info else ""
            csv_eva_id = (info.get("eva_id") or "").strip() if info else ""
            override_val = sku_overrides.get(oid, "")

            if override_val == "NO_EVA_CATEGORY":
                quarantined_non_frozen += 1
                _emit_trace(
                    oid, meta, domain, cid, csv_status, csv_eva_id, "", override_val, "", "sku_override_no_eva"
                )
                continue

            policy_eva_id = ""
            if override_val and override_val in leaves:
                target_eva_id = override_val
                sku_overridden += 1
            else:
                if not info or csv_status != "MAPPED":
                    quarantined_non_frozen += 1
                    _emit_trace(
                        oid, meta, domain, cid, csv_status, csv_eva_id, "", override_val, "", "csv_not_mapped"
                    )
                    continue
                raw_eva_id = csv_eva_id
                if raw_eva_id not in leaves:
                    quarantined_non_frozen += 1
                    _emit_trace(
                        oid, meta, domain, cid, csv_status, csv_eva_id, "", override_val, "", "invalid_leaf"
                    )
                    continue
                refined = apply_eva_semantic_policy(
                    raw_eva_id,
                    name_ua=meta.get("name_ua", ""),
                    vendor=meta.get("vendor", ""),
                    desc=meta.get("desc", ""),
                    params=meta.get("params"),
                    orig_cat_name=meta.get("orig_cat_name", ""),
                )
                policy_eva_id = refined
                if refined not in leaves:
                    quarantined_non_frozen += 1
                    _emit_trace(
                        oid, meta, domain, cid, csv_status, csv_eva_id, policy_eva_id, override_val, "", "policy_quarantined"
                    )
                    continue
                if refined != raw_eva_id:
                    policy_rerouted += 1
                target_eva_id = refined

            leaf = leaves[target_eva_id]
            leaf_xml_id = leaf["xml_id"]
            if cat_el is None:
                cat_el = et_module.SubElement(offer, "categoryId")
            cat_el.text = leaf_xml_id

            used_leaf_xml_ids.add(leaf_xml_id)
            kept_offers.append(offer)
            kept_non_frozen += 1
            _emit_trace(
                oid, meta, domain, cid, csv_status, csv_eva_id, policy_eva_id, override_val, leaf_xml_id, ""
            )
    finally:
        if trace_fh is not None:
            trace_fh.close()

    # Preserve ONLY frozen categories untouched; replace non-frozen categories with canonical EVA tree
    new_categories: dict[str, Any] = {}
    for cid, cat_el in final_categories.items():
        domain = category_id_map.get(cid, "")
        if cid.startswith(FROZEN_EVA_PREFIXES) or is_frozen_supplier(domain=domain):
            new_categories[cid] = cat_el

    needed_ancestors: list[str] = []
    seen_anc: set[str] = set()
    for leaf_xml_id in sorted(used_leaf_xml_ids):
        eva_id = taxonomy["xml_to_eva"][leaf_xml_id]
        leaf = leaves[eva_id]
        anc_id = leaf["parent_xml_id"]
        chain = []
        while anc_id and anc_id not in seen_anc:
            seen_anc.add(anc_id)
            chain.append(anc_id)
            anc_id = ancestors[anc_id]["parent_xml_id"]
        needed_ancestors.extend(reversed(chain))

    for anc_id in needed_ancestors:
        anc = ancestors[anc_id]
        el = et_module.Element("category")
        el.set("id", anc["xml_id"])
        if anc["parent_xml_id"]:
            el.set("parentId", anc["parent_xml_id"])
        el.text = anc["name"]
        new_categories[anc["xml_id"]] = el

    for leaf_xml_id in sorted(used_leaf_xml_ids):
        eva_id = taxonomy["xml_to_eva"][leaf_xml_id]
        leaf = leaves[eva_id]
        el = et_module.Element("category")
        el.set("id", leaf["xml_id"])
        if leaf["parent_xml_id"]:
            el.set("parentId", leaf["parent_xml_id"])
        el.set("eva_id", leaf["eva_id"])
        el.text = leaf["name"]
        new_categories[leaf["xml_id"]] = el

    valid_offers[:] = kept_offers
    final_categories.clear()
    final_categories.update(new_categories)

    return {
        "frozen_offers": frozen_offers,
        "kept_non_frozen": kept_non_frozen,
        "quarantined_non_frozen": quarantined_non_frozen,
        "canonical_leaves": len(used_leaf_xml_ids),
        "canonical_ancestors": len(needed_ancestors),
        "policy_rerouted": policy_rerouted,
        "sku_overridden": sku_overridden,
    }
