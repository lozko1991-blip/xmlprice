---
trigger: always_on
description: Guardrails for EVA marketplace canonical category mapping and the 4 frozen warehouses
---

# EVA Marketplace Category Mapping Invariants

1. **NEVER modify the 4 frozen suppliers (`1000 dropt.in.ua`, `1111 www.shkatulka.in.ua`, `2222 opt-drop.com`, `2000 crm.yavshoke.ua`)**:
   - Their `1,398` rows in `docs/eva_category_mapping.csv` must stay 100% identical to `git HEAD`.
   - `eva_taxonomy.is_frozen_supplier()` and `masterevaxml.resolve_eva_mixed_category_override()` must skip all 4 frozen prefixes/domains.

2. **Non-frozen canonical EVA tree (`900<eva_id>` + `910XXXXXX`)**:
   - All 12 non-frozen suppliers map through `eva_taxonomy.canonicalize_non_frozen_eva_feed()`.
   - Leaves (`900<eva_id>`) come strictly from open rows of `docs/eva_categories.csv` (never unopened `106316`, `104080` stays `'Художня література'`).
   - Non-frozen offers in `NO_EVA_CATEGORY`, unmapped, or fallback `99999` categories are quarantined and must never leak into `Masterevanew.xml`.
   - Exact per-offer fixes go into `docs/eva_sku_overrides.json`.
   - Canonical `910XXXXXX` ancestor IDs and `900<eva_id>` leaves are locked in `docs/eva_tree_lock.json`.
   - When adding cookware/electric guards in `eva_taxonomy.py` or `masterevaxml.py`, never match cookware stove compatibility (`"для електричної плити"`), SKU suffixes (`HP-4-410W`), `"сендвіч" дно`, or non-electric `<param>` compatibility flags as electric appliances.

3. **Always run strict QA gates before pushing to `main`**:
   - `python -m unittest discover tests`
   - `python scripts/eva_audit/audit_eva_xml_compliance.py` (must exit `0`)
   - `python scripts/eva_audit/audit_dormant_csv.py --strict` (must exit `0`)
   - `python scripts/eva_audit/check_eva_drift.py` (must exit `0`)
