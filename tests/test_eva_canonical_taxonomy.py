import csv
import io
import re
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

import eva_taxonomy as etax

ROOT = Path(__file__).resolve().parents[1]


class TestEvaCanonicalTaxonomy(unittest.TestCase):
    def test_load_eva_taxonomy_counts_dedup_and_disjoint_ids(self):
        tax = etax.load_eva_taxonomy()
        leaves = tax["leaves"]
        ancestors = tax["ancestors"]

        # 1,043 unique eva_ids minus 1 unopened future row (106316 Жироспалювачі)
        self.assertEqual(len(leaves), 1042)
        self.assertNotIn("106316", leaves)
        self.assertIn("106314", leaves)  # - нові категорії (already open)

        # 104080 uses canonical first row 'Художня література'; 104266 uses last row 'Очищувачі пор'
        self.assertEqual(leaves["104080"]["name"], "Художня література")
        self.assertEqual(leaves["104266"]["name"], "Очищувачі пор")
        self.assertEqual(leaves["104266"]["tariff_base"], "10")

        # Zero ID collisions between canonical 900*/910* IDs and frozen supplier prefixes
        all_canonical_ids = set(tax["xml_to_eva"].keys()) | set(ancestors.keys())
        self.assertEqual(len(all_canonical_ids), len(leaves) + len(ancestors))
        for cid in all_canonical_ids:
            self.assertFalse(
                cid.startswith(etax.FROZEN_EVA_PREFIXES),
                f"Canonical ID {cid} collides with frozen prefixes!",
            )
            self.assertTrue(cid.startswith(("900", "910")))

    def test_semantic_policy_perfume_footwear_apparel_gender(self):
        # Perfume gender + child
        self.assertEqual(
            etax.apply_eva_semantic_policy("106303", "Парфумована вода для чоловіків Dior Sauvage"),
            "106304",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106304", "Жіноча туалетна вода Lanvin Eclat"),
            "106303",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106303", "Дитяча парфумована вода Hello Kitty"),
            "106305",
        )
        # Unisex / ambiguous string stays unchanged rather than guessing
        self.assertEqual(
            etax.apply_eva_semantic_policy(
                "106303", "Парфум унісекс", params=[("Стать", "жіноча/чоловіча")]
            ),
            "106303",
        )
        # Slippers & flip-flops
        self.assertEqual(
            etax.apply_eva_semantic_policy("104003", "Домашні капці чоловічі теплі 43"),
            "104002",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106010", "Шльопанці", params=[("Стать", "Жіноча")]),
            "106011",
        )
        # Kids vs adults pajamas & bathrobes
        self.assertEqual(
            etax.apply_eva_semantic_policy("100289", "Піжама тепла для дівчинки"),
            "100360",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("100289", "Піжама для хлопчика", params=[("Стать", "чоловіча")]),
            "100365",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("100289", "Піжама чоловіча бавовна"),
            "116804",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("100284", "Халат банний чоловічий XL"),
            "112207",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("112207", "Халат для дівчинки махровий"),
            "112209",
        )
        # Thermal, socks, underwear, kids boots/vyshyvanky
        self.assertEqual(
            etax.apply_eva_semantic_policy("119361", "Термобілизна чоловіча зимова"),
            "119362",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("100290", "Шкарпетки чоловічі спортивні"),
            "100349",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("100293", "Труси чоловічі боксери"),
            "122945",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("118512", "Гумові чоботи для хлопчика"),
            "118513",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("118505", "Вишиванка для дівчинки"),
            "118506",
        )

    def test_semantic_policy_pets_rc_organizers_and_cookware_trap(self):
        # Pets cat vs dog + 106052 scratching post & feeders
        self.assertEqual(
            etax.apply_eva_semantic_policy("104026", "М'ячик дразнилка для котів"),
            "104012",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106109", "Переноска пластикова для кота"),
            "115403",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106052", "Кігтеточка стовпчик для котів"),
            "106057",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106052", "Автоматична годівниця для собак 3л"),
            "122867",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106052", "Віконний лежак-гамак KAT-03 на присосках для котів"),
            "106955",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("106052", "Електрична щітка для видалення шерсті тварин Fur Daddy"),
            "106110",
        )
        # RC toy split
        self.assertEqual(
            etax.apply_eva_semantic_policy("120703", "Машинка на радіокеруванні 4x4"),
            "105752",
        )
        # Organizers / cosmetic bag / travel bag / thermobag / decor / toy suitcase
        self.assertEqual(
            etax.apply_eva_semantic_policy("104056", "Органайзер акриловий для косметики та помад"),
            "102260",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("104056", "Прикраса декоративна YES! Fun композиція Подарунок на санках"),
            "104056",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("104056", "Сумка-органайзер у багажник Peugeot"),
            "104056",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("104056", "Набір органайзерів для речей та білизни 6 в 1 дорожній"),
            "104056",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("104056", "Дорожня сумка жіноча велика"),
            "107703",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("107703", "Термосумка з ручками 14л"),
            "122467",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("104056", "Косметичка жіноча дорожня водонепроникна"),
            "101257",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("107703", "Дитячий набір лікаря у валізці"),
            "122804",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy("104056", "Дитячий набір для творчості у валізці з фломастерами"),
            "105309",
        )
        # CRITICAL: non-electric bowl with Microwave param must NOT hijack to electric microwave 122803!
        self.assertEqual(
            etax.apply_eva_semantic_policy(
                "101094",
                "Миска пластикова 2л з кришкою",
                params=[("Мікрохвильова піч", "Так"), ("Матеріал", "Пластик")],
            ),
            "101094",
        )
        # Electric kettle in cookware bucket MUST move to 121458
        self.assertEqual(
            etax.apply_eva_semantic_policy("101094", "Електрочайник скляний 1.8л 2000Вт"),
            "121458",
        )
        # Stove compatibility phrasing, SKU suffix '410W', and sandwich bottom must NOT trigger electric appliance routing
        self.assertEqual(
            etax.apply_eva_semantic_policy(
                "100933", "Чавунна сковорода з силіконовою ручкою Ø21 см для електричної та газової плити 0,5 л"
            ),
            "100933",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy(
                "100933", "Набір алюмінієвих сковорідок з товстим дном із 3 предметів MGC, білий HP-4-410W"
            ),
            "100933",
        )
        self.assertEqual(
            etax.apply_eva_semantic_policy(
                "100933", 'Сковорода Lacor н/ж з "сендвіч" дном d 36 cm, 6.5 cm (51636)'
            ),
            "100933",
        )

    def test_canonicalize_non_frozen_eva_feed_preserves_frozen_and_quarantines(self):
        tax = etax.load_eva_taxonomy()
        eva_mapping = {
            "200014975": {"eva_id": "100933", "eva_name": "Сковорода", "status": "MAPPED"},
            "100010": {"eva_id": "100943", "eva_name": "Чашки", "status": "MAPPED"},
            "333399": {"eva_id": "106303", "eva_name": "Жіноча парфумерія", "status": "MAPPED"},
            "333344": {"eva_id": "", "eva_name": "", "status": "NO_EVA_CATEGORY"},
            "444477": {"eva_id": "101094", "eva_name": "Набір кухонного приладдя", "status": "MAPPED"},
        }
        category_id_map = {
            "200014975": "crm.yavshoke.ua",
            "100010": "dropt.in.ua",
            "333399": "feed.lugi.com.ua",
            "333344": "feed.lugi.com.ua",
            "444477": "dropom.com.ua",
            "333399999": "feed.lugi.com.ua",
        }
        final_categories = {}
        for cid, txt in [
            ("200014975", "Сковороды"),
            ("100010", "Чашки"),
            ("333399", "Парфуми"),
            ("333344", "Військові товари"),
            ("444477", "Кухня"),
            ("333399999", "Інші товари"),
        ]:
            el = ET.Element("category", id=cid)
            el.text = txt
            final_categories[cid] = el

        def make_offer(oid, cid):
            o = ET.Element("offer", id=oid, available="true")
            ET.SubElement(o, "categoryId").text = cid
            return o

        offers = [
            make_offer("2000_A1", "200014975"),       # Frozen yavshoke -> untouched
            make_offer("1000_B1", "100010"),          # Frozen dropt -> untouched
            make_offer("3333_P1", "333399"),          # Non-frozen perfume men -> 900106304
            make_offer("3333_Q1", "333344"),          # Non-frozen NO_EVA -> quarantined
            make_offer("3333_F1", "333399999"),       # Non-frozen unmapped 99999 -> quarantined
            make_offer("4444_O1", "444477"),          # Non-frozen SKU override -> 900100933
            make_offer("4444_O2", "444477"),          # Non-frozen SKU NO_EVA -> quarantined
        ]
        offer_meta = {
            "2000_A1": {"prefix": "2000", "domain": "crm.yavshoke.ua", "name_ua": "Сковорода"},
            "1000_B1": {"prefix": "1000", "domain": "dropt.in.ua", "name_ua": "Чашка"},
            "3333_P1": {"prefix": "3333", "domain": "feed.lugi.com.ua", "name_ua": "Парфум чоловічий Aventus", "params": []},
            "3333_Q1": {"prefix": "3333", "domain": "feed.lugi.com.ua", "name_ua": "Плитоноска"},
            "3333_F1": {"prefix": "3333", "domain": "feed.lugi.com.ua", "name_ua": "Невідомо"},
            "4444_O1": {"prefix": "4444", "domain": "dropom.com.ua", "name_ua": "Кухонне"},
            "4444_O2": {"prefix": "4444", "domain": "dropom.com.ua", "name_ua": "Пневматика"},
        }
        sku_overrides = {"4444_O1": "100933", "4444_O2": "NO_EVA_CATEGORY"}

        stats = etax.canonicalize_non_frozen_eva_feed(
            offers,
            final_categories,
            eva_mapping,
            tax,
            offer_meta,
            category_id_map,
            sku_overrides,
            ET,
        )
        self.assertEqual(stats["frozen_offers"], 2)
        self.assertEqual(stats["kept_non_frozen"], 2)
        self.assertEqual(stats["quarantined_non_frozen"], 3)
        self.assertEqual(stats["policy_rerouted"], 1)
        self.assertEqual(stats["sku_overridden"], 1)

        by_oid = {o.get("id"): o.findtext("categoryId") for o in offers}
        self.assertEqual(by_oid["2000_A1"], "200014975")
        self.assertEqual(by_oid["1000_B1"], "100010")
        self.assertEqual(by_oid["3333_P1"], "900106304")
        self.assertEqual(by_oid["4444_O1"], "900100933")
        self.assertNotIn("3333_Q1", by_oid)
        self.assertNotIn("3333_F1", by_oid)
        self.assertNotIn("4444_O2", by_oid)

        # Old non-frozen category IDs completely gone; canonical ancestors present
        self.assertIn("200014975", final_categories)
        self.assertIn("100010", final_categories)
        self.assertNotIn("333399", final_categories)
        self.assertNotIn("333344", final_categories)
        self.assertIn("900106304", final_categories)
        self.assertIn("900100933", final_categories)

    def test_frozen_csv_rows_immutable_vs_head(self):
        git_dir = ROOT / ".git"
        if not git_dir.exists():
            self.skipTest(".git unavailable")
        head_bytes = subprocess.check_output(
            ["git", "show", "HEAD:docs/eva_category_mapping.csv"], cwd=ROOT
        )
        head_rows = list(csv.DictReader(io.StringIO(head_bytes.decode("utf-8-sig"))))
        with (ROOT / "docs" / "eva_category_mapping.csv").open("r", encoding="utf-8-sig", newline="") as f:
            cur_rows = list(csv.DictReader(f))

        def frozen_subset(rows):
            return [
                r
                for r in rows
                if r["cat_id"].startswith(etax.FROZEN_EVA_PREFIXES) or r["supplier"] == "yavshoke"
            ]

        h_frozen = frozen_subset(head_rows)
        c_frozen = frozen_subset(cur_rows)
        self.assertEqual(len(c_frozen), 1398)
        self.assertEqual(c_frozen, h_frozen)

    def test_tree_lock_stability_on_shuffled_csv(self):
        base_locked = etax.load_eva_taxonomy()
        base_unlocked = etax.load_eva_taxonomy(lock_path=False)
        self.assertEqual(set(base_locked["leaves"].keys()), set(base_unlocked["leaves"].keys()))

        with etax.DEFAULT_TAXONOMY_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames
            rows = list(reader)

        # Group by eva_id preserving intra-group order for duplicate IDs, reverse group order
        groups = []
        by_eid = {}
        for r in rows:
            eid = (r.get("eva_id") or "").strip()
            if eid not in by_eid:
                by_eid[eid] = []
                groups.append(by_eid[eid])
            by_eid[eid].append(r)
        shuffled_rows = [r for g in reversed(groups) for r in g]

        with tempfile.TemporaryDirectory() as td:
            tmp_csv = Path(td) / "eva_categories_shuffled.csv"
            with tmp_csv.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=fieldnames)
                w.writeheader()
                w.writerows(shuffled_rows)

            shuf_locked = etax.load_eva_taxonomy(tmp_csv)
            shuf_unlocked = etax.load_eva_taxonomy(tmp_csv, lock_path=False)
            self.assertEqual(shuf_locked["ancestors"], base_locked["ancestors"])
            self.assertEqual(shuf_locked["leaves"], base_locked["leaves"])
            self.assertEqual(shuf_unlocked["ancestors"], base_unlocked["ancestors"])
            self.assertEqual(shuf_unlocked["leaves"], base_unlocked["leaves"])

    def test_virtual_category_dicts_match_csv(self):
        import masterevaxml

        tax = etax.load_eva_taxonomy()
        open_eids = set(tax["leaves"].keys())
        with (ROOT / "docs" / "eva_category_mapping.csv").open("r", encoding="utf-8", newline="") as f:
            csv_by_id = {r["cat_id"].strip(): r for r in csv.DictReader(f) if r.get("cat_id")}

        emb_re = re.compile(
            r"^(?:1100|1200|1300|1400|3000|3333|4444|5555|7777|8888|9999|kievopt_v)(\d{6})$"
        )
        vdicts = {
            name: val
            for name, val in vars(masterevaxml).items()
            if re.fullmatch(r"_SUPPLIER_[A-Z0-9]+_VIRTUAL_CATEGORIES", name) and isinstance(val, dict)
        }
        self.assertGreaterEqual(len(vdicts), 10)
        for dict_name, vmap in vdicts.items():
            for key in vmap:
                row = csv_by_id.get(key)
                self.assertIsNotNone(row, f"{key} from {dict_name} missing in CSV")
                self.assertIn(row["status"], ("MAPPED", "NO_EVA_CATEGORY"))
                if row["status"] == "MAPPED":
                    eid = row["eva_id"].strip()
                    self.assertIn(eid, open_eids)
                    self.assertNotEqual(eid, "106316")
                    m = emb_re.match(key)
                    if m and m.group(1) in open_eids:
                        self.assertEqual(eid, m.group(1), f"{key} mismatch")

    def test_stage3_regression_guards(self):
        import masterevaxml

        self.assertNotEqual(
            masterevaxml.resolve_supplier_1200_category(
                "Настільна лампа MINI X-7188 світлодіодна з механічним вимикачем на батарейках"
            ),
            "1200120712",
        )
        self.assertEqual(
            masterevaxml.resolve_supplier_1200_category(
                "Бездротові Bluetooth-навушники з дисплеєм TWS M10 з функцією PowerBank"
            ),
            "1200122717",
        )
        self.assertEqual(
            masterevaxml.resolve_supplier_1300_category("Велотренажер механічний Q7 для схуднення"),
            "1300122057",
        )
        self.assertEqual(
            masterevaxml.resolve_supplier_1300_category("Віброплатформа для схуднення (S132)"),
            "1300122060",
        )

        eva_map = {
            "1100_v1": {"status": "MAPPED", "eva_id": "112112", "eva_name": "Таблички та наклейки"},
            "kievopt_v105309": {"status": "MAPPED", "eva_id": "105309", "eva_name": "Набори для творчості"},
            "3000108205": {"status": "MAPPED", "eva_id": "108205", "eva_name": "Шлейки для собак"},
            "5555104053": {"status": "MAPPED", "eva_id": "104053", "eva_name": "Кошики для зберігання"},
        }
        fc = {}
        cid = masterevaxml.resolve_eva_mixed_category_override(
            "1100", "1100_v1", "Спрей зі снігом та трафарети 8шт", eva_map, fc
        )
        self.assertEqual(eva_map[cid]["eva_id"], "112307")

        cid_3d = masterevaxml.resolve_eva_mixed_category_override(
            "kievopt", "kievopt_v105309", "3D ручка з LED екраном AK0010, тип філаменту(пластик)-PLA", eva_map, fc
        )
        self.assertEqual(eva_map[cid_3d]["eva_id"], "117852")

        cid_dogcat = masterevaxml.resolve_eva_mixed_category_override(
            "3000", "3000108205", "Шлея для котів та дрібних порід собак WAUDOG", eva_map, fc
        )
        self.assertEqual(cid_dogcat, "3000108205")

        cid_rodent = masterevaxml.resolve_eva_mixed_category_override(
            "3000", "3000108205", "Шлея Dog Extreme для морських свинок", eva_map, fc
        )
        self.assertEqual(eva_map[cid_rodent]["status"], "NO_EVA_CATEGORY")

        cid_basket = masterevaxml.resolve_eva_mixed_category_override(
            "5555", "5555104053", "Кошик для іграшок Bambi M 1302", eva_map, fc
        )
        self.assertEqual(cid_basket, "5555104053")

        cid_box = masterevaxml.resolve_eva_mixed_category_override(
            "5555", "5555104053", "Ящик для зберігання іграшок Doloni", eva_map, fc
        )
        self.assertEqual(eva_map[cid_box]["eva_id"], "121863")


if __name__ == "__main__":
    unittest.main()
