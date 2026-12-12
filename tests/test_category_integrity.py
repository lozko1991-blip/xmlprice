import os
import csv
import unittest
import lxml.etree as ET
from masterevaxml import CATEGORY_NAME_OVERRIDES

class TestCategoryIntegrity(unittest.TestCase):
    def test_sonechko_category_name_overrides(self):
        """Sonechko categories must map Russian names to valid Ukrainian names."""
        overrides = CATEGORY_NAME_OVERRIDES.get("sonechko233.com.ua", {})
        self.assertIn("Товары для дома и сада", overrides)
        self.assertEqual(overrides["Товары для дома и сада"], "Товари для дому та саду")
        self.assertIn("Красота и здоровье", overrides)
        self.assertEqual(overrides["Красота и здоровье"], "Краса та здоров'я")

    def test_fallback_category_structure_and_naming(self):
        """Fallback category 99999 must follow standard naming and prefix pattern."""
        prefix = "2222"
        domain = "opt-drop.com"
        clean_domain = domain.replace("www.", "")
        fixed_cat_id = f"{prefix}99999"
        cat_name = f"Інші товари {clean_domain}"
        
        self.assertEqual(fixed_cat_id, "222299999")
        self.assertEqual(cat_name, "Інші товари opt-drop.com")

    def test_category_element_xml_validity(self):
        """Category elements in XML must have id attribute and non-empty text <= 255 chars."""
        categories_el = ET.Element("categories")
        test_cats = [
            ("1000101", "Електроніка"),
            ("222299999", "Інші товари opt-drop.com"),
            ("3333205", "Жіночий одяг та аксесуари")
        ]
        for cat_id, cat_name in test_cats:
            c = ET.SubElement(categories_el, "category", id=cat_id)
            c.text = cat_name

        for c in categories_el.findall("category"):
            self.assertIsNotNone(c.get("id"))
            self.assertTrue(len(c.get("id")) > 0)
            self.assertIsNotNone(c.text)
            self.assertGreater(len(c.text), 0)
            self.assertLessEqual(len(c.text), 255)

    def test_offer_referencing_fallback_category_is_valid(self):
        """Offers referencing category 99999 must resolve correctly against final categories."""
        from feed_passport_validator import validate_offer_element
        
        xml = """
        <offer id="2222_999123" available="true">
            <price>300</price>
            <price_old>375</price_old>
            <currencyId>UAH</currencyId>
            <stock_quantity>5</stock_quantity>
            <categoryId>222299999</categoryId>
            <picture>https://example.com/pic.jpg</picture>
            <vendor>NoBrand</vendor>
            <name_ua>Тестовий врятований товар</name_ua>
            <description_ua><![CDATA[<p>Опис товару врятованого через резервну категорію інше.</p>]]></description_ua>
            <param name="Стан">Новий</param>
        </offer>
        """
        offer = ET.fromstring(xml)
        valid_cats = {"2222101", "222299999"}
        errors = validate_offer_element(offer, valid_categories=valid_cats)
        self.assertEqual(errors, [])

    def test_yavshoke_leaf_category_pruning_under_10_offers(self):
        """Leaf categories for Yavshoke (< 10 offers) must be pruned, while parents and other suppliers are protected."""
        from masterevaxml import is_thin_category
        # Yavshoke leaf category with < 10 offers should be pruned
        self.assertTrue(is_thin_category("2000123", 0, is_parent=False))
        self.assertTrue(is_thin_category("2000123", 5, is_parent=False))
        self.assertTrue(is_thin_category("2000123", 9, is_parent=False))
        
        # Yavshoke leaf category with >= 10 offers should be kept
        self.assertFalse(is_thin_category("2000123", 10, is_parent=False))
        self.assertFalse(is_thin_category("2000123", 25, is_parent=False))
        
        # Yavshoke parent category should NEVER be pruned, even if count < 10
        self.assertFalse(is_thin_category("2000123", 0, is_parent=True))
        self.assertFalse(is_thin_category("2000123", 5, is_parent=True))
        
        # Other suppliers leaf category uses standard threshold <= 3
        self.assertTrue(is_thin_category("1000123", 3, is_parent=False))
        self.assertFalse(is_thin_category("1000123", 4, is_parent=False))
        self.assertFalse(is_thin_category("1000123", 0, is_parent=True))

    def test_load_eva_category_mapping(self):
        """Verify that docs/eva_category_mapping.csv loads correctly and contains valid mapped records."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()
        self.assertGreater(len(mapping), 1000)
        
        # Test mapped leaf category
        self.assertIn("200014975", mapping)
        self.assertEqual(mapping["200014975"]["status"], "MAPPED")
        self.assertEqual(mapping["200014975"]["eva_id"], "100933")
        self.assertEqual(mapping["200014975"]["eva_name"], "Сковорода")
        
        # Test NO_EVA_CATEGORY
        self.assertIn("30004048", mapping)
        self.assertEqual(mapping["30004048"]["status"], "NO_EVA_CATEGORY")
        self.assertEqual(mapping["30004048"]["eva_id"], "")

    def test_eva_category_element_transformation(self):
        """Verify that category elements receive eva_id and eva_name correctly according to EVA spec."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()

        # Simulated final_categories
        c_mapped = ET.Element("category", id="200014975")
        c_mapped.text = "Сковороды"
        
        c_no_eva = ET.Element("category", id="30004048")
        c_no_eva.text = "Жіночі ремені"

        # Apply mapping logic as in Step 7
        for c in [c_mapped, c_no_eva]:
            cid = c.get('id')
            if cid in mapping:
                info = mapping[cid]
                eva_id = info.get('eva_id')
                if eva_id and info.get('status') == 'MAPPED':
                    c.set('eva_id', str(eva_id))
                    eva_name = info.get('eva_name')
                    if eva_name:
                        c.text = eva_name
                else:
                    c.attrib.pop('eva_id', None)

        # Asserts
        self.assertEqual(c_mapped.get("eva_id"), "100933")
        self.assertEqual(c_mapped.text, "Сковорода")
        
        self.assertIsNone(c_no_eva.get("eva_id"))
        self.assertEqual(c_no_eva.text, "Жіночі ремені")


    def test_supplier_3000_category_resolver(self):
        """Verify that mixed category 836 items of supplier 3000 resolve to accurate EVA categories."""
        from masterevaxml import resolve_supplier_3000_category
        
        # Perfume
        self.assertEqual(resolve_supplier_3000_category("Женская парфюмированная вода Chanel Coco Mademoiselle 100 мл", "Chanel"), "300032010")
        self.assertEqual(resolve_supplier_3000_category("Мужская туалетная вода Lacoste Rouge 100 мл", "Lacoste"), "300032011")
        
        # Figures and Dolls
        self.assertEqual(resolve_supplier_3000_category("Ігрова фігурка FUNKO POP! - Чіка", "Funko"), "300012136")
        self.assertEqual(resolve_supplier_3000_category("Лялька BLOOPIES – РУСАЛОНЬКА ЛАВЛІ", "Bloopies"), "3000101230")
        self.assertEqual(resolve_supplier_3000_category("М'яка іграшка Squishmallows Котик", "Squishmallows"), "300012144")
        
        # School & Bags
        self.assertEqual(resolve_supplier_3000_category("Пенал шкільний з принтом Nike для хлопчика", "No brand"), "3000101509")
        self.assertEqual(resolve_supplier_3000_category("Рюкзак шкільний дитячий Stranger Things 36х27 см", "No brand"), "30002328")
        self.assertEqual(resolve_supplier_3000_category("Сумка-бананка дитяча з принтом Brawl Stars", "No brand"), "30002321")
        
        # Cleaning & Tableware
        self.assertEqual(resolve_supplier_3000_category("Концентрат для видалення жиру та нагару Primaterra", "Primaterra"), "300010091")
        self.assertEqual(resolve_supplier_3000_category("Тарілка порцелянова новорічна 23 см", "Yiwu"), "3000100953")
        
        # Pets
        self.assertEqual(resolve_supplier_3000_category("Повідець для собак нейлоновий WAUDOG Nylon", "Waudog"), "3000108202")
        self.assertEqual(resolve_supplier_3000_category("Нашийник блокер протипаразитарний для собак", "NoBrand"), "300015537")
        
        # Tools & Non-EVA goods
        self.assertEqual(resolve_supplier_3000_category("Валик игольчатий аерационний SIGMA 8313221", "Sigma"), "3000836")
        self.assertEqual(resolve_supplier_3000_category("Ремінь шкіряний чоловічий чорний", "Vintage"), "3000836")

    def test_supplier_3000_virtual_categories_protected(self):
        """Virtual categories must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_3000_VIRTUAL_CATEGORIES
        for v_id in _SUPPLIER_3000_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False))
            self.assertFalse(is_thin_category(v_id, 0, is_parent=False))

    def test_supplier_1200_category_mapping_integrity(self):
        """Supplier 1200 (Aveon) must have complete, verified category mapping under EVA."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()

        rules_1200 = {k: v for k, v in mapping.items() if str(k).startswith("1200") and k != "1200"}
        self.assertGreaterEqual(len(rules_1200), 225, f"Supplier 1200 must have >= 225 rules, got {len(rules_1200)}")

        # Test refined virtual categories
        self.assertEqual(rules_1200["1200122857"]["eva_id"], "122857") # Тостери
        self.assertEqual(rules_1200["1200104003"]["eva_id"], "104003") # Домашні капці жіночі
        self.assertEqual(rules_1200["1200122267"]["eva_id"], "122267") # Акумуляторні пилососи
        self.assertEqual(rules_1200["1200100833"]["eva_id"], "100833") # Електричні зубні щітки
        self.assertEqual(rules_1200["1200101257"]["eva_id"], "101257") # Косметички
        self.assertEqual(rules_1200["1200102260"]["eva_id"], "102260") # Органайзери для косметики
        self.assertEqual(rules_1200["1200119856"]["status"], "NO_EVA_CATEGORY") # Караоке-мікрофони/колонки -> NO_EVA_CATEGORY
        self.assertEqual(rules_1200["1200100547"]["eva_id"], "100547") # Манікюрні набори
        self.assertEqual(rules_1200["1200119352"]["eva_id"], "119352") # Електропростирадла
        self.assertEqual(rules_1200["1200122668"]["eva_id"], "122668") # Інфрачервоні обігрівачі
        self.assertEqual(rules_1200["1200101077"]["eva_id"], "101077") # Приладдя для спецій
        self.assertEqual(rules_1200["1200104113"]["eva_id"], "104113") # Епілятори
        self.assertEqual(rules_1200["1200121901"]["eva_id"], "121901") # Інтерактивні іграшки

        # Test non-EVA categories
        for no_eva in ["120030017035", "1200108482107", "120070180736", "120099320587", "1200108117197"]:
            self.assertEqual(rules_1200[no_eva]["status"], "NO_EVA_CATEGORY")
            self.assertEqual(rules_1200[no_eva]["eva_id"], "")

    def test_supplier_1200_category_resolver(self):
        """Verify that umbrella category items of supplier 1200 resolve to accurate EVA categories."""
        from masterevaxml import resolve_supplier_1200_category

        # Kitchen tech & cookware
        self.assertEqual(resolve_supplier_1200_category("Електрична м'ясорубка Rainberg RB-5412", orig_cat="30018858"), "1200122805")
        self.assertEqual(resolve_supplier_1200_category("Заглибний блендер Denx DX2072", orig_cat="30018858"), "1200121456")
        self.assertEqual(resolve_supplier_1200_category("Електричний дисковий скляний чайник Crownberg CB 9121", orig_cat="30018858"), "1200121458")
        self.assertEqual(resolve_supplier_1200_category("Аерофритюрниця електрична Zepline 6 л", orig_cat="30018858"), "1200122868")
        self.assertEqual(resolve_supplier_1200_category("Набір каструль 12 предметів з нержавіючої сталі", orig_cat="30018858"), "1200113858")
        self.assertEqual(resolve_supplier_1200_category("Набір кухонних ножів на підставці", orig_cat="30018858"), "1200101097")
        self.assertEqual(resolve_supplier_1200_category("Тостер Sokany HJT-008S на 2 скибочки", orig_cat="30018858"), "1200122857")
        self.assertEqual(resolve_supplier_1200_category("Кавомашина крапельна CB-1568 з двома чашками", orig_cat="30018858"), "1200121557")
        self.assertEqual(resolve_supplier_1200_category("Електрична плита Crownberg CB-1327 настільна інфрачервона", orig_cat="30018858"), "1200122853")
        self.assertEqual(resolve_supplier_1200_category("Притискний контактний електричний настільний гриль", orig_cat="30018858"), "1200121552")
        self.assertEqual(resolve_supplier_1200_category("Набір контейнерів для їжі 7 предметів FOOD Storage", orig_cat="30018858"), "1200100911")
        self.assertEqual(resolve_supplier_1200_category("Кухонний набір ZP кухонне начиння 12 предметів", orig_cat="30018858"), "1200101094")

        # Beauty tech
        self.assertEqual(resolve_supplier_1200_category("Машинка для стрижки волосся VGR V-030", orig_cat="30014688"), "1200104152")
        self.assertEqual(resolve_supplier_1200_category("Тример для носа та вух Kemei", orig_cat="30014688"), "1200104154")
        self.assertEqual(resolve_supplier_1200_category("Професійний фен для сушіння та укладання волосся VGR V-431", orig_cat="30014688"), "1200122876")
        self.assertEqual(resolve_supplier_1200_category("Масажер для тіла", orig_cat="30014688"), "1200116273")
        self.assertEqual(resolve_supplier_1200_category("Вакуумний апарат для чищення пор Beauty Skin Care", orig_cat="30014688"), "1200104266")
        self.assertEqual(resolve_supplier_1200_category("Електрична зубна щітка Shuke SK-601 акумуляторна", orig_cat="30014688"), "1200100833")
        self.assertEqual(resolve_supplier_1200_category("Манікюрний набір 18 предметів у футлярі", orig_cat="30014688"), "1200100547")
        self.assertEqual(resolve_supplier_1200_category("Органайзер для косметики 2 секції YM206", orig_cat="30014688"), "1200102260")
        self.assertEqual(resolve_supplier_1200_category("Дорожня косметичка жіноча XL-1010", orig_cat="30014688"), "1200101257")

        # Home, garden, slippers & tools
        self.assertEqual(resolve_supplier_1200_category("Відпарювач для одягу вертикальний ручний", orig_cat="30017053"), "1200110856")
        self.assertEqual(resolve_supplier_1200_category("Настільна LED лампа акумуляторна з USB", orig_cat="30018536"), "1200117861")
        self.assertEqual(resolve_supplier_1200_category("Shoozy капці шльопанці жіночі", orig_cat="108118382"), "1200104003")
        self.assertEqual(resolve_supplier_1200_category("Автомобільний портативний бездротовий акумуляторний пилосос 2 in1", orig_cat="30017035"), "1200122267")
        self.assertEqual(resolve_supplier_1200_category("Троянда в колбі з LED-підсвіткою Велика NoA52 (Нічник)", orig_cat="99320587"), "1200102253")

        # Kids & toys
        self.assertEqual(resolve_supplier_1200_category("Ігрова приставка SUP Game Box 400 in 1", orig_cat="30017064"), "1200122677")
        self.assertEqual(resolve_supplier_1200_category("3D-ручка з LCD-дисплеєм для дітей", orig_cat="30017064"), "1200117852")
        self.assertEqual(resolve_supplier_1200_category("Дитячий шезлонг гойдалка з заколисуванням", orig_cat="30017064"), "1200121859")
        self.assertEqual(resolve_supplier_1200_category("Набір скетч-маркерів 168 шт. для малювання двосторонніх Touch", orig_cat="30017064"), "1200105923")
        self.assertEqual(resolve_supplier_1200_category("Караоке-мікрофон Wster WS-669 бездротовий", orig_cat="70180736"), "1200119856")

        # Sport & tourism
        self.assertEqual(resolve_supplier_1200_category("Душ туристичний Camp Shower похідний переносний", orig_cat="30017047"), "1200122925")
        self.assertEqual(resolve_supplier_1200_category("Намет автоматичний 2-місний ЗЕЛЕНИЙ", orig_cat="30017047"), "1200122926")
        self.assertEqual(resolve_supplier_1200_category("Складаний стіл туристичний кемпінговий", orig_cat="30017047"), "1200121267")

        # Newly refined EVA leaf categories (composite category remapping)
        self.assertEqual(resolve_supplier_1200_category("Простирадло електричне Electric Blanket 150х120 см", orig_cat="30017053"), "1200119352")
        self.assertEqual(resolve_supplier_1200_category("Інфрачервоний нагрівач Crownberg Quartz 800W", orig_cat="30017053"), "1200122668")
        self.assertEqual(resolve_supplier_1200_category("Жіночий епілятор Kemei KM-296 від USB", orig_cat="30014688"), "1200104113")
        self.assertEqual(resolve_supplier_1200_category("Електропемза прилад для педикюру акумуляторна", orig_cat="30014688"), "1200104406")
        self.assertEqual(resolve_supplier_1200_category("Набір для спецій 16 ємностей на підставці", orig_cat="30018858"), "1200101077")
        self.assertEqual(resolve_supplier_1200_category("Інтерактивна іграшка Funny Parrot папуга", orig_cat="30017064"), "1200121901")
        self.assertEqual(resolve_supplier_1200_category("Скарбничка сейф-копилка Number Banc", orig_cat="30017064"), "1200121869")
        self.assertEqual(resolve_supplier_1200_category("Дитячий манеж ігровий сітчастий", orig_cat="30017064"), "1200116256")
        self.assertEqual(resolve_supplier_1200_category("Світлодіодна фітолампа для росту рослин", orig_cat="30017053"), "1200122478")
        self.assertEqual(resolve_supplier_1200_category("Полиця у ванну кімнату на присосках", orig_cat="30017053"), "1200118704")
        self.assertEqual(resolve_supplier_1200_category("Рідке скло поліроль Willson для автомобіля", orig_cat="30017035"), "1200104212")

        # Newly refined secondary audit categories
        self.assertEqual(resolve_supplier_1200_category("Циклонний пилосос з телескопічною трубою RAF R.8703", orig_cat="30017053"), "1200122671")
        self.assertEqual(resolve_supplier_1200_category("Вертикальний відпарювач із прасувальною дошкою і телескопічної стійкої RAF R.3048R", orig_cat="30017053"), "1200110856")
        self.assertEqual(resolve_supplier_1200_category("Розсувний карниз для ванної та душу 110-200 см", orig_cat="30017053"), "1200122410")
        self.assertEqual(resolve_supplier_1200_category("Інвертор 12-220V 4500 Вт чистий синус", orig_cat="30018536"), "1200121359")
        self.assertEqual(resolve_supplier_1200_category("Мережевий подовжувач Power Socket D6 на 6 розеток", orig_cat="30018536"), "1200121358")
        self.assertEqual(resolve_supplier_1200_category("Дитячий складаний електромобіль Go-Kart з акумулятором", orig_cat="30017064"), "1200116265")
        self.assertEqual(resolve_supplier_1200_category("Розсувний турнік для підтягування tyrnik 1", orig_cat="30017047"), "1200122063")

        # Non-EVA categories
        self.assertEqual(resolve_supplier_1200_category("Автомобільний компресор для підкачування шин", orig_cat="30017035"), "120030017035")
        self.assertEqual(resolve_supplier_1200_category("Уцінка. Пошкоджена упаковка", orig_cat="108482107"), "1200108482107")
        self.assertEqual(resolve_supplier_1200_category("Портативна Bluetooth колонка Boombox", orig_cat="70180736"), "120070180736")
        self.assertEqual(resolve_supplier_1200_category("Вібратор-яйце Spark of love", orig_cat="99320587"), "120099320587")
        self.assertEqual(resolve_supplier_1200_category("Чайник зі свистком Haus Roland HRS704", orig_cat="152769658"), "1200102201")
        self.assertEqual(resolve_supplier_1200_category("Мультипіч DENX DX1786", orig_cat="152769665"), "1200121553")
        self.assertEqual(resolve_supplier_1200_category("Гель для душу Bilou 200 мл", orig_cat="110446915"), "1200100222")
        self.assertEqual(resolve_supplier_1200_category("Фоторамка Love Crystocraft", orig_cat="99320587"), "1200112153")
        self.assertEqual(resolve_supplier_1200_category("Дзеркало настільне з підсвіткою LED", orig_cat="30014688"), "1200117902")
        self.assertEqual(resolve_supplier_1200_category("Окуляри віртуальної реальності VR BOX 2.0", orig_cat="30018536"), "1200121605")
        self.assertEqual(resolve_supplier_1200_category("Квадрокоптер дрон DM93 Wi-Fi", orig_cat="30017064"), "1200105752")
        self.assertEqual(resolve_supplier_1200_category("Смарт-годинник дитячий UWatch Q90", orig_cat="30017064"), "1200122706")

    def test_supplier_1200_virtual_categories_protected(self):
        """Virtual categories of 1200 must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_1200_VIRTUAL_CATEGORIES
        self.assertGreaterEqual(len(_SUPPLIER_1200_VIRTUAL_CATEGORIES), 176, "1200 must have >= 176 virtual categories")
        for v_id in _SUPPLIER_1200_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False))
            self.assertFalse(is_thin_category(v_id, 0, is_parent=False))

    def test_supplier_7777_category_mapping_integrity(self):
        """Supplier 7777 (Posudograd) must have complete, verified category mapping under EVA."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()

        rules_7777 = {k: v for k, v in mapping.items() if str(k).startswith("7777")}
        self.assertEqual(len(rules_7777), 127, "Supplier 7777 must have exactly 127 mapped rules (106 base + 21 virtual)")

        # Test core tableware mapping
        self.assertEqual(rules_7777["7777218"]["eva_id"], "100942")  # Тарілки
        self.assertEqual(rules_7777["777782"]["eva_id"], "100935")   # Келихи
        self.assertEqual(rules_7777["777771"]["eva_id"], "100946")   # Стакани
        self.assertEqual(rules_7777["7777267"]["eva_id"], "113857")  # Каструлі
        self.assertEqual(rules_7777["7777258"]["eva_id"], "102201")  # Чайники для плити
        self.assertEqual(rules_7777["7777256"]["eva_id"], "113755")  # Термоси і пляшки
        self.assertEqual(rules_7777["7777310"]["eva_id"], "112110")  # Статуетки і фігурки
        self.assertEqual(rules_7777["7777311"]["eva_id"], "112311")  # Новорічний декор
        self.assertEqual(rules_7777["7777306"]["eva_id"], "118709")  # Набори для ванної кімнати
        self.assertEqual(rules_7777["7777197"]["eva_id"], "100902")  # Хлібниці
        self.assertEqual(rules_7777["7777261"]["eva_id"], "104063")  # Підставки та планки для ножів
        self.assertEqual(rules_7777["7777230"]["eva_id"], "100929")  # Пароварки, скороварки
        self.assertEqual(rules_7777["7777122"]["eva_id"], "100982")  # Марміти
        self.assertEqual(rules_7777["7777195"]["eva_id"], "113803")  # Барні аксесуари
        self.assertEqual(rules_7777["7777262"]["eva_id"], "101077")  # Млини для спецій
        self.assertEqual(rules_7777["7777277"]["eva_id"], "101009")  # Миски для змішування
        self.assertEqual(rules_7777["7777281"]["eva_id"], "104207")  # Настільні ігри (18+ ігри розділяються в 7777112560)

        # Test parent categories
        for pid in ["777719", "7777272", "777796", "777737", "7777304", "777791", "7777294", "7777252"]:
            self.assertEqual(rules_7777[pid]["status"], "PARENT")
            self.assertEqual(rules_7777[pid]["eva_id"], "")

        # Test out-of-scope non-EVA categories
        for no_eva_id in ["7777209", "777774"]:
            self.assertEqual(rules_7777[no_eva_id]["status"], "NO_EVA_CATEGORY")
            self.assertEqual(rules_7777[no_eva_id]["eva_id"], "")

    def test_supplier_7777_router_and_virtual_categories(self):
        """Supplier 7777 router must split composite categories and protect virtual categories."""
        from masterevaxml import (
            resolve_supplier_7777_category,
            is_thin_category,
            _SUPPLIER_7777_VIRTUAL_CATEGORIES,
        )
        self.assertEqual(len(_SUPPLIER_7777_VIRTUAL_CATEGORIES), 21)
        for v_id in _SUPPLIER_7777_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False))

        # Adult drinking/strip game split from 7777281
        self.assertEqual(resolve_supplier_7777_category("Алко-гра 18+ на роздягання", orig_cat="7777281"), "7777112560")
        self.assertEqual(resolve_supplier_7777_category("Настільна гра Монополія", orig_cat="7777281"), "7777281")
        # Composite 7777268 (Посуд багаторазовий пластиковий)
        self.assertEqual(resolve_supplier_7777_category("Тарілка пластикова 24 см", orig_cat="7777268"), "7777100942")
        self.assertEqual(resolve_supplier_7777_category("Миска для міксера", orig_cat="7777268"), "7777101009")
        self.assertEqual(resolve_supplier_7777_category("Контейнер харчовий", orig_cat="7777268"), "7777100911")
        # Composite 7777282 (Дозатори і мильниці)
        self.assertEqual(resolve_supplier_7777_category("Набір для ванної", orig_cat="7777282"), "7777118709")
        self.assertEqual(resolve_supplier_7777_category("Дозатор для мила", orig_cat="7777282"), "7777118705")
        # Composite 7777298 (Ковдри і подушки)
        self.assertEqual(resolve_supplier_7777_category("Ковдра зимова", orig_cat="7777298"), "7777100876")
        self.assertEqual(resolve_supplier_7777_category("Подушка ортопедична", orig_cat="7777298"), "7777100879")
        # Composite 7777295 (Постільна білизна)
        self.assertEqual(resolve_supplier_7777_category("Постільна білизна дитяча", orig_cat="7777295"), "7777100363")
        self.assertEqual(resolve_supplier_7777_category("Комплект постільної білизни", orig_cat="7777295"), "7777100875")

    def test_supplier_8888_category_mapping_integrity(self):
        """Supplier 8888 (i-posud.com.ua) must have complete, verified category mapping under EVA."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()

        rules_8888 = {k: v for k, v in mapping.items() if str(k).startswith("8888")}
        self.assertGreaterEqual(len(rules_8888), 275)

        # Verify critical fixes (previously mis-mapped to Cars / Hair Wax / invalid EVA ID)
        self.assertEqual(rules_8888["8888497"]["eva_id"], "104152")  # Машинки для стрижки -> Тримери та машинки для стрижки
        self.assertEqual(rules_8888["8888455"]["eva_id"], "122876")  # Прилади для укладання волосся -> Фени та фени-щітки
        self.assertEqual(rules_8888["8888118"]["eva_id"], "100935")  # Келихи -> Келихи та фужери

    def test_supplier_8888_router_and_virtual_categories(self):
        """Supplier 8888 router must split composite categories and protect virtual categories."""
        from masterevaxml import (
            resolve_supplier_8888_category,
            is_thin_category,
            _SUPPLIER_8888_VIRTUAL_CATEGORIES,
        )
        self.assertGreaterEqual(len(_SUPPLIER_8888_VIRTUAL_CATEGORIES), 50)
        for v_id in _SUPPLIER_8888_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False))

        # Composite 8888455 (Прилади для укладання волосся)
        self.assertEqual(resolve_supplier_8888_category("Фен для волосся 2000W", orig_cat="8888455"), "8888122876")
        self.assertEqual(resolve_supplier_8888_category("Плойка щипці для завивки", orig_cat="8888455"), "8888104116")
        # Composite 8888466 (Настільні плити)
        self.assertEqual(resolve_supplier_8888_category("Електропіч настільна", orig_cat="8888466"), "8888122852")
        self.assertEqual(resolve_supplier_8888_category("Плита індукційна", orig_cat="8888466"), "8888122853")
        # Composite 8888118 (Склянки, чарки, келихи)
        self.assertEqual(resolve_supplier_8888_category("Набір келихів для вина", orig_cat="8888118"), "8888100935")
        self.assertEqual(resolve_supplier_8888_category("Набір склянок 6 шт", orig_cat="8888118"), "8888100946")
        # Composite 888837 (Столові прилади)
        self.assertEqual(resolve_supplier_8888_category("Набір ножів кухонних", orig_cat="888837"), "8888101097")
        self.assertEqual(resolve_supplier_8888_category("Набір ложок столових", orig_cat="888837"), "8888100954")

    def test_supplier_9999_category_mapping_integrity(self):
        """Supplier 9999 (WebSklad) must have complete, verified category mapping under EVA."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()

        rules_9999 = {k: v for k, v in mapping.items() if str(k).startswith("9999")}
        self.assertGreaterEqual(len(rules_9999), 145, f"Supplier 9999 must have >= 145 rules, got {len(rules_9999)}")

        # Test refined categories
        self.assertEqual(rules_9999["9999507759522"]["eva_id"], "122875")  # Ваги кухонні -> Інша дрібна техніка
        self.assertEqual(rules_9999["99992194088440"]["eva_id"], "119658") # Павербанки -> Універсальні мобільні батареї
        self.assertEqual(rules_9999["99993581823412"]["eva_id"], "105920") # Наметы детские -> Намети, тунелі
        self.assertEqual(rules_9999["99994107734731"]["eva_id"], "122267") # Пылесосы авто -> Акумуляторні пилососи
        self.assertEqual(rules_9999["99992884069620"]["eva_id"], "119856") # Мікрофони -> Музичні інструменти
        self.assertEqual(rules_9999["99991429839245"]["eva_id"], "100954") # Столові прилади -> Столові прилади

        # Test unmappable electronics moved to NO_EVA_CATEGORY
        self.assertEqual(rules_9999["99993330400428"]["status"], "NO_EVA_CATEGORY") # Годинники SKMEI
        self.assertEqual(rules_9999["9999459200474"]["status"], "NO_EVA_CATEGORY")  # Портативні колонки
        self.assertEqual(rules_9999["99993813542800"]["status"], "NO_EVA_CATEGORY") # Радіоприймачі
        self.assertEqual(rules_9999["99991962343657"]["status"], "NO_EVA_CATEGORY") # FM модулятори
        self.assertEqual(rules_9999["99993144623691"]["status"], "NO_EVA_CATEGORY") # Відлякувачі

        # Test new virtual categories
        self.assertEqual(rules_9999["9999114012"]["eva_id"], "114012") # Камені для віскі
        self.assertEqual(rules_9999["9999104012"]["eva_id"], "104012") # Іграшки для котів
        self.assertEqual(rules_9999["9999121552"]["eva_id"], "121552") # Грилі електричні
        self.assertEqual(rules_9999["9999121273"]["eva_id"], "121273") # Сушарки для одягу
        self.assertEqual(rules_9999["9999121279"]["eva_id"], "121279") # Портативні дитячі принтери
        self.assertEqual(rules_9999["9999122279"]["eva_id"], "122279") # Набори для пікніка
        self.assertEqual(rules_9999["9999121556"]["eva_id"], "121556") # Морозивниці
        self.assertEqual(rules_9999["9999102254"]["eva_id"], "102254") # Гаджети для догляду за обличчям
        self.assertEqual(rules_9999["9999113805"]["eva_id"], "113805") # Набори для бару
        self.assertEqual(rules_9999["9999102253"]["eva_id"], "102253") # Нічник
        self.assertEqual(rules_9999["9999122278"]["eva_id"], "122278") # Туристичні ножі
        self.assertEqual(rules_9999["9999122875"]["eva_id"], "122875") # Інша дрібна техніка
        self.assertEqual(rules_9999["9999100911"]["eva_id"], "100911") # Харчові контейнери
        self.assertEqual(rules_9999["9999120714"]["eva_id"], "120714") # Іграшкова зброя
        self.assertEqual(rules_9999["9999122925"]["eva_id"], "122925") # Портативний душ
        self.assertEqual(rules_9999["9999122725"]["eva_id"], "122725") # Смарт-брелоки
        self.assertEqual(rules_9999["9999105305"]["eva_id"], "120703") # Треки та автодроми -> Іграшкові машинки та техніка
        self.assertEqual(rules_9999["9999118652"]["eva_id"], "118652") # Скребки та прилади для миття вікон

        # Test non-EVA categories
        for no_eva in ["99994183355383", "99992722838145", "99991339229095", "99991677174784"]:
            self.assertEqual(rules_9999[no_eva]["status"], "NO_EVA_CATEGORY")
            self.assertEqual(rules_9999[no_eva]["eva_id"], "")

    def test_supplier_9999_category_resolver(self):
        """WebSklad fallback resolver must map products to correct virtual categories."""
        from masterevaxml import resolve_supplier_9999_category

        self.assertEqual(resolve_supplier_9999_category("Камені для віскі Whiskey Stones 9 шт"), "9999114012")
        self.assertEqual(resolve_supplier_9999_category("Інтерактивна іграшка для котика трекбол з м'ячиком"), "9999104012")
        self.assertEqual(resolve_supplier_9999_category("Контактний гриль електричний RAF"), "9999121552")
        self.assertEqual(resolve_supplier_9999_category("Сушарка для одягу підвісна електрична"), "9999121273")
        self.assertEqual(resolve_supplier_9999_category("Портативний міні термопринтер для телефону"), "9999121279")
        self.assertEqual(resolve_supplier_9999_category("Набір для пікніка Camping Casual на 4 персони"), "9999122279")
        self.assertEqual(resolve_supplier_9999_category("Автоматична морозивниця Camry для десертів"), "9999121556")
        self.assertEqual(resolve_supplier_9999_category("Косметологічна LED-маска для омолодження шкіри обличчя"), "9999102254")
        self.assertEqual(resolve_supplier_9999_category("Алкогольна рулетка з чарками Casino Night"), "9999113805")
        self.assertEqual(resolve_supplier_9999_category("Електрична мухобойка пастка 3 в 1 з УФ-лампою"), "999999999")
        self.assertEqual(resolve_supplier_9999_category("Мультитул-ніж Leatherman кишеньковий"), "9999122278")
        self.assertEqual(resolve_supplier_9999_category("Апарат для приготування цукрової солодкої вати"), "9999122875")
        self.assertEqual(resolve_supplier_9999_category("Набір сталевих судочків з кришками"), "9999100911")
        self.assertEqual(resolve_supplier_9999_category("Дитячий кулемет з мильними бульбашками Gatling"), "9999120714")
        self.assertEqual(resolve_supplier_9999_category("Лійка 4в1 масажна душова лійка з фільтром"), "9999122925")

        # Newly refined resolution rules
        self.assertEqual(resolve_supplier_9999_category("Портативний смарт-проєктор 4K Ultra HD SMART"), "999999999")
        self.assertEqual(resolve_supplier_9999_category("Надувний диван-трансформер розкладний для відпочинку"), "9999121883")
        self.assertEqual(resolve_supplier_9999_category("Шоколадний фонтан Camry для свят"), "9999122875")
        self.assertEqual(resolve_supplier_9999_category("GPS трекер для ключів GF-07 sim"), "9999122725")
        self.assertEqual(resolve_supplier_9999_category("Бездротовий розумний дверний дзвінок з камерою"), "999999999")
        self.assertEqual(resolve_supplier_9999_category("Автомобільний трек ремонт дороги 345 деталей"), "9999105305")
        self.assertEqual(resolve_supplier_9999_category("Щітка магнітна для миття скла Doublefaced Glass Clean"), "9999118652")

        # Unknown / non-matching product
        self.assertEqual(resolve_supplier_9999_category("Перфоратор бочковий Grand ПЕ-1900"), "999999999")

    def test_supplier_9999_virtual_categories_protected(self):
        """Virtual categories of 9999 must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_9999_VIRTUAL_CATEGORIES
        for v_id in _SUPPLIER_9999_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False))
            self.assertFalse(is_thin_category(v_id, 0, is_parent=False))

    def test_supplier_1100_category_mapping_integrity(self):
        """Supplier 1100 (Forus) must have complete, verified category mapping under EVA."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()

        rules_1100 = {k: v for k, v in mapping.items() if str(k).startswith("1100") and k != "1100"}
        self.assertGreaterEqual(len(rules_1100), 369, f"Supplier 1100 must have >= 369 rules, got {len(rules_1100)}")

        # Verify critical base categories
        self.assertEqual(rules_1100["1100007108"]["eva_id"], "100943")  # Оригінальні чашки та кружки -> Чашки
        self.assertEqual(rules_1100["110000791"]["eva_id"], "100879")   # Подушки інтер'єрні -> Подушка
        self.assertEqual(rules_1100["1100007170"]["eva_id"], "100890")  # Прикольні фартухи -> Фартух
        self.assertEqual(rules_1100["110000710"]["eva_id"], "101257")   # Косметички -> Косметички
        self.assertEqual(rules_1100["1100007265"]["eva_id"], "117952")  # Маски для сну -> Маски для сну
        self.assertEqual(rules_1100["1100007266"]["eva_id"], "104003")  # Домашні капці жіночі
        self.assertEqual(rules_1100["1100007133"]["eva_id"], "122918")  # Жіночі сумки
        self.assertEqual(rules_1100["1100007135"]["eva_id"], "122020")  # Рюкзаки
        self.assertEqual(rules_1100["1100007130"]["eva_id"], "121869")  # Оригінальні скарбнички -> Скарбнички
        self.assertEqual(rules_1100["110000775"]["eva_id"], "112153")   # Фоторамки
        self.assertEqual(rules_1100["1100007104"]["eva_id"], "112356")  # Світлодіодні гірлянди
        self.assertEqual(rules_1100["1100007380"]["eva_id"], "112112")  # Металеві таблички
        self.assertEqual(rules_1100["1100007310"]["eva_id"], "104207")  # Настільні ігри
        self.assertEqual(rules_1100["1100007329"]["eva_id"], "100289")  # Піжами кігурумі -> Піжами жіночі
        self.assertEqual(rules_1100["1100007318"]["eva_id"], "113707")  # Форми для яєць -> Форми
        self.assertEqual(rules_1100["110000776"]["eva_id"], "118709")   # Все для ванни -> Набори для ванної кімнати
        self.assertEqual(rules_1100["1100007289"]["eva_id"], "118709")  # Ванні приналежності -> Набори для ванної кімнати
        self.assertEqual(rules_1100["1100007184"]["eva_id"], "101564")  # Гребінці для волосся
        self.assertEqual(rules_1100["1100007373"]["eva_id"], "100946")  # Склянки для віскі
        self.assertEqual(rules_1100["1100007384"]["eva_id"], "100292")  # Футболки
        self.assertEqual(rules_1100["1100007403"]["eva_id"], "100292")  # Парні футболки
        self.assertEqual(rules_1100["1100007404"]["eva_id"], "122945")  # Труси чоловічі
        self.assertEqual(rules_1100["1100007123"]["eva_id"], "123035")  # Вкусные подарки -> Жувальні цукерки
        self.assertEqual(rules_1100["1100007237"]["eva_id"], "123035")  # Печенье с предсказаниями -> Жувальні цукерки
        self.assertEqual(rules_1100["1100007272"]["eva_id"], "121896")  # Шлемы для пива -> Карнавальні костюми
        self.assertEqual(rules_1100["1100007296"]["status"], "NO_EVA_CATEGORY")  # Солом'яні капелюхи -> NO_EVA_CATEGORY
        self.assertEqual(rules_1100["110000720"]["eva_id"], "102253")   # Будильники -> Нічник
        self.assertEqual(rules_1100["110000790"]["status"], "NO_EVA_CATEGORY")   # Настенные часы -> поза EVA
        self.assertEqual(rules_1100["1100007206"]["status"], "NO_EVA_CATEGORY")  # Будильники -> NO_EVA_CATEGORY
        self.assertEqual(rules_1100["1100007346"]["eva_id"], "112107")  # Часы в Обратную сторону -> Панно та барельєфи
        self.assertEqual(rules_1100["1100007362"]["status"], "NO_EVA_CATEGORY")  # Настольные Часы -> поза EVA

        # Test empty non-EVA categories
        for no_eva_id in ["11001", "11002", "11004", "11007", "110011"]:
            self.assertEqual(rules_1100[no_eva_id]["status"], "NO_EVA_CATEGORY")
            self.assertEqual(rules_1100[no_eva_id]["eva_id"], "")

    def test_supplier_1100_category_resolver(self):
        """Test keyword-based resolver for Supplier 1100 umbrella and composite categories."""
        from masterevaxml import resolve_supplier_1100_category

        # Kitchen utensils & knives
        self.assertEqual(resolve_supplier_1100_category("Магнітна рейка для ножів 38 см", orig_cat="00722"), "1100104063")
        self.assertEqual(resolve_supplier_1100_category("Ніж кухонний шеф 20 см", orig_cat="00722"), "1100101013")
        self.assertEqual(resolve_supplier_1100_category("Набір ножів кухонних 6 предметів", orig_cat="00722"), "1100101097")
        self.assertEqual(resolve_supplier_1100_category("Ножиці кухонні багатофункціональні", orig_cat="007268"), "1100100996")
        self.assertEqual(resolve_supplier_1100_category("Дошка обробна бамбукова", orig_cat="00722"), "1100100984")
        self.assertEqual(resolve_supplier_1100_category("Тертка багатофункціональна 4в1", orig_cat="007268"), "1100105454")
        self.assertEqual(resolve_supplier_1100_category("Кухарська лопатка силіконова", orig_cat="007268"), "1100113657")
        self.assertEqual(resolve_supplier_1100_category("Набір силіконових кришок 6 шт", orig_cat="007268"), "1100100995")
        self.assertEqual(resolve_supplier_1100_category("Силіконові форми для випікання пасок (3шт.)", orig_cat="99999"), "1100114003")
        self.assertEqual(resolve_supplier_1100_category("Набір посуду похідний Cooking Set DS-301", orig_cat="99999"), "1100113858")
        self.assertEqual(resolve_supplier_1100_category("Губка для мытья посуды серая Облако", orig_cat="007364"), "1100101136")

        # Barware & drinks
        self.assertEqual(resolve_supplier_1100_category("Чашка керамічна Закохане ведмежа", orig_cat="99999"), "1100100943")
        self.assertEqual(resolve_supplier_1100_category("Набор кружек Веселые Коты", orig_cat="007108"), "1100100943")
        self.assertEqual(resolve_supplier_1100_category("Камені для віскі Whiskey Stones 9 шт", orig_cat="007138"), "1100114012")
        self.assertEqual(resolve_supplier_1100_category("Термос металевий з ситечком 500 мл", orig_cat="007132"), "1100113755")
        self.assertEqual(resolve_supplier_1100_category("Фляга велика сувенірна в шкіряному чохлі", orig_cat="00785"), "1100113805")

        # Home, decor, bathroom
        self.assertEqual(resolve_supplier_1100_category("Голографічний зоряний проектор нічник", orig_cat="99999"), "1100102253")
        self.assertEqual(resolve_supplier_1100_category("Світлодіодна гірлянда роса 10 м", orig_cat="007104"), "1100112356")
        self.assertEqual(resolve_supplier_1100_category("Панно декор картини на стіну квітуче кохання", orig_cat="99999"), "1100112107")
        self.assertEqual(resolve_supplier_1100_category("Скретч карта Discovery Maps Europe на английском", orig_cat="007159"), "1100112102")
        self.assertEqual(resolve_supplier_1100_category("Кошик для білизни та іграшок", orig_cat="99999"), "1100104205")
        self.assertEqual(resolve_supplier_1100_category("Ваза керамічна Ginger рожева", orig_cat="99999"), "1100104309")
        self.assertEqual(resolve_supplier_1100_category("Шторка для ванної кімнати водонепроникна", orig_cat="00776"), "1100118709")
        self.assertEqual(resolve_supplier_1100_category("Дозатор для рідкого мила сенсорний", orig_cat="00776"), "1100118705")

        # Beauty, health, gadgets, apparel
        self.assertEqual(resolve_supplier_1100_category("Маска для сну з охолоджуючим гелем", orig_cat="007265"), "1100117952")
        self.assertEqual(resolve_supplier_1100_category("Електричний вібромасажер ударний", orig_cat="00721"), "1100116273")
        self.assertEqual(resolve_supplier_1100_category("Вакуумний очищувач пор для обличчя", orig_cat="00721"), "1100104266")
        self.assertEqual(resolve_supplier_1100_category("Бездротовий зарядний пристрій Fast Charge", orig_cat="00787"), "1100122716")
        self.assertEqual(resolve_supplier_1100_category("Тримач для смартфона на торпеду авто", orig_cat="00714"), "1100117906")
        self.assertEqual(resolve_supplier_1100_category("Машинка для снятия катышков YX 5880", orig_cat="007394"), "1100104404")
        self.assertEqual(resolve_supplier_1100_category("Расческа для волос браш Hair brush", orig_cat="007184"), "1100101564")
        self.assertEqual(resolve_supplier_1100_category("Футболка универсальная женская мужская Linkin park", orig_cat="007384"), "1100100292")
        self.assertEqual(resolve_supplier_1100_category("Трусы Мне встать?", orig_cat="007404"), "1100122945")
        self.assertEqual(resolve_supplier_1100_category("Набор Кремов Для Рук 5в1 One Spring", orig_cat="007"), "1100115053")

        # Games, sweets & outdoor
        self.assertEqual(resolve_supplier_1100_category("Покерний набір на 100 фішок у жерстяній коробці", orig_cat="99999"), "1100104207")
        self.assertEqual(resolve_supplier_1100_category("Гра кубики камасутра для дорослих 18+", orig_cat="007208"), "1100112560")
        self.assertEqual(resolve_supplier_1100_category("Карнавальний костюм Діда Мороза з бородою", orig_cat="007328"), "1100121896")
        self.assertEqual(resolve_supplier_1100_category("Сладкая доза Для страсти", orig_cat="007123"), "1100123035")
        self.assertEqual(resolve_supplier_1100_category("Шезлонг складной для пляжа Розовые Фламинго", orig_cat="00765"), "1100121883")
        self.assertEqual(resolve_supplier_1100_category("Доска для отжиманий складная с упорами", orig_cat="00717"), "1100115804")

    def test_supplier_1100_virtual_categories_protected(self):
        """Virtual categories of 1100 must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_1100_VIRTUAL_CATEGORIES
        self.assertGreaterEqual(len(_SUPPLIER_1100_VIRTUAL_CATEGORIES), 144, "1100 must have >= 144 virtual categories")
        for v_id in _SUPPLIER_1100_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False))
            self.assertFalse(is_thin_category(v_id, 0, is_parent=False))


    def test_supplier_3333_category_mapping_integrity(self):
        """Supplier 3333 (Lugi) must have complete, verified category mapping under EVA."""
        from masterevaxml import load_eva_category_mapping
        mapping = load_eva_category_mapping()

        rules_3333 = {k: v for k, v in mapping.items() if str(k).startswith("3333") and k != "3333"}
        self.assertGreaterEqual(len(rules_3333), 267, f"Supplier 3333 must have >= 267 rules, got {len(rules_3333)}")

        # Verify critical corrected categories
        self.assertEqual(rules_3333["3333149"]["eva_id"], "122926")  # Палатки -> Намети й аксесуари (not child toilet stool!)
        self.assertEqual(rules_3333["333316"]["eva_id"], "104152")   # Машинки для стрижки -> Машинки для стрижки (not toy cars!)
        self.assertEqual(rules_3333["333397"]["eva_id"], "122875")   # Весы кухонные -> Інша дрібна техніка (not bathroom scales!)
        self.assertEqual(rules_3333["333366"]["eva_id"], "100967")   # Сервизы -> Столові сервізи (not oven mitts!)
        self.assertEqual(rules_3333["333349"]["eva_id"], "101094")   # Наборы кухонных ножей та лопаток -> Набір кухонного приладдя
        self.assertEqual(rules_3333["333357"]["eva_id"], "100943")   # Чашки -> Чашки
        self.assertEqual(rules_3333["333363"]["eva_id"], "113857")   # Кастрюли -> Каструлі, ковші
        self.assertEqual(rules_3333["3333273"]["eva_id"], "112103")  # Коврики -> Килими
        self.assertEqual(rules_3333["3333265"]["eva_id"], "101714")  # Хозяйственные товары -> Швабри
        self.assertEqual(rules_3333["3333128"]["eva_id"], "104056")  # Органайзеры -> Органайзери для зберігання
        self.assertEqual(rules_3333["3333145"]["eva_id"], "122706")  # Смарт часы -> Смарт-годинники
        self.assertEqual(rules_3333["333347"]["eva_id"], "101077")   # Наборы для специй -> Приладдя для спецій
        self.assertEqual(rules_3333["333342"]["eva_id"], "113755")   # Термосы для детей -> Термоси та термокухлі
        self.assertEqual(rules_3333["3333326"]["eva_id"], "100952")  # Подносы -> Підноси
        self.assertEqual(rules_3333["333331"]["status"], "NO_EVA_CATEGORY")   # Настінні годинники
        self.assertEqual(rules_3333["3333100"]["status"], "NO_EVA_CATEGORY")  # Камера спостереження

    def test_supplier_3333_category_resolver(self):
        """Test keyword-based resolver for Supplier 3333 composite categories."""
        from masterevaxml import resolve_supplier_3333_category

        # Table placemats vs floor mats in 273
        self.assertEqual(
            resolve_supplier_3333_category("Сервірувальні серветки з бамбука під тарілки", "", "", "273"),
            "3333_v1"
        )
        self.assertEqual(
            resolve_supplier_3333_category("Килимок для ванної кімнати на присосках", "", "", "273"),
            "3333273"
        )

        # Cleaning accessories vs mops in 265
        self.assertEqual(
            resolve_supplier_3333_category("Скребок для миття скла та вікон", "", "", "265"),
            "3333_v2"
        )
        self.assertEqual(
            resolve_supplier_3333_category("Комплект совок та щітка для сміття", "", "", "265"),
            "3333_v3"
        )
        self.assertEqual(
            resolve_supplier_3333_category("Швабра з віджимом з мікрофібри", "", "", "265"),
            "3333265"
        )

        # Jewelry boxes in organizers 128
        self.assertEqual(
            resolve_supplier_3333_category("Скринька для прикрас з еко шкіри 2 яруси", "", "", "128"),
            "3333_v4"
        )
        self.assertEqual(
            resolve_supplier_3333_category("Шафа для взуття портативна пластикова", "", "", "128"),
            "3333128"
        )

        # Cookware sets in pots 63
        self.assertEqual(
            resolve_supplier_3333_category("Набір посуду для приготування 12 предметів", "", "", "63"),
            "3333_v5"
        )
        self.assertEqual(
            resolve_supplier_3333_category("Каструля емальована 2 літри", "", "", "63"),
            "333363"
        )

        # Cheese boards in dishes 182
        self.assertEqual(
            resolve_supplier_3333_category("Набір для нарізки сиру з ножами", "", "", "182"),
            "3333_v6"
        )
        self.assertEqual(
            resolve_supplier_3333_category("Блюдо сервірувальне порцелянове", "", "", "182"),
            "3333182"
        )

    def test_supplier_3333_virtual_categories_protected(self):
        """Supplier 3333 virtual categories must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_3333_VIRTUAL_CATEGORIES
        self.assertEqual(len(_SUPPLIER_3333_VIRTUAL_CATEGORIES), 6)
        for v_id in _SUPPLIER_3333_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 0), f"Virtual category {v_id} must not be thin")


    def test_supplier_4444_category_mapping_integrity(self):
        """Supplier 4444 (Dropom) must have complete, verified category mapping under EVA."""
        from masterevaxml import load_eva_category_mapping
        import json
        mapping = load_eva_category_mapping()

        rules_4444 = {k: v for k, v in mapping.items() if str(k).startswith("4444")}
        self.assertGreaterEqual(len(rules_4444), 630, f"Supplier 4444 must have >= 630 mapped rules, got {len(rules_4444)}")

        # Verify against eva_sheet_cache.json
        cache_path = os.path.join(os.path.dirname(__file__), '..', 'scratch', 'eva_sheet_cache.json')
        if os.path.exists(cache_path):
            with open(cache_path, 'r', encoding='utf-8') as f:
                valid_leaf_ids = {item['id'] for item in json.load(f)}
            for cid, info in rules_4444.items():
                if info.get('status') == 'MAPPED':
                    eva_id = info.get('eva_id', '')
                    self.assertIn(eva_id, valid_leaf_ids, f"Category {cid} maps to invalid leaf {eva_id}")

        # Verify key mapped categories
        self.assertEqual(rules_4444["4444133276351"]["eva_id"], "112356")  # Гірлянди -> Світлодіодні гірлянди
        self.assertEqual(rules_4444["4444133276089"]["eva_id"], "104152")  # Машинки для стрижки
        self.assertEqual(rules_4444["4444133276228"]["eva_id"], "121456")  # Блендери
        self.assertEqual(rules_4444["4444133276239"]["eva_id"], "122255")  # Вентилятори
        self.assertEqual(rules_4444["4444133276345"]["eva_id"], "116270")  # Ліхтарі
        self.assertEqual(rules_4444["4444133276090"]["eva_id"], "122717")  # Навушники
        self.assertEqual(rules_4444["4444133276179"]["eva_id"], "122876")  # Фени для волосся
        self.assertEqual(rules_4444["4444133276282"]["eva_id"], "104116")  # Плойки та стайлери
        self.assertEqual(rules_4444["4444133276191"]["eva_id"], "105752")  # Радіокеровані іграшки
        self.assertEqual(rules_4444["4444133276192"]["eva_id"], "101231")  # М'які іграшки
        self.assertEqual(rules_4444["4444133276214"]["eva_id"], "100879")  # Подушки
        self.assertEqual(rules_4444["4444133276215"]["eva_id"], "100877")  # Пледи
        self.assertEqual(rules_4444["4444133276216"]["eva_id"], "100882")  # Покривала
        self.assertEqual(rules_4444["4444133276180"]["eva_id"], "116273")  # Масажери

    def test_supplier_4444_category_resolver(self):
        """Supplier 4444 resolver must correctly classify composite category offers."""
        from masterevaxml import resolve_supplier_4444_category

        # 1. Composite category 132827487
        self.assertEqual(
            resolve_supplier_4444_category("Бездротовий пилосос для прибирання дому 80Вт", "", "", "132827487"),
            "4444_v22"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Професійний фен для волосся 6000 Вт Mozer MZ 3100", "", "", "132827487"),
            "4444_v13"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Плойка для волосся афро плойка 9 мм Geemy GM 2825", "", "", "132827487"),
            "4444_v14"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Машинка для стрижки волосся та бороди 2в1 Gemei GM-657", "", "", "132827487"),
            "4444_v15"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Блендер занурювальний 4в1 RAINBERG RB 6211 1200Вт", "", "", "132827487"),
            "4444_v17"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Електрична м'ясорубка із соковижималкою BITEK BT-3700", "", "", "132827487"),
            "4444_v18"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Контактний електрогриль з лотком для жиру 2000Вт", "", "", "132827487"),
            "4444_v19"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Крапельна кавоварка 1200Вт Top Kitchen TK00220", "", "", "132827487"),
            "4444_v4"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Портативний масажер Fascial Gun KH-320", "", "", "132827487"),
            "4444_v30"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Нічник Безкінечні тюльпани від USB", "", "", "132827487"),
            "4444_v20"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Смарт годинник з функцією дзвінків XO M10", "", "", "132827487"),
            "4444_v27"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Дитяча м'яка іграшка Гусь 110 см", "", "", "132827487"),
            "4444_v29"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Електрична грілка для ніг від USB", "", "", "132827487"),
            "4444119353"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Вішалка для одягу підлогова на 2 яруси", "", "", "132827487"),
            "4444_v26"
        )

        # 2. Steamers vs steam cleaners vs lint removers in 133276236
        self.assertEqual(
            resolve_supplier_4444_category("Відпарювач для одягу 1500Вт SOKANY SK-3050", "", "", "133276236"),
            "4444_v1"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Ручний пароочисник на 350мл Steam Cleaner DF-A001", "", "", "133276236"),
            "4444_v2"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Машинка від катишків акумуляторна Lint Remover M5", "", "", "133276236"),
            "4444_v3"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Парова праска з керамічним покриттям 2200 Вт", "", "", "133276236"),
            "4444133276236"
        )

        # 3. Coffee makers vs grinders in 133276231
        self.assertEqual(
            resolve_supplier_4444_category("Кавомолка електрична RAF-7113 150Вт", "", "", "133276231"),
            "4444_v5"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Капельна кавоварка 650Вт SOKANY SK-125", "", "", "133276231"),
            "4444_v4"
        )

        # 4. Thermoses vs kettles in 148240778
        self.assertEqual(
            resolve_supplier_4444_category("Вакуумний термос 2л із датчиком температури", "", "", "148240778"),
            "4444_v6"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Електрочайник скляний 1,8 л 1800Вт", "", "", "148240778"),
            "4444148240778"
        )

        # 5. Fallback 99999 routing
        self.assertEqual(
            resolve_supplier_4444_category("Аерофритюрниця на 6л 2800Вт Hoffmans", "", "", "99999"),
            "4444110861"
        )

        # 6. New virtual category routing
        self.assertEqual(
            resolve_supplier_4444_category("Пластиковий ланч-бокс + столові прибори на 1л", "", "", "132827487"),
            "4444_v31"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Герметичний харчовий контейнер Fresh 1,2 л", "", "", "133276111"),
            "4444_v31"
        )
        self.assertEqual(
            resolve_supplier_4444_category("3D ручка принтер від мережі +3 стержня", "", "", "133276073"),
            "4444_v32"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Дитячий набір косметичний Fashion Girl", "", "", "133276073"),
            "4444_v33"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Сушарка для овочів та фруктів 5 ярусів", "", "", "133276074"),
            "4444_v34"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Електрична сушарка для взуття з регулюванням", "", "", "133276118"),
            "4444_v35"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Баночний воскоплав з терморегулятором ProWax 200", "", "", "133276069"),
            "4444_v36"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Дитячий ігровий манеж, 120х75см, Сірий", "", "", "132827487"),
            "4444_v37"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Тостер на 4 відділення 1300Вт RAF R.505", "", "", "133276117"),
            "4444_v38"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Кухонний комбайн 5в1 Domotec R-6676B", "", "", "133276117"),
            "4444_v39"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Електрична пароварка триярусна 1200Вт RAF R.5238", "", "", "132827487"),
            "4444_v40"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Відро для сміття з імітацією плетіння 18,5*21см", "", "", "132827487"),
            "4444_v41"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Музична боксерська гра з підсвічуванням TS-5555", "", "", "132827487"),
            "4444_v42"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Силіконова сумка-гаманець Лабубу 17х14х4см", "", "", "133276073"),
            "4444_v43"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Коригувальний боді з утяжкою 3XL", "", "", "133276122"),
            "4444_v44"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Чоловіча куртка з підігрівом від USB", "", "", "133276122"),
            "4444_v45"
        )
        self.assertEqual(
            resolve_supplier_4444_category("Велотренажер механічний Vel-02", "", "", "133276106"),
            "4444_v46"
        )

    def test_supplier_4444_virtual_categories_protected(self):
        """Supplier 4444 virtual categories must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_4444_VIRTUAL_CATEGORIES
        self.assertEqual(len(_SUPPLIER_4444_VIRTUAL_CATEGORIES), 113)
        for v_id in _SUPPLIER_4444_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 0), f"Virtual category {v_id} must not be thin")

    def test_supplier_kievopt_category_mapping_integrity(self):
        """Supplier kievopt must have complete, verified category mapping under EVA (824 rules)."""
        import csv
        import json
        import os

        csv_path = os.path.join(os.path.dirname(__file__), '..', 'docs', 'eva_category_mapping.csv')
        rules_kievopt = {}
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for r in reader:
                if r.get('supplier') == 'kievopt':
                    rules_kievopt[r['cat_id']] = r

        base_kievopt = {k: v for k, v in rules_kievopt.items() if not k.startswith('kievopt_v')}
        self.assertEqual(len(base_kievopt), 824, f"Supplier kievopt must have exactly 824 base rules, got {len(base_kievopt)}")
        self.assertGreaterEqual(len(rules_kievopt), 950)

        # Verify leaf node validity against eva_sheet_cache.json
        cache_path = os.path.join(os.path.dirname(__file__), '..', 'scratch', 'eva_sheet_cache.json')
        if os.path.exists(cache_path):
            with open(cache_path, 'r', encoding='utf-8') as f:
                valid_leaf_ids = {item['id'] for item in json.load(f)}
            for cid, info in rules_kievopt.items():
                if info.get('status') == 'MAPPED':
                    eva_id = info.get('eva_id', '')
                    self.assertIn(eva_id, valid_leaf_ids, f"Kievopt category {cid} maps to invalid leaf {eva_id}")

        # Verify key mapped categories
        self.assertEqual(rules_kievopt['1082']['eva_id'], '122715')   # Чехлы для мобильных телефонов
        self.assertEqual(rules_kievopt['4615']['eva_id'], '105310')   # Картины по номерам
        self.assertEqual(rules_kievopt['1425']['eva_id'], '104207')   # Настольные игры
        self.assertEqual(rules_kievopt['1419']['eva_id'], '105338')   # Конструкторы
        self.assertEqual(rules_kievopt['1424']['eva_id'], '101231')   # Мягкие игрушки
        self.assertEqual(rules_kievopt['1435']['eva_id'], '101241')   # Подгузники и пеленки
        self.assertEqual(rules_kievopt['1092']['status'], 'NO_EVA_CATEGORY')   # Провідні навушники поза EVA (BT у kievopt_v122717)
        self.assertEqual(rules_kievopt['kievopt_v122717']['eva_id'], '122717')   # Bluetooth-гарнітури
        self.assertEqual(rules_kievopt['1300']['eva_id'], '122876')   # Фены
        self.assertEqual(rules_kievopt['1288']['eva_id'], '121458')   # Электрочайники
        self.assertEqual(rules_kievopt['1060']['status'], 'NO_EVA_CATEGORY')   # Блоки питания для ноутбуков (поза каталогом EVA)
        self.assertEqual(rules_kievopt['4193']['eva_id'], '100933')   # Сковородки - NEW!
        self.assertEqual(rules_kievopt['6583']['eva_id'], '120713')   # Шарики для сухого бассейна

        self.assertEqual(rules_kievopt['1079']['eva_id'], '119658')   # Аккумуляторы внешние (PowerBank)
        self.assertEqual(rules_kievopt['1445']['eva_id'], '116265')   # Детские электромобили
        self.assertEqual(rules_kievopt['1968']['eva_id'], '116266')   # Роликовые коньки
        self.assertEqual(rules_kievopt['1446']['eva_id'], '116267')   # Скутеры (самокати)
        self.assertEqual(rules_kievopt['2102']['eva_id'], '122918')   # Женские сумки
        self.assertEqual(rules_kievopt['4915']['eva_id'], '111752')   # Поясна сумка (бананка)
        self.assertEqual(rules_kievopt['2754']['eva_id'], '100876')   # Электропростыни, одеяла -> Ковдри
        self.assertEqual(rules_kievopt['1907']['eva_id'], '107703')   # Дорожная сумка
        self.assertEqual(rules_kievopt['1973']['eva_id'], '119354')   # Рюкзак-переноска
        self.assertEqual(rules_kievopt['5318']['eva_id'], '104015')   # Сухой корм для собак
        self.assertEqual(rules_kievopt['5344']['eva_id'], '104009')   # Сухой корм для котов
        self.assertEqual(rules_kievopt['5418']['eva_id'], '104026')   # Игрушки для собак
        self.assertEqual(rules_kievopt['5417']['eva_id'], '104012')   # Игрушки для кошек
        self.assertEqual(rules_kievopt['5352']['eva_id'], '104208')   # Подгузники для животных -> Пелюшки для собак

        # Verify refined categories (laundry gel, knife sets, balls, sledges, bottles, flasks)
        self.assertEqual(rules_kievopt['1506']['eva_id'], '100574')   # Жидкий порошок -> Гель для прання
        self.assertEqual(rules_kievopt['4194']['eva_id'], '101097')   # Ножи и наборы -> Набори ножів
        self.assertEqual(rules_kievopt['1448']['eva_id'], '121881')   # Мячи -> М'ячі для командних ігор
        self.assertEqual(rules_kievopt['6529']['eva_id'], '113152')   # Мячи для фитнеса -> Фітнес м'ячі
        self.assertEqual(rules_kievopt['1449']['eva_id'], '105952')   # Санки -> Ігри для вулиці
        self.assertEqual(rules_kievopt['1969']['eva_id'], '100919')   # Бутылка для воды -> Пляшки для води
        self.assertEqual(rules_kievopt['4097']['eva_id'], '100943')   # Чашки керамічні/скляні -> Чашки

        # Verify non-EVA IT peripherals / projectors properly set to NO_EVA_CATEGORY (50-group audit)
        self.assertEqual(rules_kievopt['1198']['status'], 'NO_EVA_CATEGORY')   # Мышки
        self.assertEqual(rules_kievopt['1197']['status'], 'NO_EVA_CATEGORY')   # Клавиатуры
        self.assertEqual(rules_kievopt['1180']['status'], 'NO_EVA_CATEGORY')   # USB Flash
        self.assertEqual(rules_kievopt['1090']['status'], 'NO_EVA_CATEGORY')   # Акустические системы
        self.assertEqual(rules_kievopt['1149']['status'], 'NO_EVA_CATEGORY')   # Коврики для мыши
        self.assertEqual(rules_kievopt['1032']['status'], 'NO_EVA_CATEGORY')   # Проекторы

        # Verify legitimate NO_EVA_CATEGORY rules for IT components / consumables
        self.assertEqual(rules_kievopt['1215']['status'], 'NO_EVA_CATEGORY')  # Картриджи
        self.assertEqual(rules_kievopt['1218']['status'], 'NO_EVA_CATEGORY')  # Чернила
        self.assertEqual(rules_kievopt['1100']['status'], 'NO_EVA_CATEGORY')  # Корпуса ПК
        self.assertEqual(rules_kievopt['1067']['status'], 'NO_EVA_CATEGORY')  # Внутренние SSD
        self.assertEqual(rules_kievopt['1096']['status'], 'NO_EVA_CATEGORY')  # Процессоры

    def test_supplier_yavshoke_category_mapping_integrity(self):
        """Supplier yavshoke must have complete, verified category mapping under EVA (1059 rules in 20 parts)."""
        import csv
        import json
        import os

        csv_path = os.path.join(os.path.dirname(__file__), '..', 'docs', 'eva_category_mapping.csv')
        rules_yav = {}
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for r in reader:
                if r.get('supplier') == 'yavshoke':
                    rules_yav[r['cat_id']] = r

        self.assertEqual(len(rules_yav), 1059, f"Supplier yavshoke must have exactly 1059 rules, got {len(rules_yav)}")

        # Verify leaf node validity against eva_compact_catalog.json
        catalog_path = os.path.join(os.path.dirname(__file__), '..', 'scratch', 'eva_compact_catalog.json')
        if os.path.exists(catalog_path):
            with open(catalog_path, 'r', encoding='utf-8') as f:
                valid_leaves = set(json.load(f).keys())
            for cid, info in rules_yav.items():
                if info.get('status') == 'MAPPED':
                    eva_id = info.get('eva_id', '')
                    self.assertIn(eva_id, valid_leaves, f"Yavshoke category {cid} maps to invalid leaf {eva_id}")

        # Verify top active mapped categories
        self.assertEqual(rules_yav['200014975']['eva_id'], '100933')  # Сковороды
        self.assertEqual(rules_yav['200014928']['eva_id'], '113857')  # Кастрюли по штучно
        self.assertEqual(rules_yav['200015041']['eva_id'], '100942')  # Тарелки и пиалы
        self.assertEqual(rules_yav['200014365']['eva_id'], '100943')  # Чашки и кружки
        self.assertEqual(rules_yav['200014792']['eva_id'], '100935')  # Бокалы и фужеры
        self.assertEqual(rules_yav['200014793']['eva_id'], '100946')  # Стаканы
        self.assertEqual(rules_yav['200014974']['eva_id'], '114003')  # Формы для выпечки и противни
        self.assertEqual(rules_yav['200014348']['eva_id'], '121458')  # Электрочайники
        self.assertEqual(rules_yav['200014877']['eva_id'], '101013')  # Кухонные ножи
        self.assertEqual(rules_yav['200013080']['eva_id'], '100957')  # Разделочные доски
        self.assertEqual(rules_yav['200013067']['eva_id'], '100911')  # Банки и ёмкости
        self.assertEqual(rules_yav['200042325']['eva_id'], '100360')  # Кигуруми детские

        # Verify home textile & bedding
        self.assertEqual(rules_yav['200013121']['eva_id'], '100875')  # Комплекты постельного белья
        self.assertEqual(rules_yav['200013114']['eva_id'], '100876')  # Одеяла
        self.assertEqual(rules_yav['200013118']['eva_id'], '119352')  # Электропростыни
        self.assertEqual(rules_yav['200010917']['eva_id'], '100373')  # Одеяла детские
        self.assertEqual(rules_yav['200013102']['eva_id'], '100363')  # Детское постельное белье

        # Verify rescued categories (umbrellas, confectionery, pet supplies, tech & apparel)
        self.assertEqual(rules_yav['200016943']['eva_id'], '100341')  # Зонты -> Парасолі
        self.assertEqual(rules_yav['200017506']['eva_id'], '113904')  # Кондитерские инструменты
        self.assertEqual(rules_yav['200042252']['eva_id'], '121893')  # Свитера и футболки для животных
        self.assertEqual(rules_yav['200042245']['eva_id'], '121898')  # Поводки, ошейники, шлейки
        self.assertEqual(rules_yav['200013459']['eva_id'], '122725')  # Мыши компьютерные -> Смарт-брелоки
        self.assertEqual(rules_yav['200014920']['eva_id'], '122853')  # Плиты кухонные -> Настільні плити
        self.assertEqual(rules_yav['200041485']['eva_id'], '100281')  # Женское белье -> Жіночі боді
        self.assertEqual(rules_yav['200042248']['eva_id'], '120010')  # Обувь для животных -> Одяг для собак

        # Verify legitimate NO_EVA_CATEGORY rules
        self.assertEqual(rules_yav['200042402']['status'], 'NO_EVA_CATEGORY')  # Худи 3D
        self.assertEqual(rules_yav['200026217']['status'], 'NO_EVA_CATEGORY')  # Товары для взрослых 18+
        self.assertEqual(rules_yav['200011012']['status'], 'NO_EVA_CATEGORY')  # Кобуры
        self.assertEqual(rules_yav['200042231']['status'], 'NO_EVA_CATEGORY')  # Военная форма
        self.assertEqual(rules_yav['200040863']['status'], 'NO_EVA_CATEGORY')  # Ролеты

    def test_supplier_1300_category_mapping_integrity(self):
        """Supplier 1300 (Sonechko) must have complete, verified category mapping under EVA (101 rules)."""
        csv_path = os.path.join(os.path.dirname(__file__), '..', 'docs', 'eva_category_mapping.csv')
        rules_1300 = {}
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for r in reader:
                if r.get('supplier') == '1300' and r.get('cat_id') != '1300':
                    rules_1300[r['cat_id']] = r

        self.assertGreaterEqual(len(rules_1300), 119, f"Supplier 1300 must have >= 119 rules, got {len(rules_1300)}")

        # Verify catch-all base categories are NO_EVA_CATEGORY after virtual extraction
        self.assertEqual(rules_1300['1300132409354']['status'], 'NO_EVA_CATEGORY')  # Товари для дому та саду
        self.assertEqual(rules_1300['1300132409358']['eva_id'], '112356')  # Сезонний товар -> Світлодіодні гірлянди
        self.assertEqual(rules_1300['1300132409363']['eva_id'], '119658')  # PowerBank -> Універсальні мобільні батареї
        self.assertEqual(rules_1300['1300132409364']['status'], 'NO_EVA_CATEGORY')  # Все для кухні
        self.assertEqual(rules_1300['1300132409365']['status'], 'NO_EVA_CATEGORY')  # Електроніка
        self.assertEqual(rules_1300['1300132412823']['status'], 'NO_EVA_CATEGORY')  # Дитячий світ -> карантин (валідні товари через роутер 1300)
        self.assertEqual(rules_1300['1300132413062']['status'], 'NO_EVA_CATEGORY')  # Спорт -> карантин (валідні товари через роутер 1300)

        # Verify legitimate unmapped base categories
        self.assertEqual(rules_1300['1300132409361']['status'], 'NO_EVA_CATEGORY')  # Мисливство та Рибалка
        self.assertEqual(rules_1300['1300132409362']['status'], 'NO_EVA_CATEGORY')  # Автотовари та важкий інструмент
        self.assertEqual(rules_1300['1300132409366']['status'], 'NO_EVA_CATEGORY')  # Ігрові девайси для ПК

        # Verify high-value virtual categories
        self.assertEqual(rules_1300['1300122876']['eva_id'], '122876')  # Фени та фени-щітки
        self.assertEqual(rules_1300['1300121456']['eva_id'], '121456')  # Блендери
        self.assertEqual(rules_1300['1300121458']['eva_id'], '121458')  # Електрочайники
        self.assertEqual(rules_1300['1300122868']['eva_id'], '122868')  # Аерофритюрниці
        self.assertEqual(rules_1300['1300122255']['eva_id'], '122255')  # Вентилятори
        self.assertEqual(rules_1300['1300110856']['eva_id'], '110856')  # Відпарювачі
        self.assertEqual(rules_1300['1300116270']['eva_id'], '116270')  # Ліхтарі

    def test_supplier_1300_category_resolver(self):
        """Verify that catch-all umbrella items of supplier 1300 resolve to accurate EVA categories."""
        from masterevaxml import resolve_supplier_1300_category

        # Beauty & Care
        self.assertEqual(resolve_supplier_1300_category("Професійний фен для волосся Gemei GM-1765"), "1300122876")
        self.assertEqual(resolve_supplier_1300_category("Плойка для волос Geemy GM 2815"), "1300104116")
        self.assertEqual(resolve_supplier_1300_category("Машинка для стрижки волосся VGR V-055"), "1300104152")
        self.assertEqual(resolve_supplier_1300_category("Електробритва чоловіча бездротова VGR V-326"), "1300104153")
        self.assertEqual(resolve_supplier_1300_category("Електрична зубна щітка Shuke SK-601 з 4 насадками"), "1300100833")
        self.assertEqual(resolve_supplier_1300_category("Спонж для макіяжу у футлярі Beauty Blender"), "1300101707")
        self.assertEqual(resolve_supplier_1300_category("Воскоплав баночний Pro-Wax 100"), "1300100820")
        self.assertEqual(resolve_supplier_1300_category("Фрезер для манікюру та педикюру Nail Master"), "1300103704")

        # Kitchen
        self.assertEqual(resolve_supplier_1300_category("Заглибний блендер 4в1 Zepline ZP-073 1500Вт"), "1300121456")
        self.assertEqual(resolve_supplier_1300_category("Скляний електрочайник Zepline ZP-991 2.0Л"), "1300121458")
        self.assertEqual(resolve_supplier_1300_category("Електрична м’ясорубка Rainberg RB-2271"), "1300122805")
        self.assertEqual(resolve_supplier_1300_category("Крапельна кавоварка Rainberg RB-613"), "1300121557")
        self.assertEqual(resolve_supplier_1300_category("Кавомолка електрична Crownberg CB-692"), "1300104068")
        self.assertEqual(resolve_supplier_1300_category("Аерофритюрниця мультипіч Zepline ZP-00343 на 13 л"), "1300110861")
        self.assertEqual(resolve_supplier_1300_category("Вакууматор для продуктів Freshpack Pro"), "1300121459")
        self.assertEqual(resolve_supplier_1300_category("Сковорода антипригарна алюмінієва 24 см"), "1300100933")
        self.assertEqual(resolve_supplier_1300_category("Набір каструль 12 предметів з нержавіючої сталі"), "1300113858")
        self.assertEqual(resolve_supplier_1300_category("Термос металевий харчовий 1 л"), "1300113755")

        # Home & Climate
        self.assertEqual(resolve_supplier_1300_category("Підлоговий вентилятор Rainberg RB-1801"), "1300122255")
        self.assertEqual(resolve_supplier_1300_category("Ручний відпарювач для одягу Hoffen"), "1300110856")
        self.assertEqual(resolve_supplier_1300_category("Машинка від катишків Gemei GM-230"), "1300104404")
        self.assertEqual(resolve_supplier_1300_category("Зволожувач повітря mini usb humidifier"), "1300104264")
        self.assertEqual(resolve_supplier_1300_category("Електрична сушарка для взуття"), "1300103352")
        self.assertEqual(resolve_supplier_1300_category("Світлодіодна гірлянда штора 3x3 м"), "1300112356")
        self.assertEqual(resolve_supplier_1300_category("Троянда в колбі з LED підсвічуванням нічник"), "1300102253")

        # Electronics & Gadgets
        self.assertEqual(resolve_supplier_1300_category("Power Bank Inkax 20000mAh"), "1300119658")
        self.assertEqual(resolve_supplier_1300_category("Бездротові Bluetooth навушники TWS F9"), "1300122717")
        self.assertEqual(resolve_supplier_1300_category("Смарт-годинник Smart Watch Series 8"), "1300122706")
        self.assertEqual(resolve_supplier_1300_category("Штатив трипод для смартфона Q515"), "1300117906")
        self.assertEqual(resolve_supplier_1300_category("Автомобільний бездротовий пилосос"), "1300122267")
        self.assertEqual(resolve_supplier_1300_category("Акумуляторний ліхтар світлодіодний"), "1300116270")

        # Sport & Kids
        self.assertEqual(resolve_supplier_1300_category("М'язовий масажер Fascial Gun"), "1300116273")
        self.assertEqual(resolve_supplier_1300_category("Дитячий магнітний конструктор 66 деталей"), "1300105338")
        self.assertEqual(resolve_supplier_1300_category("3D ручка акумуляторна з трафаретом"), "1300117854")

    def test_supplier_1300_virtual_categories_protected(self):
        """Supplier 1300 virtual categories must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_1300_VIRTUAL_CATEGORIES
        self.assertGreaterEqual(len(_SUPPLIER_1300_VIRTUAL_CATEGORIES), 102)
        for v_id in _SUPPLIER_1300_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False), f"Virtual category {v_id} was pruned by is_thin_category")

    def test_supplier_1400_category_mapping_integrity(self):
        """Verify that supplier 1400 (molli.com.ua) has complete category mapping for all 54 base + 22 virtual categories."""
        csv_path = os.path.join(os.path.dirname(__file__), "..", "docs", "eva_category_mapping.csv")
        rules_1400 = {}
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for r in reader:
                if r.get('supplier') == '1400' and r.get('cat_id') != '1400':
                    rules_1400[r['cat_id']] = r

        self.assertGreaterEqual(len(rules_1400), 79, f"Supplier 1400 must have >= 79 rules, got {len(rules_1400)}")

        # Verify key base categories
        self.assertEqual(rules_1400['1400273']['eva_id'], '101230')  # Куклы Реборн -> Ляльки
        self.assertEqual(rules_1400['1400219']['eva_id'], '105752')  # Радиоуправляемые -> Радіокеровані моделі
        self.assertEqual(rules_1400['1400296']['eva_id'], '101239')  # Коляски Для Кукол -> Аксесуари для ляльок та пупсів
        self.assertEqual(rules_1400['1400285']['status'], 'NO_EVA_CATEGORY')  # Караоке мікрофони/колонки -> NO_EVA_CATEGORY
        self.assertEqual(rules_1400['1400305']['eva_id'], '122717')  # Наушники Вкладыши -> Bluetooth-гарнітури
        self.assertEqual(rules_1400['1400311']['eva_id'], '102254')  # Массажеры Для Лица -> Гаджети для догляду за обличчям
        self.assertEqual(rules_1400['1400312']['eva_id'], '104266')  # Приборы Для Чистки Лица -> Очищувачі пор
        self.assertEqual(rules_1400['1400313']['eva_id'], '104270')  # Косметические Щетки Для Лица -> Щітки для обличчя
        self.assertEqual(rules_1400['1400316']['eva_id'], '100860')  # Ирригаторы -> Іригатори
        self.assertEqual(rules_1400['1400318']['eva_id'], '100833')  # Взрослые Зубные Щетки -> Електричні зубні щітки
        self.assertEqual(rules_1400['1400319']['eva_id'], '103052')  # Детские Зубные Щетки -> Дитячі електричні зубні щітки
        self.assertEqual(rules_1400['1400322']['eva_id'], '115403')  # Сумки и Переноски -> Переноски для котів
        self.assertEqual(rules_1400['1400323']['eva_id'], '106954')  # Манежи, Гамаки, Лежанки -> Лежанки для собак
        self.assertEqual(rules_1400['1400324']['eva_id'], '122867')  # Аксессуары Для Домашних Животных -> Посуд для собак
        self.assertEqual(rules_1400['1400340']['eva_id'], '120714')  # Гель Бластеры на Орбизах -> Іграшкова зброя
        self.assertEqual(rules_1400['1400341']['eva_id'], '120714')  # Водные Бластеры -> Іграшкова зброя
        self.assertEqual(rules_1400['1400344']['eva_id'], '100344')  # Брелоки -> Брелоки
        self.assertEqual(rules_1400['1400345']['eva_id'], '112110')  # Фигурки и Статуэтки -> Статуетки

        # Verify key virtual categories
        self.assertEqual(rules_1400['1400104264']['eva_id'], '104264')  # Зволожувач повітря
        self.assertEqual(rules_1400['1400105853']['eva_id'], '105853')  # Вазони та кашпо
        self.assertEqual(rules_1400['1400122725']['status'], 'NO_EVA_CATEGORY')  # Клавіатури та миші поза EVA
        self.assertEqual(rules_1400['1400119658']['eva_id'], '119658')  # Універсальні мобільні батареї
        self.assertEqual(rules_1400['1400112356']['eva_id'], '112356')  # Світлодіодні гірлянди
        self.assertEqual(rules_1400['1400116270']['eva_id'], '116270')  # Ліхтарі та аксесуари
        self.assertEqual(rules_1400['1400106110']['eva_id'], '106110')  # Інструменти для грумінгу собак
        self.assertEqual(rules_1400['1400108202']['eva_id'], '108202')  # Повідці для собак
        self.assertEqual(rules_1400['1400106109']['eva_id'], '106109')  # Переноски для собак
        self.assertEqual(rules_1400['1400106955']['eva_id'], '106955')  # Лежанки для котів
        self.assertEqual(rules_1400['1400100879']['eva_id'], '100879')  # Подушка
        self.assertEqual(rules_1400['1400105924']['eva_id'], '105924')  # Антистрес
        self.assertEqual(rules_1400['1400120703']['eva_id'], '120703')  # Іграшкові машинки та техніка (замість 1400105305)
        self.assertEqual(rules_1400['1400105952']['eva_id'], '105952')  # Ігри для вулиці (мильні бульбашки)
        self.assertEqual(rules_1400['1400101232']['eva_id'], '101232')  # Розвивальні килимки
        self.assertEqual(rules_1400['1400117856']['eva_id'], '117856')  # Бізіборди
        self.assertEqual(rules_1400['1400120713']['eva_id'], '120713')  # Іграшки для малюків

    def test_supplier_1400_category_resolver(self):
        """Verify that composite and umbrella items of supplier 1400 resolve to accurate EVA categories."""
        from masterevaxml import resolve_supplier_1400_category

        # 329: Умный дом routing
        self.assertEqual(resolve_supplier_1400_category("Ультразвуковой USB Увлажнитель Воздуха с LED Подсветкой", orig_cat="329"), "1400104264")
        self.assertEqual(resolve_supplier_1400_category("Милый Горшок Подставка Для Цветов Кашпо Малыш Грут", orig_cat="329"), "1400105853")
        self.assertEqual(resolve_supplier_1400_category("Беспроводная Клавиатура и Мышь Bluetooth с UA Раскладкой", orig_cat="329"), "1400329")
        self.assertEqual(resolve_supplier_1400_category("ЮСБ Хаб Разветвитель на 4 Порта USB 2.0", orig_cat="329"), "1400122718")
        self.assertEqual(resolve_supplier_1400_category("Портативная Зарядная Станция Беспроводная Повербанк", orig_cat="329"), "1400119658")
        self.assertEqual(resolve_supplier_1400_category("Гирлянда Для Сада на Солнечной Батарее Светильники 12 м", orig_cat="329"), "1400112356")
        self.assertEqual(resolve_supplier_1400_category("Садовый Фонарь на Солнечной Батарее Уличный LED-светильник", orig_cat="329"), "1400116270")
        self.assertEqual(resolve_supplier_1400_category("Умная Радионяня 2в1 Smart Q Nursery с Ночником", orig_cat="329"), "1400116261")
        self.assertEqual(resolve_supplier_1400_category("Умный Смарт Ночник Будильник Wake-Up Light Лампа", orig_cat="329"), "1400102253")

        # 324: Аксессуары Для Домашних Животных routing
        self.assertEqual(resolve_supplier_1400_category("Портативная Паровая Спрей Щетка Для Кошек и Собак Расческа", orig_cat="324"), "1400106110")
        self.assertEqual(resolve_supplier_1400_category("Поводок рулетка для собак 5 м", orig_cat="324"), "1400108202")
        self.assertEqual(resolve_supplier_1400_category("Светящийся ошейник для собак LED", orig_cat="324"), "1400106052")
        self.assertEqual(resolve_supplier_1400_category("Поилка Фонтан Для Кошек и Собак Автопоилка 2.5 л", orig_cat="324"), "1400324")

        # 220: Интерактивные routing
        self.assertEqual(resolve_supplier_1400_category("Электронный Поп Ит Про Интерактивный Pop It Pro", orig_cat="220"), "1400105924")
        self.assertEqual(resolve_supplier_1400_category("Плавающая Кукла Интерактивная Для Ванной Swimming Doll", orig_cat="220"), "1400101230")
        self.assertEqual(resolve_supplier_1400_category("Портативное Гибкое Силиконовое Пианино 49 Клавиш Синтезатор", orig_cat="220"), "1400119856")

        # 280: Игровые наборы routing
        self.assertEqual(resolve_supplier_1400_category("Игровой Набор Полиция 2в1 Детский Гараж Для Машинок Паркинг", orig_cat="280"), "1400120703")
        self.assertEqual(resolve_supplier_1400_category("Игра Магазин Детский Набор Супермаркет с Кассой", orig_cat="280"), "1400280")

        # 332: Интерьерные Игрушки routing (toy cushions stay in 1400332 -> 101231 Мʼякі іграшки)
        self.assertEqual(resolve_supplier_1400_category("Мягкая Игрушка Подушка Обнимашка Кот Батон Большой 110 см", orig_cat="332"), "1400332")
        self.assertEqual(resolve_supplier_1400_category("Большая Мягкая Плюшевая Игрушка Антистресс Гусь Обнимусь", orig_cat="332"), "1400332")
        self.assertEqual(resolve_supplier_1400_category("Коллекционная Плюшевая Игрушка Капибара Мягкая", orig_cat="332"), "1400332")

        # 336: Товары Для Праздников routing
        self.assertEqual(resolve_supplier_1400_category("Генератор Мыльных Пузырей Электрический На Аккумуляторе", orig_cat="336"), "1400105952")
        self.assertEqual(resolve_supplier_1400_category("Маска Динозавра Детская Теризинозавр с Движимой Челюстью", orig_cat="336"), "1400336")

        # 337: Для Самых Маленьких routing
        self.assertEqual(resolve_supplier_1400_category("Детский Развивающий Музыкальный Коврик 2в1 Интерактивный", orig_cat="337"), "1400101232")
        self.assertEqual(resolve_supplier_1400_category("Детский Развивающий Игровой Центр Музыкальный Бизикуб Сортер", orig_cat="337"), "1400117856")
        self.assertEqual(resolve_supplier_1400_category("Детский Развивающий Игровой Набор Рыбалка на Магнитах", orig_cat="337"), "1400120713")

        # 322 & 323: Переноски та Лежанки
        self.assertEqual(resolve_supplier_1400_category("Рюкзак переноска для собак малых пород", orig_cat="322"), "1400106109")
        self.assertEqual(resolve_supplier_1400_category("Мягкая лежанка для кошек круглая пушистая", orig_cat="323"), "1400106955")

    def test_supplier_1400_virtual_categories_protected(self):
        """Supplier 1400 virtual categories must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_1400_VIRTUAL_CATEGORIES
        self.assertEqual(len(_SUPPLIER_1400_VIRTUAL_CATEGORIES), 22)
        for v_id in _SUPPLIER_1400_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False), f"Virtual category {v_id} was pruned by is_thin_category")

    def test_royaltoys_category_mapping_integrity(self):
        """All RoyalToys (5555) categories in mapping must have valid EVA IDs and matching metadata."""
        eva_cats = {}
        with open('docs/eva_categories.csv', 'r', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                eva_cats[row['eva_id']] = row

        rt_rows = []
        with open('docs/eva_category_mapping.csv', 'r', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                if row['cat_id'].startswith('5555'):
                    rt_rows.append(row)

        self.assertGreaterEqual(len(rt_rows), 400)
        mapped_count = 0
        for r in rt_rows:
            status = r['status']
            cid = r['cat_id']
            if status == 'MAPPED':
                mapped_count += 1
                eid = r['eva_id']
                self.assertIn(eid, eva_cats, f"Category {cid} references unknown EVA ID {eid}")
                eva = eva_cats[eid]
                self.assertEqual(r['eva_name'], eva['eva_name'], f"Name mismatch for {cid}")
                self.assertTrue(len(r['eva_path']) > 0, f"Path empty for {cid}")
                self.assertEqual(r['tariff_base'], eva['tariff_base'], f"Tariff base mismatch for {cid}")
                self.assertEqual(r['tariff_promo'], eva['tariff_promo'], f"Tariff promo mismatch for {cid}")
            elif status == 'NO_EVA_CATEGORY':
                self.assertTrue(len(r['notes']) > 0, f"NO_EVA_CATEGORY {cid} must have explanatory notes")

        self.assertGreater(mapped_count, 350)

    def test_resolve_supplier_5555_category(self):
        """Test fine-grained intelligent router for RoyalToys (5555)."""
        from masterevaxml import resolve_supplier_5555_category

        # Уцінка
        self.assertEqual(resolve_supplier_5555_category("УЦЕНКА!!! Развивающая игра-шнуровка MD 0344-UC", orig_cat="263"), "5555263")
        self.assertEqual(resolve_supplier_5555_category("УЦЕНКА! Ночник Зайченок HB 0009", orig_cat="100"), "5555263")

        # 100: РРЦ
        self.assertEqual(resolve_supplier_5555_category("Детское автокресло i-PRO ME 1234 Black, ISOFIX", orig_cat="100"), "5555121815")
        self.assertEqual(resolve_supplier_5555_category("Интерактивная игрушка Кальмарини денсерини Tiki Wiki", orig_cat="100"), "5555121901")
        self.assertEqual(resolve_supplier_5555_category("Развивающая игра Ассоциации Органы чувств PSD208", orig_cat="100"), "5555104207")

        # 903: Під замовлення
        self.assertEqual(resolve_supplier_5555_category("Детский электромобиль Джип M 6380EBLR-1(24V)", orig_cat="903"), "5555116265")
        self.assertEqual(resolve_supplier_5555_category("Приставная кровать DREAM ME 1223 Beige", orig_cat="903"), "5555121858")
        self.assertEqual(resolve_supplier_5555_category("Велосипед детский BALANCE BL-2001, 20 дюймов", orig_cat="903"), "5555100378")

        # 1185: Брендові іграшки
        self.assertEqual(resolve_supplier_5555_category("Мягкая коллекционная игрушка Собачка Мама Лабрадор", orig_cat="1185"), "5555101231")
        self.assertEqual(resolve_supplier_5555_category("Коллекционная фигурка-сюрприз HELLO KITTY", orig_cat="1185"), "5555120707")

        # 1299: Соски та прорізувачі
        self.assertEqual(resolve_supplier_5555_category("Прорезыватель силиконовый Банан в футляре", orig_cat="1299"), "5555121894")
        self.assertEqual(resolve_supplier_5555_category("Пустышка силиконовая анатомическая", orig_cat="1299"), "5555101206")

        # 1301: Гігієна та догляд
        self.assertEqual(resolve_supplier_5555_category("Набор детский расческа и щетка MGZ-0717", orig_cat="1301"), "5555101207")
        self.assertEqual(resolve_supplier_5555_category("Детский маникюрный набор ножницы и пилочка", orig_cat="1301"), "5555101601")
        self.assertEqual(resolve_supplier_5555_category("Аспиратор назальный для новорожденных", orig_cat="1301"), "5555101204")
        self.assertEqual(resolve_supplier_5555_category("Детская водяная грелка с чехлом", orig_cat="1301"), "5555101196")
        self.assertEqual(resolve_supplier_5555_category("Гигиенический набор для новорожденных MGZ-0700", orig_cat="1301"), "5555101184")

        # 307: Гантелі, штанги, гирі
        self.assertEqual(resolve_supplier_5555_category("Гантели наборные 2 шт по 13,5 кг", orig_cat="307"), "5555113153")
        self.assertEqual(resolve_supplier_5555_category("Гиря чугунная 16 кг для кроссфита", orig_cat="307"), "5555115826")
        self.assertEqual(resolve_supplier_5555_category("Штанга олимпийская с грифом 20 кг", orig_cat="307"), "5555115827")
        self.assertEqual(resolve_supplier_5555_category("Диск для штанги 5 кг обрезиненный", orig_cat="307"), "5555115828")

        # 5: Столики та стільці
        self.assertEqual(resolve_supplier_5555_category("Детский игровой стол с настольным хоккеем", orig_cat="5"), "5555104207")
        self.assertEqual(resolve_supplier_5555_category("Игровой столик-Play Table Mosaic для рисования", orig_cat="5"), "5555107152")
        self.assertEqual(resolve_supplier_5555_category("Детский стульчик Bambi пластиковый", orig_cat="5"), "5555121861")

        # 229: Настільні ігри
        self.assertEqual(resolve_supplier_5555_category("Пазл классический 500 элементов Castorland", orig_cat="229"), "5555105311")
        self.assertEqual(resolve_supplier_5555_category("Деревянная головоломка Танграм для детей", orig_cat="229"), "5555105918")
        self.assertEqual(resolve_supplier_5555_category("Настольная игра Казацкий поход для всей семьи", orig_cat="229"), "5555104207")

        # 377: Вироби своїми руками
        self.assertEqual(resolve_supplier_5555_category("Алмазная мозаика со стразами Картина 40х50", orig_cat="377"), "5555107353")
        self.assertEqual(resolve_supplier_5555_category("Картина по номерам Art Craft Уютный рассвет", orig_cat="377"), "5555105310")
        self.assertEqual(resolve_supplier_5555_category("Набор для лепки пластилин Play-Doh 4 цвета", orig_cat="377"), "5555105308")

        # Редиректи категорій (автокрісла, кубик рубіка, інтерактивні тварини)
        self.assertEqual(resolve_supplier_5555_category("Автокресло детское", orig_cat="290"), "5555121815")
        self.assertEqual(resolve_supplier_5555_category("Кубик Рубика 3х3 скоростной", orig_cat="105"), "5555105918")
        self.assertEqual(resolve_supplier_5555_category("Интерактивная собачка Bambi", orig_cat="1863"), "5555121901")

        # Нові збірні та прямі корекції (30 груп, 2-й прохід)
        self.assertEqual(resolve_supplier_5555_category("Настольная игра SEX-Кубики Классические FGS51", orig_cat="223"), "5555112560")
        self.assertEqual(resolve_supplier_5555_category("Шейкер спортивный Spider EF-7200-BL", orig_cat="115"), "5555104557")
        self.assertEqual(resolve_supplier_5555_category("Детская Парта N 2071 со стульчиком", orig_cat="5"), "5555121862")
        self.assertEqual(resolve_supplier_5555_category("Детский слюнявчик силиконовый Бычок", orig_cat="1297"), "5555101223")
        self.assertEqual(resolve_supplier_5555_category("Тренировочные трусики 5-слойные MGZ-0668", orig_cat="1301"), "5555101242")
        self.assertEqual(resolve_supplier_5555_category("Планер на магнитной основе с алмазной мозаикой", orig_cat="1095"), "5555107353")
        self.assertEqual(resolve_supplier_5555_category("Массажный ролик Grid Roller Extreme 33 см", orig_cat="465"), "5555122879")
        self.assertEqual(resolve_supplier_5555_category("Машинка на радиоуправлении 699-212", orig_cat="66"), "5555105752")
        self.assertEqual(resolve_supplier_5555_category("Бассейн каркасный Intex 28200", orig_cat="766"), "5555118503")

    def test_supplier_5555_virtual_categories_protected(self):
        """Supplier 5555 virtual categories must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_5555_VIRTUAL_CATEGORIES
        self.assertGreaterEqual(len(_SUPPLIER_5555_VIRTUAL_CATEGORIES), 90)
        for v_id in _SUPPLIER_5555_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False), f"Virtual category {v_id} was pruned by is_thin_category")

    def test_kievopt_category_mapping_integrity(self):
        """All kievopt categories in mapping must have valid EVA IDs and matching metadata."""
        eva_cats = {}
        with open('docs/eva_categories.csv', 'r', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                eva_cats[row['eva_id']] = row

        k_rows = []
        with open('docs/eva_category_mapping.csv', 'r', encoding='utf-8') as f:
            for row in csv.DictReader(f):
                if row['supplier'] == 'kievopt':
                    k_rows.append(row)

        self.assertGreaterEqual(len(k_rows), 900)
        mapped_count = 0
        for r in k_rows:
            if r['status'] == 'MAPPED':
                mapped_count += 1
                eid = r['eva_id']
                self.assertIn(eid, eva_cats, f"Kievopt category {r['cat_id']} references unknown EVA ID {eid}")
                eva = eva_cats[eid]
                self.assertEqual(r['eva_name'], eva['eva_name'], f"Name mismatch for kievopt {r['cat_id']}")
                self.assertTrue(len(r['eva_path']) > 0, f"Path empty for kievopt {r['cat_id']}")
                self.assertEqual(r['tariff_base'], eva['tariff_base'], f"Tariff base mismatch for kievopt {r['cat_id']}")
                self.assertEqual(r['tariff_promo'], eva['tariff_promo'], f"Tariff promo mismatch for kievopt {r['cat_id']}")
        self.assertGreaterEqual(mapped_count, 700)

    def test_resolve_supplier_kievopt_category(self):
        """Test fine-grained intelligent router for Kievopt."""
        from masterevaxml import resolve_supplier_kievopt_category

        self.assertEqual(resolve_supplier_kievopt_category("Електрогрілка з підігрівом від USB", orig_cat="4832"), "kievopt_v119353")
        self.assertEqual(resolve_supplier_kievopt_category("Электропростынь міні Теплий Пан", orig_cat="4832"), "kievopt_v119352")
        self.assertEqual(resolve_supplier_kievopt_category("Електроковдра для SPA процедур", orig_cat="4832"), "kievopt_v119303")
        self.assertEqual(resolve_supplier_kievopt_category("Подарочный набор для взрослых 30 желаний", orig_cat="2172"), "kievopt_v112560")
        self.assertEqual(resolve_supplier_kievopt_category("Набор из двух пустышек латексных", orig_cat="1442"), "kievopt_v101206")
        self.assertEqual(resolve_supplier_kievopt_category("Прорезыватель силиконовый Зайка", orig_cat="1442"), "kievopt_v121894")
        self.assertEqual(resolve_supplier_kievopt_category("Пеленка Lionelo BAMBOO SWADDLE", orig_cat="1435"), "kievopt_v101245")
        self.assertEqual(resolve_supplier_kievopt_category("Кувшин Ardesto 1400мл", orig_cat="5245"), "kievopt_v101133")
        self.assertEqual(resolve_supplier_kievopt_category("Тарелка Ardesto Trento Soup", orig_cat="5824"), "kievopt_v100942")
        self.assertEqual(resolve_supplier_kievopt_category("Брелок до ключів CARBON Mazda", orig_cat="5169"), "kievopt_v100344")
        self.assertEqual(resolve_supplier_kievopt_category("Машинка для видалення катишків", orig_cat="1296"), "kievopt_v104404")
        self.assertEqual(resolve_supplier_kievopt_category("Тісто для ліпки Діно-світ 12 кольорів", orig_cat="1731"), "kievopt_v105308")
        self.assertEqual(resolve_supplier_kievopt_category("Планшет дитячий кольоровий LCD для малювання", orig_cat="1200"), "kievopt_v121898")
        self.assertEqual(resolve_supplier_kievopt_category("Детский стол-проектор 050-99-100-1-3", orig_cat="1032"), "kievopt_v107152")
        self.assertEqual(resolve_supplier_kievopt_category("Настольная игра 100 вопросов друг другу 18+", orig_cat="1425"), "kievopt_v112560")
        self.assertEqual(resolve_supplier_kievopt_category("Яйцеварка электрическая на 6 яиц", orig_cat="2148"), "kievopt_v122874")

    def test_supplier_kievopt_virtual_categories_protected(self):
        """Supplier kievopt virtual categories must not be pruned by is_thin_category."""
        from masterevaxml import is_thin_category, _SUPPLIER_KIEVOPT_VIRTUAL_CATEGORIES
        self.assertGreaterEqual(len(_SUPPLIER_KIEVOPT_VIRTUAL_CATEGORIES), 100)
        for v_id in _SUPPLIER_KIEVOPT_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False), f"Virtual category {v_id} was pruned by is_thin_category")

    def test_seasonal_winter_routers_and_mapping(self):
        """New Year, Christmas and winter products across all suppliers must map to accurate EVA categories."""
        from masterevaxml import (
            load_eva_category_mapping,
            is_thin_category,
            _SEASONAL_VIRTUAL_CATEGORIES,
            resolve_seasonal_category_for_prefix,
            resolve_supplier_7777_category,
            resolve_supplier_3333_category,
            resolve_supplier_1300_category,
            resolve_supplier_kievopt_category,
        )
        for v_id in _SEASONAL_VIRTUAL_CATEGORIES:
            self.assertFalse(is_thin_category(v_id, 1, is_parent=False))

        mapping = load_eva_category_mapping()
        # Verify critical mapping fixes across 1000, 1111, 2000, 2222, 3000, 3333
        self.assertEqual(mapping["1000436"]["eva_id"], "112356")  # dropt Новорічні гірлянди
        self.assertEqual(mapping["11111294"]["eva_id"], "112356") # shkatulka Новогодние гирлянды
        self.assertEqual(mapping["2222225"]["eva_id"], "112356")  # opt-drop Гірлянди
        self.assertEqual(mapping["300037919"]["eva_id"], "112356")# dropshipping.ua гірлянди
        self.assertEqual(mapping["200042399"]["eva_id"], "120903")# yavshoke Новогодний адвент-календарь
        self.assertEqual(mapping["200028367"]["eva_id"], "105952")# yavshoke Санки и снегокаты
        self.assertEqual(mapping["200028291"]["eva_id"], "116266")# yavshoke Роликовые коньки
        self.assertEqual(mapping["200042414"]["eva_id"], "112258")# yavshoke Декоративные новогодние ветки
        self.assertEqual(mapping["200014354"]["eva_id"], "122667")# yavshoke Конвекторы электрические
        self.assertEqual(mapping["3333190"]["eva_id"], "112304")  # lugi Искусственные ели и сосны
        self.assertEqual(mapping["3333291"]["eva_id"], "100943")  # lugi Новогодние чашки
        self.assertEqual(mapping["3333294"]["eva_id"], "112304")  # lugi Новогодние елки

        # Verify seasonal router splits & rescues
        self.assertEqual(resolve_seasonal_category_for_prefix("1000", "Електропростирадло Electric Blanket 7420", orig_cat="348"), "1000119352")
        self.assertEqual(resolve_seasonal_category_for_prefix("1111", "Хімічні грілки для рук Warm Touch", orig_cat="1313"), "1111121269")
        self.assertEqual(resolve_seasonal_category_for_prefix("2000", "Ялинка штучна сосна 180 см", orig_cat="28691"), "2000112305")
        self.assertEqual(resolve_seasonal_category_for_prefix("2000", "Верхівка на ялинку Зірка", orig_cat="28239"), "2000112256")
        self.assertEqual(resolve_seasonal_category_for_prefix("2222", "Гірлянда Штора LED 3х2м", orig_cat="223"), "2222112356")
        self.assertEqual(resolve_supplier_7777_category("Декоративна гірлянда зі штучної хвої 190см", orig_cat="311"), "7777112357")
        self.assertEqual(resolve_supplier_3333_category("Набір ялинкових куль 12 шт", orig_cat="301"), "3333112302")
        self.assertEqual(resolve_supplier_3333_category("Вінок хвойний різдвяний 50 см", orig_cat="293"), "3333112355")
        self.assertEqual(resolve_supplier_1300_category("Одноразові хімічні грілки для ніг (термостілки)", orig_cat="132413062"), "1300121269")
        self.assertEqual(resolve_supplier_kievopt_category("Каталітична грілка Voltronic HWP-CAT-70C", orig_cat="1410"), "kievopt_v121269")

        # Second-pass EN/UA/RU fixes
        from masterevaxml import resolve_supplier_1200_category, resolve_supplier_3000_category
        self.assertEqual(resolve_supplier_1200_category("Підлоговий тепловентилятор Rainberg FH-313 2000W", orig_cat="30018536"), "1200122667")
        self.assertEqual(resolve_supplier_1200_category("Хімічні грілки-устілки для ніг Foot Warmers", orig_cat="30017047"), "1200121269")
        self.assertNotEqual(resolve_supplier_1200_category("Набір новорічних десертних тарілок Royal Grace RG3010", orig_cat="30018858"), "1200112311")
        self.assertEqual(resolve_supplier_3000_category("Оксамитовий бант бордовий для декору ялинки Yiwu", vendor="Yiwu"), "3000112260")
        self.assertEqual(resolve_supplier_3333_category("Килимок для сервірування столу Snowflake 38 см", orig_cat="273"), "3333_v1")
        self.assertEqual(resolve_seasonal_category_for_prefix("2000", "Наклейки для декору поверхонь SANTI Snowman", orig_cat="28317"), "2000112310")
        self.assertEqual(resolve_seasonal_category_for_prefix("1000", "Карнавальні крила феї з підсвіткою", orig_cat="306"), "1000121896")
        self.assertEqual(mapping["3333324"]["eva_id"], "112110")
        self.assertEqual(mapping["200017729"]["eva_id"], "105310")

    def test_eva_remapping_global_invariants_and_regressions(self):
        """Global EVA invariants across all 13 target suppliers plus regression checks for reported miscategorizations."""
        import masterevaxml as m

        # 1. Authoritative EVA leaf reference
        eva_path = os.path.join(os.path.dirname(__file__), '..', 'docs', 'eva_categories.csv')
        with open(eva_path, 'r', encoding='utf-8-sig') as f:
            eva_leaves = {r['eva_id']: r for r in csv.DictReader(f)}

        # 2. Validate every row of the 13 included suppliers in docs/eva_category_mapping.csv
        map_path = os.path.join(os.path.dirname(__file__), '..', 'docs', 'eva_category_mapping.csv')
        with open(map_path, 'r', encoding='utf-8') as f:
            rows = list(csv.DictReader(f))
        by_cid = {r['cat_id']: r for r in rows}

        for r in rows:
            cid, sup = r['cat_id'], r['supplier']
            if sup in ('1000', '2222', '1111', '2000', 'yavshoke') or cid.startswith(('1000', '2222', '1111', '2000')):
                continue
            if r['status'] == 'MAPPED':
                eid = r['eva_id']
                self.assertIn(eid, eva_leaves, f"{cid} ({r['cat_name']}) uses unknown EVA ID {eid}")
                er = eva_leaves[eid]
                self.assertEqual(r['eva_name'], er['eva_name'], f"{cid} eva_name mismatch")
                self.assertEqual(r['eva_path'], er['eva_path'], f"{cid} eva_path mismatch")
            elif r['status'] == 'NO_EVA_CATEGORY':
                self.assertIn(r['eva_id'], ('', 'NO_EVA_CATEGORY'), f"Non-mapped row {cid} must have empty eva_id")

        # 3. Every virtual dict key for the 13 included suppliers must exist in CSV
        virtual_dicts = [
            m._SUPPLIER_3000_VIRTUAL_CATEGORIES,
            m._SUPPLIER_3333_VIRTUAL_CATEGORIES,
            m._SUPPLIER_4444_VIRTUAL_CATEGORIES,
            m._SUPPLIER_5555_VIRTUAL_CATEGORIES,
            m._SUPPLIER_7777_VIRTUAL_CATEGORIES,
            m._SUPPLIER_8888_VIRTUAL_CATEGORIES,
            m._SUPPLIER_9999_VIRTUAL_CATEGORIES,
            m._SUPPLIER_1100_VIRTUAL_CATEGORIES,
            m._SUPPLIER_1200_VIRTUAL_CATEGORIES,
            m._SUPPLIER_1300_VIRTUAL_CATEGORIES,
            m._SUPPLIER_1400_VIRTUAL_CATEGORIES,
            m._SUPPLIER_KIEVOPT_VIRTUAL_CATEGORIES,
        ]
        for vd in virtual_dicts:
            for vid in vd:
                if vid.startswith(('1000', '1111', '2222')):
                    continue
                self.assertIn(vid, by_cid, f"Virtual category {vid} missing from eva_category_mapping.csv")

        # 4. Critical regression tests: 5555 sleds/walkers/push-toys/money rubber bands
        self.assertEqual(by_cid['5555348']['eva_id'], '120713')   # Каталки з ручкою -> Іграшки для малюків (NOT 105921)
        self.assertEqual(by_cid['5555458']['eva_id'], '116264')   # Ходунки -> Ходунки та стрибунки (NOT 105921)
        self.assertEqual(by_cid['555561']['eva_id'], '120712')    # RC batteries -> Акумулятори та батарейки
        self.assertEqual(by_cid['55551126']['status'], 'NO_EVA_CATEGORY')
        self.assertEqual(by_cid['55551107']['status'], 'NO_EVA_CATEGORY')
        self.assertEqual(m.resolve_supplier_5555_category("Санки-льодянка з ручками ТехноК", orig_cat="90"), "5555105952")
        self.assertEqual(m.resolve_supplier_5555_category("Пляшка для води спортивна 800 мл", orig_cat="1099"), "5555100919")
        self.assertEqual(m.resolve_supplier_5555_category("Ліхтар ручний акумуляторний LED", orig_cat="928"), "5555116270")
        self.assertEqual(m.resolve_supplier_5555_category("Акумуляторна батарея Li-ion 18650", orig_cat="928"), "5555120712")
        self.assertEqual(m.resolve_supplier_5555_category("Гумки для грошей 500 г", orig_cat="1126"), "55551126")

        # 5. 4444 batteries vs battery-powered tools/fans/laser levels + bug zappers + speakers
        self.assertEqual(m.resolve_supplier_4444_category("Акумуляторний лазерний рівень з пультом в кейсі", orig_cat="132827487"), "4444132827487")
        self.assertEqual(m.resolve_supplier_4444_category("Універсальний пульт ДК для кондиціонерів K-1028E", orig_cat="133276074"), "4444133276074")
        self.assertEqual(by_cid[m.resolve_supplier_4444_category("Стельовий вентилятор-люстра LED в патрон E27 з пультом", orig_cat="133276168")]['status'], 'NO_EVA_CATEGORY')
        self.assertEqual(by_cid[m.resolve_supplier_4444_category("Пастка для комарів USB Mosquito Killer Lamp", orig_cat="133276168")]['status'], 'NO_EVA_CATEGORY')
        self.assertEqual(m.resolve_supplier_4444_category("Колонка для караоке з мікрофоном на акумуляторі", orig_cat="132827487"), "4444132827487")
        self.assertEqual(m.resolve_supplier_4444_category("Сигналізація для дому з датчиками руху TUYA", orig_cat="133276221"), "4444133276221")
        self.assertEqual(by_cid['4444133276221']['status'], 'NO_EVA_CATEGORY')

        # 6. 1200 mosquito nightlights, karaoke speakers, drones, wired headphones
        self.assertEqual(m.resolve_supplier_1200_category("Світильник-нічник із відлякувачем комарів 2 в 1", orig_cat="30017053"), "120030017053")
        self.assertEqual(m.resolve_supplier_1200_category("Лампа-ловушка для комарів LY-936 з функцією нічника", orig_cat="30017053"), "120030017053")
        self.assertEqual(m.resolve_supplier_1200_category("Портативна колонка-караоке з 2 мікрофонами K19", orig_cat="30018536"), "120030018536")
        self.assertEqual(m.resolve_supplier_1200_category("Провідні навушники вакуумні з мікрофоном 3.5мм", orig_cat="70182026"), "120070182026")
        self.assertEqual(by_cid['120070182026']['status'], 'NO_EVA_CATEGORY')

        # 7. 1100 mosquito nets & alarms, 1300 bug lamps & posture correctors, 3000 dishwasher detergent & bathroom vanity, kievopt books & mice, 1400 smart home
        self.assertNotEqual(m.resolve_supplier_1100_category("Антимоскітна сітка на окремих магнітах на двері", orig_cat="007364"), "1100112110")
        self.assertNotEqual(m.resolve_supplier_1100_category("Детектор валют ультрафіолетовий маркер", orig_cat="007189"), "1100106457")
        self.assertEqual(m.resolve_supplier_1300_category("Антимоскітна лампа від комарів + нічник 2в1", orig_cat="132409354"), "1300132409354")
        self.assertEqual(m.resolve_supplier_1300_category("Вафельниця електрична 1200 Вт", orig_cat="132409364"), "1300121553")
        self.assertEqual(m.resolve_supplier_3000_category("Концентрат PRIMA SOFT Kit-2 для посудомийної машини", vendor="PRIMA SOFT"), "300010099")
        self.assertNotEqual(m.resolve_supplier_3000_category("Пенал для ванної кімнати підвісний білий", vendor=""), "3000101509")
        self.assertEqual(m.resolve_supplier_kievopt_category("Подарунковий набір з книгою Тонке мистецтво пофігізму", orig_cat="5152"), "5152")
        self.assertEqual(by_cid['1400324']['eva_id'], '122867')
        self.assertEqual(by_cid['300019387']['eva_id'], '105752')
        self.assertEqual(by_cid['2178']['eva_id'], '100952')
        self.assertEqual(by_cid['3333393']['eva_id'], '100881')
        self.assertEqual(by_cid['8888122853']['eva_id'], '122853')

    def test_eva_mixed_category_override(self):
        """Product-level mixed EVA guard routes non-EVA items to _no_eva and mis-bucketed EVA items to exact EVA leaf (except frozen 4)."""
        import masterevaxml as m
        m.load_eva_categories_meta()
        mapping = m.load_eva_category_mapping()
        final_cats = {}

        # 1. Frozen suppliers 1000/1111/2222/2000 are NEVER touched
        self.assertEqual(m.resolve_eva_mixed_category_override('1000', '10001', 'Санки льодянка', mapping, final_cats), '10001')
        self.assertEqual(m.resolve_eva_mixed_category_override('1111', '11111', 'Серветниця', mapping, final_cats), '11111')
        self.assertEqual(m.resolve_eva_mixed_category_override('2222', '22221', 'Кронштейн для ТБ', mapping, final_cats), '22221')
        self.assertEqual(m.resolve_eva_mixed_category_override('2000', '200014566', 'Вафельниця електрична Domotec', mapping, final_cats), '200014566')

        # 2. NO_EVA guards (non-frozen suppliers)
        self.assertEqual(m.resolve_eva_mixed_category_override('', '1734', 'Фрезер по дереву Tekhmann TR-12/2000', mapping, final_cats), 'kievopt_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('5555', '5555110859', 'Бездротова IP-камера відеоспостереження', mapping, final_cats), '5555_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('1200', '1200122405', 'Вафельниця електрична Domotec', mapping, final_cats), '1200_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('4444', '4444_v15', 'Ланцюгова пила 48V акумуляторна', mapping, final_cats), '4444_no_eva')

        # 3. EVA-to-EVA reroutes (non-frozen suppliers)
        cid_dm = m.resolve_eva_mixed_category_override('', '4615', 'Алмазна мозаїка на підрамнику 40х50', mapping, final_cats)
        self.assertEqual(mapping[cid_dm]['eva_id'], '107353')
        cid_hs = m.resolve_eva_mixed_category_override('1200', '1200104116', 'Випрямляч для волосся Dyson', mapping, final_cats)
        self.assertEqual(mapping[cid_hs]['eva_id'], '104115')
        cid_rv = m.resolve_eva_mixed_category_override('3333', '333377', 'Робот-пилосос Xiaomi Mi Robot', mapping, final_cats)
        self.assertEqual(mapping[cid_rv]['eva_id'], '122263')
        cid_tt = m.resolve_eva_mixed_category_override('5555', '5555305', 'Набір для настільного тенісу Stiga', mapping, final_cats)
        self.assertEqual(mapping[cid_tt]['eva_id'], '121874')
        cid_ej = m.resolve_eva_mixed_category_override('1200', '1200104068', 'Соковижималка шнекова Zepline 3000 Вт', mapping, final_cats)
        self.assertEqual(mapping[cid_ej]['eva_id'], '122863')
        cid_ff = m.resolve_eva_mixed_category_override('1200', '1200105454', 'Електрична терка для п\'яток Scholl', mapping, final_cats)
        self.assertEqual(mapping[cid_ff]['eva_id'], '104406')
        cid_ek = m.resolve_eva_mixed_category_override('', '3329', 'Чайник електричний скляний Rainberg', mapping, final_cats)
        self.assertEqual(mapping[cid_ek]['eva_id'], '121458')
        self.assertEqual(m.resolve_eva_mixed_category_override('1300', '1300104154', 'Секатор садовий акумуляторний для гілок', mapping, final_cats), '1300_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('1100', '1100100349', 'Різдвяна шкарпетка для подарунків', mapping, final_cats), '1100_no_eva')

        # 4. Anti-false-positive substring guards ("писанки" != "санки", mouse pad != playmat, powerbank != flashlight, Funko boardgame != figurine)
        self.assertNotEqual(m.resolve_supplier_5555_category('Картина за номерами "Кролик та писанки"', orig_cat='112'), '5555105952')
        self.assertEqual(m.resolve_eva_mixed_category_override('5555', '5555105952', 'Картина за номерами "Кролик та писанки"', mapping, final_cats), '5555105952')
        self.assertEqual(m.resolve_eva_mixed_category_override('1200', '1200112103', 'Ігровий килимок для миші, збільшений розмір', mapping, final_cats), '1200_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('3333', '3333229', 'Повербанк 30000 mAh зі швидким заряджанням і ліхтариком', mapping, final_cats), '3333229')
        self.assertEqual(m.resolve_eva_mixed_category_override('3000', '3000120704', 'Настільна гра з картками FUNKO Something Wild', mapping, final_cats), '3000120704')
        cid_18650 = m.resolve_eva_mixed_category_override('', '2849', 'Аккумулятор Mactronic Li-ion 18650 3350 mAh (RAC0026)', mapping, final_cats)
        self.assertEqual(mapping[cid_18650]['eva_id'], '120712')
        self.assertEqual(m.resolve_eva_mixed_category_override('', '2481', 'Ліхтар налобний 8099 PM10-TG 1x18650 Police', mapping, final_cats), '2481')

        # 5. Deep full-coverage audit rescues & reroutes (non-frozen suppliers)
        self.assertEqual(mapping['300010096']['eva_id'], '100190')
        self.assertEqual(mapping['30002330']['eva_id'], '101257')
        self.assertEqual(mapping['1100121883']['eva_id'], '121883')
        self.assertEqual(mapping['5555116264']['eva_id'], '116264')

        cid_tramp = m.resolve_eva_mixed_category_override('1200', '1200121883', 'Дитячий батут із захисною сіткою 140 см', mapping, final_cats)
        self.assertEqual(mapping[cid_tramp]['eva_id'], '122061')
        cid_lounger = m.resolve_eva_mixed_category_override('1100', '1100121883', 'Шезлонг складной для пляжа Розовие Фламинго', mapping, final_cats)
        self.assertEqual(mapping[cid_lounger]['eva_id'], '121267')
        cid_peeler = m.resolve_eva_mixed_category_override('8888', '8888101097', 'Овочечистка Victorinox універсальна', mapping, final_cats)
        self.assertEqual(mapping[cid_peeler]['eva_id'], '101014')
        cid_sknife = m.resolve_eva_mixed_category_override('8888', '8888101097', 'Кухонний ніж Victorinox 15 см', mapping, final_cats)
        self.assertEqual(mapping[cid_sknife]['eva_id'], '101013')
        cid_kset = m.resolve_eva_mixed_category_override('1300', '1300101013', 'Набір ножів на підставці 6 шт', mapping, final_cats)
        self.assertEqual(mapping[cid_kset]['eva_id'], '101097')
        self.assertEqual(m.resolve_supplier_1300_category('Електромобіль складаний дитячий 12V', orig_cat='132412823'), '1300116265')
        cid_rideon = m.resolve_eva_mixed_category_override('1300', '1300122804', 'Електромобіль складаний дитячий 12V', mapping, final_cats)
        self.assertEqual(mapping[cid_rideon]['eva_id'], '116265')
        cid_scratch = m.resolve_eva_mixed_category_override('1200', '120070173138', 'Ігровий комплекс-когтеточка для котів', mapping, final_cats)
        self.assertEqual(mapping[cid_scratch]['eva_id'], '106057')
        cid_feeder = m.resolve_eva_mixed_category_override('1200', '120070173138', 'Автоматична годівниця для котів 3л', mapping, final_cats)
        self.assertEqual(mapping[cid_feeder]['eva_id'], '122866')
        cid_tolocar = m.resolve_eva_mixed_category_override('5555', '5555116264', 'Толокар машинка Bambi з ручкою', mapping, final_cats)
        self.assertEqual(mapping[cid_tolocar]['eva_id'], '105921')
        cid_catcher = m.resolve_eva_mixed_category_override('', '1506', 'Пастка для кольору та бруду багаторазова Dr. Beckmann', mapping, final_cats)
        self.assertEqual(mapping[cid_catcher]['eva_id'], '122079')
        cid_softener = m.resolve_eva_mixed_category_override('', '1506', 'Духи для одягу Coccolino Perfume Elixir 460 мл', mapping, final_cats)
        self.assertEqual(mapping[cid_softener]['eva_id'], '122085')

        self.assertEqual(m.resolve_eva_mixed_category_override('1200', '1200122405', 'Мультимейкер 5в1 Zepline 2200 Вт', mapping, final_cats), '1200_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('1200', '1200122405', 'Сендвичмейкер Ardesto 750 Вт', mapping, final_cats), '1200_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('3000', '30004728', 'Сумка чоловіча тканинна через плече', mapping, final_cats), '3000_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('1200', '1200121271', 'Настінний камін-обігрівач електричний', mapping, final_cats), '1200_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('1300', '1300121271', 'Настінний камін-обігрівач Germatic (PTC-277) (сушарка для білизни)', mapping, final_cats), '1300_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('5555', '5555105923', 'Футболка бавовняна біла розмір M ROLY', mapping, final_cats), '5555_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('3333', '3333110', 'Навушники закриті Elyte Gaming Double Jack Audio', mapping, final_cats), '3333_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('3333', '3333110', 'Бездротові навушники Bluetooth RB-S10 Black', mapping, final_cats), '3333110')
        self.assertEqual(m.resolve_supplier_1200_category('Електропліта Rainberg RB-555 Біла', orig_cat='30018858'), '1200122853')
        self.assertEqual(m.resolve_supplier_1100_category('Фурмінатор з кнопкою для котів та собак', orig_cat='00774'), '1100106110')
        self.assertEqual(m.resolve_supplier_1300_category('Електричний чайник скляний 2л', orig_cat='132409364'), '1300121458')
        self.assertEqual(m.resolve_supplier_1300_category('Інфрачервона плита настільна 2000Вт', orig_cat='132409364'), '1300122853')
        self.assertEqual(m.resolve_eva_mixed_category_override('', '1767', 'Килимок для мишки HOCO Aurora GM22, чорний', mapping, final_cats), 'kievopt_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('5555', '5555101232', 'Килимок для мишки HOCO Aurora GM22, чорний', mapping, final_cats), '5555_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('4444', '4444148240695', 'Комплект валіз 3в1, 6608, Рожевий', mapping, final_cats), '4444_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('3000', '30002319', 'Ваги для багажу, валізи, дорожньої сумки Topmove Traveler', mapping, final_cats), '3000_no_eva')
        cid_catbed = m.resolve_eva_mixed_category_override('1200', '120070173138', 'Віконний лежак-гамак KAT-03 на присосках для котів', mapping, final_cats)
        self.assertEqual(mapping[cid_catbed]['eva_id'], '106955')
        cid_furd = m.resolve_eva_mixed_category_override('1200', '120070173138', 'Електрична щітка для видалення шерсті тварин Fur Daddy', mapping, final_cats)
        self.assertEqual(mapping[cid_furd]['eva_id'], '106110')
        cid_dec = m.resolve_eva_mixed_category_override('', '1741', 'Прикраса декоративна YES! Fun композиція Подарунок на санках', mapping, final_cats)
        self.assertEqual(mapping[cid_dec]['eva_id'], '112313')
        cid_jew = m.resolve_eva_mixed_category_override('7777', '7777112110', 'Підставка для прикрас "Хризантема"', mapping, final_cats)
        self.assertEqual(mapping[cid_jew]['eva_id'], '112006')
        self.assertEqual(m.resolve_eva_mixed_category_override('5555', '5555121900', 'Футболка бавовняна біла розмір L ROLY', mapping, final_cats), '5555_no_eva')
        self.assertEqual(m.resolve_supplier_1300_category('Батут дитячий (Batt-1122 RED)', orig_cat='132412823'), '1300122061')
        cid_tramp13 = m.resolve_eva_mixed_category_override('1300', '1300122804', 'Батут дитячий (Batt-1122 RED)', mapping, final_cats)
        self.assertEqual(mapping[cid_tramp13]['eva_id'], '122061')
        cid_matt = m.resolve_eva_mixed_category_override('1300', '1300116273', 'Двомісний надувний матрац (NMN-208)', mapping, final_cats)
        self.assertEqual(mapping[cid_matt]['eva_id'], '121883')
        self.assertEqual(m.resolve_eva_mixed_category_override('1300', '1300116273', 'Надувна боксерська груша на підставці 160 см', mapping, final_cats), '1300_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('1300', '1300122267', 'Набір ел. (5в1) (БАЗА+Шуруповерт, Гайковерт)', mapping, final_cats), '1300_no_eva')
        self.assertEqual(m.resolve_eva_mixed_category_override('8888', '8888122875', 'Ваги-кантер Ardesto SC10GREEN', mapping, final_cats), '8888_no_eva')
        cid_rcab = m.resolve_eva_mixed_category_override('1200', '1200119658', 'Кабель usb dc 12 v для роутера до повербанка', mapping, final_cats)
        self.assertEqual(mapping[cid_rcab]['eva_id'], '122718')

if __name__ == '__main__':
    unittest.main()
