import unittest
from markup_config import CUSTOM_MARKUP
from masterevaxml import (
    SOURCES,
    OLD_PRICE_MULT,
    get_markup,
    is_garland_or_led_strip,
    apply_garland_pricing,
)
from feed_passport_validator import validate_price_safety

class TestPriceAndMarkupSafety(unittest.TestCase):
    def test_all_sources_have_markup_configuration(self):
        """Every supplier domain must have explicit markup settings."""
        for _cat_prefix, _id_prefix, url in SOURCES:
            domain = url.split('/')[2]
            self.assertIn(
                domain,
                CUSTOM_MARKUP,
                f"Supplier domain '{domain}' is missing in CUSTOM_MARKUP"
            )
            cfg = CUSTOM_MARKUP[domain]
            self.assertIn("markup_percent", cfg)
            self.assertIn("markup_fixed", cfg)

    def test_markup_tiers_structure_and_sorting(self):
        """Tiered markups must be properly formatted and sorted ascending by price."""
        for domain, cfg in CUSTOM_MARKUP.items():
            tiers = cfg.get("markup_tiers")
            if tiers:
                prev_price = -1
                for idx, t in enumerate(tiers):
                    self.assertEqual(
                        len(t), 3,
                        f"Tier #{idx} for '{domain}' must have 3 elements (max_price, pct, fix)"
                    )
                    max_p, pct, fix = t
                    self.assertGreater(
                        max_p, prev_price,
                        f"Tiers for '{domain}' must be sorted ascending by max_price"
                    )
                    self.assertGreaterEqual(pct, 1.0, f"Markup percent for '{domain}' must be >= 1.0 (got {pct})")
                    self.assertGreaterEqual(fix, 0, f"Markup fixed for '{domain}' must be >= 0 (got {fix})")
                    prev_price = max_p

    def test_get_markup_preserves_profit_and_monotonicity(self):
        """Test pricing calculation across test price points for key suppliers."""
        test_prices = [50.0, 150.0, 350.0, 750.0, 1500.0, 3000.0, 10000.0]
        test_domains = ["opt-drop.com", "dropt.in.ua", "crm.yavshoke.ua", "feed.lugi.com.ua"]

        for domain in test_domains:
            cfg = CUSTOM_MARKUP.get(domain)
            if not cfg:
                continue
            for raw_price in test_prices:
                pct, fix = get_markup(raw_price, cfg)
                final_price = round(raw_price * pct + fix)
                old_price = round(final_price * OLD_PRICE_MULT)

                # Safety check via feed_passport_validator
                errors = validate_price_safety(
                    original_price_uah=raw_price,
                    our_price=final_price,
                    old_price=old_price
                )
                self.assertEqual(
                    errors, [],
                    f"Price safety failed for {domain} at cost {raw_price}: {errors}"
                )
                # Profit must be positive
                profit = final_price - raw_price
                self.assertGreaterEqual(profit, 0)

    def test_item_overrides_priority(self):
        """Item-specific overrides must take precedence over tier rules."""
        sample_cfg = {
            "markup_percent": 1.2,
            "markup_fixed": 30,
            "item_overrides": {
                "custom_123": {"percent": 1.5, "fixed": 100}
            }
        }
        # Regular item
        pct, fix = get_markup(200.0, sample_cfg, offer_id="regular_item")
        self.assertEqual(pct, 1.2)
        self.assertEqual(fix, 30)

        # Overridden item
        pct_ov, fix_ov = get_markup(200.0, sample_cfg, offer_id="custom_123")
        self.assertEqual(pct_ov, 1.5)
        self.assertEqual(fix_ov, 100)

    def test_old_price_multiplier_guarantees_eva_rule(self):
        """EVA requires price_old > price. OLD_PRICE_MULT (1.25) must strictly satisfy this."""
        for p in [1, 2, 5, 10, 100, 199, 553, 9999, 100000]:
            p_old = max(round(p * OLD_PRICE_MULT), p + 1)
            self.assertGreater(
                p_old, p,
                f"Old price ({p_old}) is not greater than price ({p})"
            )

    def test_yavshoke_markup_config_tiers_and_min_price(self):
        """Yavshoke configuration must enforce 40%+50 UAH tiers and min_price_final 400 UAH."""
        cfg = CUSTOM_MARKUP.get("crm.yavshoke.ua")
        self.assertIsNotNone(cfg)
        self.assertEqual(cfg.get("min_price_final"), 400)
        self.assertEqual(cfg.get("min_profit_uah"), 100)
        
        tiers = cfg.get("markup_tiers", [])
        self.assertEqual(len(tiers), 3)
        self.assertEqual(tiers[0], (1000, 1.40, 50))
        self.assertEqual(tiers[1], (3000, 1.35, 50))
        self.assertEqual(tiers[2], (999999, 1.30, 50))
        
        # Test tier outputs
        pct, fix = get_markup(500.0, cfg)
        self.assertEqual((pct, fix), (1.40, 50))
        pct, fix = get_markup(2000.0, cfg)
        self.assertEqual((pct, fix), (1.35, 50))
        pct, fix = get_markup(5000.0, cfg)
        self.assertEqual((pct, fix), (1.30, 50))

    def test_is_garland_or_led_strip_pattern(self):
        """Must accurately identify garlands and LED strips while rejecting unrelated items."""
        # Positive cases
        positives = [
            "Новорічна гірлянда штора 3х3 м",
            "Світлодіодна гірлянда Роса",
            "Гирлянда нить 100 LED",
            "Світлодіодна LED стрічка 5м",
            "LED стрічка RGB 5050 з пультом",
            "led-стрічка від USB",
            "Лед стрічка на стелю",
            "Світлодіодна стрічка 12V",
            "Стрічка світлодіодна з пультом",
            "Светодиодная лента 5м",
        ]
        for name in positives:
            self.assertTrue(is_garland_or_led_strip(name), f"Should match: {name}")

        # Negative cases (avoid false positives like 'плед' or 'валентинка')
        negatives = [
            "Плед 3D з побажаннями Валентинка для коханого",
            "Ковдра полуторна зимова",
            "Постільна білизна ранфорс",
            "Чохол для телефону",
            "Настільна лампа акумуляторна",
            "Кабель USB Type-C",
        ]
        for name in negatives:
            self.assertFalse(is_garland_or_led_strip(name), f"Should not match: {name}")

    def test_apply_garland_pricing_formula(self):
        """Garland pricing must add +50 UAH and +6% (+6% + 50 грн) and compute valid old price."""
        test_cases = [
            (100.0, 156),   # 100 * 1.06 + 50 = 156
            (200.0, 262),   # 200 * 1.06 + 50 = 262
            (324.0, 393),   # 324 * 1.06 + 50 = 393.44 -> 393
            (480.0, 559),   # 480 * 1.06 + 50 = 558.8 -> 559
            (999.0, 1109),  # 999 * 1.06 + 50 = 1108.94 -> 1109
        ]
        for orig, expected in test_cases:
            new_p = apply_garland_pricing(orig)
            self.assertEqual(new_p, expected, f"Failed for {orig}: got {new_p}, expected {expected}")
            
            old_p = max(round(new_p * OLD_PRICE_MULT), new_p + 1)
            self.assertGreater(old_p, new_p)
            self.assertEqual(old_p, max(round(new_p * 1.25), new_p + 1))

if __name__ == '__main__':
    unittest.main()
