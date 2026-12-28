import unittest
from unittest.mock import patch
import lxml.etree as ET
from masterevaxml import (
    get_availability,
    get_qty,
    DEFAULT_QTY,
    build_dropt_catalog,
    load_eva_category_mapping,
    FORCE_ZERO_STOCK_SUPPLIERS,
    resolve_offer_availability_and_stock,
)


class TestAvailabilityAndStock(unittest.TestCase):
    """TDD tests ensuring out-of-stock or zero-quantity offers can never leak into the EVA feed."""

    def test_get_availability_attribute_and_tag_variants(self):
        self.assertTrue(get_availability(ET.fromstring('<offer id="1" available="true"/>')))
        self.assertTrue(get_availability(ET.fromstring('<offer id="2" available="yes"/>')))
        self.assertTrue(get_availability(ET.fromstring('<offer id="3" available="1"/>')))
        self.assertFalse(get_availability(ET.fromstring('<offer id="4" available="false"/>')))
        self.assertFalse(get_availability(ET.fromstring('<offer id="5" available="0"/>')))
        self.assertFalse(get_availability(ET.fromstring('<offer id="6"/>')))

        # Child <available> tag and Lugi in_stock attribute
        self.assertTrue(get_availability(ET.fromstring('<offer id="7"><available>true</available></offer>')))
        self.assertFalse(get_availability(ET.fromstring('<offer id="8"><available>false</available></offer>')))
        self.assertTrue(get_availability(ET.fromstring('<offer id="9" in_stock="true"/>')))
        self.assertFalse(get_availability(ET.fromstring('<offer id="10" in_stock="false"/>')))

    def test_get_qty_explicit_zero_must_not_fallback_to_default(self):
        """Regression guard: explicit 0 in any stock tag must return (0, False), never DEFAULT_QTY."""
        for xml_str in [
            '<offer id="1" available="true"><stock_quantity>0</stock_quantity></offer>',
            '<offer id="2" available="true"><quantity>0</quantity></offer>',
            '<offer id="3" available="true"><quantity_in_stock>0</quantity_in_stock></offer>',
            '<offer id="4" available="true"><amount>0</amount></offer>',
            '<offer id="5" available="true"><outlets count="0"/></offer>',
        ]:
            qty, used_default = get_qty(ET.fromstring(xml_str))
            self.assertEqual(qty, 0, f"Expected 0 for {xml_str}")
            self.assertFalse(used_default, f"Explicit 0 must not set used_default=True for {xml_str}")

    def test_get_qty_positive_and_missing(self):
        qty, used_default = get_qty(ET.fromstring('<offer id="1"><stock_quantity>7</stock_quantity></offer>'))
        self.assertEqual((qty, used_default), (7, False))

        qty, used_default = get_qty(ET.fromstring('<offer id="2"><outlets count="12"/></offer>'))
        self.assertEqual((qty, used_default), (12, False))

        qty, used_default = get_qty(ET.fromstring('<offer id="3" available="true"/>'))
        self.assertEqual((qty, used_default), (DEFAULT_QTY, True))

    def test_build_dropt_catalog_marks_explicit_zero_quantity_unavailable(self):
        """Even if available='true', explicit <quantity>0</quantity> must mark offer unavailable."""
        dropt_xml = """
        <yml_catalog>
          <shop>
            <offers>
              <offer id="101" available="true">
                <article>ZERO-101</article>
                <price>350</price>
                <currencyId>UAH</currencyId>
                <quantity>0</quantity>
              </offer>
              <offer id="102" available="true">
                <article>OK-102</article>
                <price>350</price>
                <currencyId>UAH</currencyId>
                <quantity>5</quantity>
              </offer>
            </offers>
          </shop>
        </yml_catalog>
        """
        cat = build_dropt_catalog(ET.fromstring(dropt_xml), {"UAH": 1.0}, "dropt.in.ua")
        self.assertFalse(cat["ZERO-101"]["available"])
        self.assertEqual(cat["ZERO-101"]["qty"], 0)
        self.assertTrue(cat["OK-102"]["available"])
        self.assertEqual(cat["OK-102"]["qty"], 5)

    def test_royaltoys_discounted_category_263_excluded_from_eva(self):
        """RoyalToys category 263 (Уцінка, e.g. MD 0344-UC) must stay NO_EVA_CATEGORY."""
        mapping = load_eva_category_mapping()
        self.assertEqual(mapping["5555263"]["status"], "NO_EVA_CATEGORY")
        self.assertIn(mapping["5555263"]["eva_id"], ("", "NO_EVA_CATEGORY"))

    def test_force_zero_stock_all_and_suppliers(self):
        """Global switch sets all suppliers out-of-stock; when False, only FORCE_ZERO_STOCK_SUPPLIERS is zeroed."""
        self.assertEqual(FORCE_ZERO_STOCK_SUPPLIERS, frozenset({"dropom.com.ua"}))
        suppliers = (
            "dropt.in.ua",
            "opt-drop.com",
            "crm.yavshoke.ua",
            "www.shkatulka.in.ua",
            "dropom.com.ua",
            "aveon.net.ua",
            "www.websklad.biz.ua",
        )
        with patch("masterevaxml.FORCE_ZERO_STOCK_ALL", True):
            for sup in suppliers:
                self.assertEqual(resolve_offer_availability_and_stock(sup, 15), ("false", "0"))

        with patch("masterevaxml.FORCE_ZERO_STOCK_ALL", False):
            self.assertEqual(resolve_offer_availability_and_stock("dropom.com.ua", 15), ("false", "0"))
            self.assertEqual(resolve_offer_availability_and_stock("DROPOM.COM.UA", 1), ("false", "0"))
            for other in (s for s in suppliers if s != "dropom.com.ua"):
                self.assertEqual(resolve_offer_availability_and_stock(other, 15), ("true", "15"))


if __name__ == "__main__":
    unittest.main()
