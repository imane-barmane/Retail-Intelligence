"""Tests locaux sans accès à MySQL."""

import unittest

from data_engineering import mysql_integration as bi


class IntegrationTests(unittest.TestCase):
    def test_initial(self):
        self.assertEqual(bi.action(False, False, "init"), "creer")
        for filled in (True, False):
            with self.assertRaises(ValueError):
                bi.action(True, filled, "init")

    def test_resume(self):
        self.assertEqual(bi.action(False, False, "resume"), "creer")
        self.assertEqual(bi.action(True, False, "resume"), "remplir")
        self.assertEqual(bi.action(True, True, "resume"), "verifier")

    def test_verify(self):
        self.assertEqual(bi.action(True, True, "verify"), "verifier")
        for exists in (True, False):
            with self.assertRaises(ValueError):
                bi.action(exists, False, "verify")

    def test_metadata(self):
        valid = ("customer_id", "varchar(64)", "NO", "PRI", bi.MARK, "InnoDB")
        bi.check_metadata("customers", [valid])
        for i in range(len(valid)):
            invalid = list(valid)
            invalid[i] = ""
            with self.assertRaises(ValueError):
                bi.check_metadata("customers", [tuple(invalid)])

    def test_contract(self):
        self.assertEqual(len(bi.SCHEMA), 6)
        for name, fields in bi.SCHEMA.items():
            sql = bi.ddl(name)
            self.assertIn(f"PRIMARY KEY (`{next(iter(fields))}`)", sql)
            self.assertIn("ENGINE=InnoDB", sql)
            self.assertNotIn("DOUBLE", sql.upper())
            for key in (
                "ventes",
                "montant",
                "net_commercial",
                "retours_signes",
                "anonymes",
                "panier_moyen",
            ):
                if key in fields:
                    self.assertEqual(fields[key], "decimal(24,3)")


if __name__ == "__main__":
    unittest.main()
