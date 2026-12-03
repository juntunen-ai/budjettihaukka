"""Checks for the State Treasury actuals patch. No network."""

import csv
import hashlib
import json
import subprocess
import unittest
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/budjettihaukka_actual_by_moment_2007_2025.csv"
COLUMNS = [
    "year", "fiscal_side", "momentti_tunnusp", "momentti_snimi", "hallinnonala",
    "actual_eur", "has_structural_guardrail", "structural_relation_types",
    "source_rows", "observed_months", "data_as_of", "is_complete_year", "coverage_status",
]


def money(value: str) -> Decimal:
    return Decimal(value or "0")


def load(path: Path | None = None, text: str | None = None):
    if text is None:
        text = (path or CSV_PATH).read_text(encoding="utf-8")
    return list(csv.DictReader(text.splitlines()))


def chapter_sum(rows, year, low, high):
    total = Decimal(0)
    for row in rows:
        code = row["momentti_tunnusp"]
        if row["year"] == year and code[:2].isdigit() and low <= int(code[:2]) <= high:
            total += money(row["actual_eur"])
    return total


class HistoricalActualPatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = load()
        cls.original = load(text=subprocess.check_output(
            ["git", "show", "main:data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/budjettihaukka_actual_by_moment_2007_2025.csv"],
            cwd=ROOT, text=True,
        ))

    def test_schema_and_year_span_are_unchanged(self):
        header = CSV_PATH.read_text(encoding="utf-8").splitlines()[0]
        self.assertEqual(header.split(","), COLUMNS)
        years = {row["year"] for row in self.rows}
        self.assertEqual(min(years), "2007")
        self.assertEqual(max(years), "2025")
        self.assertNotIn("2026", years)

    def test_march_2023_spending_gap_is_the_verified_amount(self):
        before = chapter_sum(self.original, "2023", 21, 35)
        after = chapter_sum(self.rows, "2023", 21, 35)
        self.assertEqual(after - before, Decimal("5860198002.64"))
        moment = next(row for row in self.rows if row["year"] == "2023" and row["momentti_tunnusp"] == "24.30.66.")
        self.assertEqual(money(moment["actual_eur"]), Decimal("762560083.68"))
        blank = next(row for row in self.original if row["year"] == "2023" and row["momentti_tunnusp"] == "28.89.33.")
        restored = next(row for row in self.rows if row["year"] == "2023" and row["momentti_tunnusp"] == "28.89.33.")
        self.assertEqual(blank["actual_eur"], "")
        self.assertEqual(money(restored["actual_eur"]), Decimal("350000000"))

    def test_other_api_years_keep_chapter_totals(self):
        for year in ("2021", "2022", "2024", "2025"):
            with self.subTest(year=year):
                self.assertEqual(chapter_sum(self.original, year, 21, 35), chapter_sum(self.rows, year, 21, 35))

    def test_energy_tax_subsidy_is_expense_every_year_it_exists(self):
        rows = [row for row in self.rows if row["momentti_tunnusp"] == "28.91.41."]
        self.assertEqual([row["year"] for row in rows], [str(year) for year in range(2008, 2026)])
        for row in rows:
            self.assertEqual(row["fiscal_side"], "expense")
            self.assertEqual(row["hallinnonala"], "Valtiovarainministeriön hallinnonala")
        original_2025 = next(row for row in self.original if row["year"] == "2025" and row["momentti_tunnusp"] == "28.91.41.")
        patched_2025 = next(row for row in self.rows if row["year"] == "2025" and row["momentti_tunnusp"] == "28.91.41.")
        self.assertEqual(original_2025["actual_eur"], patched_2025["actual_eur"])
        self.assertEqual(original_2025["fiscal_side"], "revenue")

    def test_balance_accounts_are_split_by_ministry(self):
        for year in [str(item) for item in range(2007, 2026)]:
            patched = [row for row in self.rows if row["year"] == year and row["momentti_tunnusp"] == "6-alkuiset"]
            original = [row for row in self.original if row["year"] == year and row["momentti_tunnusp"] == "6-alkuiset"]
            self.assertEqual(len(original), 1)
            self.assertGreaterEqual(len(patched), 2, year)
            self.assertTrue(all(row["fiscal_side"] == "balance_account" for row in patched))
            self.assertGreater(len({row["hallinnonala"] for row in patched}), 1)
            self.assertFalse(all(row["hallinnonala"] == "Eduskunta" for row in patched))
            patched_sum = sum(money(row["actual_eur"]) for row in patched)
            original_sum = money(original[0]["actual_eur"])
            if year == "2023":
                self.assertEqual(patched_sum, Decimal("263763683.74"))
                self.assertEqual(patched_sum - original_sum, Decimal("492868817.68"))
            else:
                self.assertEqual(patched_sum, original_sum)

    def test_2017_and_2019_are_unverified_and_2023_is_complete(self):
        for year in ("2017", "2019"):
            flags = {(row["is_complete_year"], row["coverage_status"]) for row in self.rows if row["year"] == year}
            self.assertEqual(flags, {("false", "unverified")})
        flags = {(row["is_complete_year"], row["coverage_status"], row["observed_months"]) for row in self.rows if row["year"] == "2023"}
        self.assertEqual(flags, {("true", "complete", "12")})
        for year in ("2021", "2022", "2024", "2025"):
            flags = {(row["is_complete_year"], row["coverage_status"]) for row in self.rows if row["year"] == year}
            self.assertEqual(flags, {("true", "complete")})

    def test_manifest_hash_matches_the_csv(self):
        manifest = json.loads((ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/manifest.json").read_text())
        entry = manifest["files"][0]
        digest = hashlib.sha256(CSV_PATH.read_bytes()).hexdigest()
        self.assertEqual(entry["sha256"], digest)
        self.assertEqual(entry["row_count"], len(self.rows))
        self.assertEqual(entry["bytes"], CSV_PATH.stat().st_size)
        self.assertTrue(any("analytics_fiscal_yearly_core_v1" in note for note in manifest["source_notes"]))
        embedded = (ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historiallinen_vastelaskelma_v1.json").read_text()
        self.assertIn(digest, embedded)
        self.assertNotIn("2017", embedded[embedded.find("complete_actual_years"):embedded.find("complete_actual_years") + 400])


if __name__ == "__main__":
    unittest.main()
