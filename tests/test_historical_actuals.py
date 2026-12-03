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


def side_sum(rows, year, side):
    return sum(money(row["actual_eur"]) for row in rows if row["year"] == year and row["fiscal_side"] == side)


def original_export():
    """CI checks out only the merge commit, so main is often absent."""
    spec = "main:data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/budjettihaukka_actual_by_moment_2007_2025.csv"
    try:
        text = subprocess.check_output(["git", "show", spec], cwd=ROOT, text=True, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        return None
    return load(text=text)


class HistoricalActualPatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = load()
        cls.original = original_export()
        cls.report = json.loads((ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/api_patch_report.json").read_text())

    def require_main(self):
        if self.original is None:
            self.skipTest("main is not in this checkout")

    def test_schema_and_year_span_are_unchanged(self):
        header = CSV_PATH.read_text(encoding="utf-8").splitlines()[0]
        self.assertEqual(header.split(","), COLUMNS)
        years = {row["year"] for row in self.rows}
        self.assertEqual(min(years), "2007")
        self.assertEqual(max(years), "2025")
        self.assertNotIn("2026", years)

    def test_march_2023_spending_gap_is_the_verified_amount(self):
        after = chapter_sum(self.rows, "2023", 21, 35)
        self.assertEqual(after, Decimal("89570555777.00"))
        self.assertEqual(Decimal(self.report["chapter_21_35_2023_difference_eur"]), Decimal("5860198002.64"))
        self.assertEqual(after - Decimal(self.report["chapter_21_35_2023_before_eur"]), Decimal("5860198002.64"))
        moment = next(row for row in self.rows if row["year"] == "2023" and row["momentti_tunnusp"] == "24.30.66.")
        self.assertEqual(money(moment["actual_eur"]), Decimal("762560083.68"))
        restored = next(row for row in self.rows if row["year"] == "2023" and row["momentti_tunnusp"] == "28.89.33.")
        self.assertEqual(money(restored["actual_eur"]), Decimal("350000000"))

    def test_energy_tax_subsidy_is_expense_every_year_it_exists(self):
        rows = [row for row in self.rows if row["momentti_tunnusp"] == "28.91.41."]
        self.assertEqual([row["year"] for row in rows], [str(year) for year in range(2008, 2026)])
        for row in rows:
            self.assertEqual(row["fiscal_side"], "expense")
            self.assertEqual(row["hallinnonala"], "Valtiovarainministeriön hallinnonala")
        patched_2025 = next(row for row in self.rows if row["year"] == "2025" and row["momentti_tunnusp"] == "28.91.41.")
        self.assertEqual(patched_2025["actual_eur"], "47278679.2")

    def test_balance_accounts_are_split_by_ministry(self):
        for year in [str(item) for item in range(2007, 2026)]:
            patched = [row for row in self.rows if row["year"] == year and row["momentti_tunnusp"] == "6-alkuiset"]
            self.assertEqual(len(patched), 14, year)
            self.assertTrue(all(row["fiscal_side"] == "balance_account" for row in patched))
            self.assertGreater(len({row["hallinnonala"] for row in patched}), 1)
            self.assertFalse(all(row["hallinnonala"] == "Eduskunta" for row in patched))
        six_2023 = sum(money(row["actual_eur"]) for row in self.rows if row["year"] == "2023" and row["momentti_tunnusp"] == "6-alkuiset")
        six_2025 = sum(money(row["actual_eur"]) for row in self.rows if row["year"] == "2025" and row["momentti_tunnusp"] == "6-alkuiset")
        self.assertEqual(six_2023, Decimal("263763683.74"))
        self.assertEqual(six_2025, Decimal("125800440.55"))

    def test_matches_the_pre_patch_export_when_main_is_present(self):
        self.require_main()
        after = chapter_sum(self.rows, "2023", 21, 35)
        before = chapter_sum(self.original, "2023", 21, 35)
        self.assertEqual(after - before, Decimal("5860198002.64"))
        blank = next(row for row in self.original if row["year"] == "2023" and row["momentti_tunnusp"] == "28.89.33.")
        self.assertEqual(blank["actual_eur"], "")
        for year in ("2021", "2022", "2024", "2025"):
            self.assertEqual(chapter_sum(self.original, year, 21, 35), chapter_sum(self.rows, year, 21, 35))
        original_2025 = next(row for row in self.original if row["year"] == "2025" and row["momentti_tunnusp"] == "28.91.41.")
        patched_2025 = next(row for row in self.rows if row["year"] == "2025" and row["momentti_tunnusp"] == "28.91.41.")
        self.assertEqual(original_2025["actual_eur"], patched_2025["actual_eur"])
        self.assertEqual(original_2025["fiscal_side"], "revenue")
        for year in [str(item) for item in range(2007, 2026)]:
            patched_sum = sum(money(row["actual_eur"]) for row in self.rows if row["year"] == year and row["momentti_tunnusp"] == "6-alkuiset")
            original = [row for row in self.original if row["year"] == year and row["momentti_tunnusp"] == "6-alkuiset"]
            self.assertEqual(len(original), 1)
            original_sum = money(original[0]["actual_eur"])
            if year == "2023":
                self.assertEqual(patched_sum - original_sum, Decimal("492868817.68"))
            else:
                self.assertEqual(patched_sum, original_sum)

    def test_report_matches_the_patched_csv(self):
        for item in self.report["years"]:
            year = str(item["year"])
            self.assertEqual(side_sum(self.rows, year, "expense"), Decimal(item["expense_after_eur"]))
            self.assertEqual(chapter_sum(self.rows, year, 21, 35), Decimal(item["chapter_21_35_after_eur"]))
            self.assertEqual(
                sum(money(row["actual_eur"]) for row in self.rows if row["year"] == year and row["momentti_tunnusp"] == "6-alkuiset"),
                Decimal(item["balance_after_eur"]),
            )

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
