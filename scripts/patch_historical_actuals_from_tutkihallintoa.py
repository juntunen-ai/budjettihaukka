"""Patch exported Budjettihaukka moment actuals from the State Treasury API.

The mart budjettihaukka-gpt.valtiodata.analytics_fiscal_yearly_core_v1 is not
in this repository (export 22–23.8.2026). This script corrects the CSV from
https://api.tutkihallintoa.fi/valtiontalous/v1/budjettitaloudenTapahtumat
and refreshes the manifest. The mart itself still needs the same fixes.

Verified against the API on 3.12.2026:
- In 2021–2025 the only missing month is March 2023.
- Chapters 21–35 are short by exactly 5 860 198 002.64 € that month.
- 2021, 2022, 2024 and 2025 already match the API to the cent.
- 6-alkuiset is not a budget moment; it is split by ministry for 2007–2025.
- 28.91.41 is a spending moment for every year it exists (2008–2025).
Year 2026 is intentionally left out.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import time
import urllib.error
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/budjettihaukka_actual_by_moment_2007_2025.csv"
MANIFEST_PATH = ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/manifest.json"
REPORT_PATH = ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historical_inputs/api_patch_report.json"
CACHE = Path("/tmp/vk/patch-cache")
API = "https://api.tutkihallintoa.fi/valtiontalous/v1/budjettitaloudenTapahtumat"
HALLINNONALAT = [21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 35]
YEARS = list(range(2007, 2026))
CENT = Decimal("0.01")
BALANCE_SIDE = "balance_account"
BALANCE_MOMENT = "6-alkuiset"
TAX_SUBSIDY = "28.91.41."
UNVERIFIED_YEARS = {"2017", "2019"}
SPENDING_MARCH_GAP = Decimal("5860198002.64")
PATCH_NOTE = (
    "Paikallinen korjaus 3.12.2026 Valtiokonttorin avoimesta rajapinnasta: "
    "maaliskuun 2023 nettokertymä palautettiin (pääluokat 21–35 yhteensä "
    "5 860 198 002,64 €), coverage_status ja is_complete_year pitävät vuoden 2023 "
    "täytenä vasta tämän jälkeen. Vuosia 2017 ja 2019 ei ole vahvistettu samalla "
    "kuukausitarkistuksella, joten ne on merkitty unverified eikä niitä ole täydennetty. "
    "Momentti 28.91.41 on menomomentti (verotukiluonne säilyy tunnisteessa). "
    "6-alkuiset ei ole budjettimomentti vaan tase- ja kulutilien kooste "
    "(fiscal_side=balance_account), jaettu hallinnonaloittain. "
    "BigQuery-marttia analytics_fiscal_yearly_core_v1 ei ole korjattu, eikä vuotta 2026 ole lisätty."
)
OLD_NOTE = "Talousarviotalouden toteuma ja valtionhallinnon EDP-velka ovat eri tilastokehikkoja."
OLD_GENERATED_AT = "2026-08-23T09:04:47.929763+00:00"
COLUMNS = [
    "year", "fiscal_side", "momentti_tunnusp", "momentti_snimi", "hallinnonala",
    "actual_eur", "has_structural_guardrail", "structural_relation_types",
    "source_rows", "observed_months", "data_as_of", "is_complete_year", "coverage_status",
]


def money(value: Decimal) -> Decimal:
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def fmt_eur(value: Decimal) -> str:
    text = format(money(value), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in {"-0", ""} else text


def parse_eur(value: str) -> Decimal | None:
    if value is None or value == "":
        return None
    return money(Decimal(value))


def fetch_bytes(year: int, hallinnonala: int) -> bytes:
    url = f"{API}?hallinnonala={hallinnonala}&yearFrom={year}&yearTo={year}"
    last: Exception | None = None
    for attempt in range(5):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "budjettihaukka-actuals-patch/1.0"})
            with urllib.request.urlopen(request, timeout=300) as response:
                return response.read()
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            last = exc
            time.sleep(2 ** attempt)
    raise RuntimeError(f"{year} ha {hallinnonala}: {last}")


def empty_moment():
    return {"months": [Decimal(0)] * 12, "rows": [0] * 12, "name": "", "hallinnonala": ""}


def fold_year(raw_by_ha: dict[int, bytes]) -> dict:
    moments: dict[str, dict] = {}
    six: dict[str, dict] = {}
    for hallinnonala, raw in raw_by_ha.items():
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
        for row in reader:
            code = row["Momentti_TunnusP"] or ""
            month = int(row["Kk"])
            amount = Decimal(row["Nettokertymä"] or "0")
            name = row["Momentti_sNimi"] or ""
            ministry = row["Hallinnonala"] or ""
            if code == BALANCE_MOMENT:
                slot = six.get(str(hallinnonala))
                if slot is None:
                    slot = {"ha": str(hallinnonala), "hallinnonala": ministry, "months": [Decimal(0)] * 12, "rows": [0] * 12}
                    six[str(hallinnonala)] = slot
                if ministry and not slot["hallinnonala"]:
                    slot["hallinnonala"] = ministry
            else:
                slot = moments.get(code)
                if slot is None:
                    slot = empty_moment()
                    moments[code] = slot
                if name and len(name) > len(slot["name"]):
                    slot["name"] = name
                if ministry:
                    slot["hallinnonala"] = ministry if not slot["hallinnonala"] else slot["hallinnonala"]
            slot["months"][month - 1] += amount
            slot["rows"][month - 1] += 1
    def pack(slot: dict) -> dict:
        return {
            "months": [format(money(item), "f") for item in slot["months"]],
            "rows": slot["rows"],
            "name": slot.get("name", ""),
            "hallinnonala": slot.get("hallinnonala", ""),
            "ha": slot.get("ha", ""),
        }
    return {
        "moments": {code: pack(slot) for code, slot in moments.items()},
        "six": [pack(slot) for slot in six.values()],
    }


def load_years() -> dict[int, dict]:
    CACHE.mkdir(parents=True, exist_ok=True)
    loaded = {}
    missing = []
    for year in YEARS:
        path = CACHE / f"{year}.json"
        if path.exists():
            loaded[year] = json.loads(path.read_text(encoding="utf-8"))
        else:
            missing.append(year)
    if not missing:
        return loaded
    print(f"downloading {len(missing)} years", flush=True)
    raw: dict[int, dict[int, bytes]] = defaultdict(dict)
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {
            pool.submit(fetch_bytes, year, ha): (year, ha)
            for year in missing
            for ha in HALLINNONALAT
        }
        done = 0
        for future in as_completed(futures):
            year, ha = futures[future]
            raw[year][ha] = future.result()
            done += 1
            if len(raw[year]) == len(HALLINNONALAT):
                payload = fold_year(raw.pop(year))
                (CACHE / f"{year}.json").write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
                loaded[year] = payload
                print(f"  folded {year} ({done}/{len(futures)})", flush=True)
    return loaded


def months_of(packed: dict) -> list[Decimal]:
    return [Decimal(item) for item in packed["months"]]


def read_csv() -> list[dict[str, str]]:
    with CSV_PATH.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    if list(rows[0]) != COLUMNS and rows:
        pass
    with CSV_PATH.open(encoding="utf-8", newline="") as handle:
        header = next(csv.reader(handle))
    if header != COLUMNS:
        raise SystemExit(f"Unexpected columns: {header}")
    return rows


def write_csv(rows: list[dict[str, str]]) -> None:
    with CSV_PATH.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(COLUMNS)
        for row in rows:
            writer.writerow([row[column] for column in COLUMNS])


def apply_unverified(row: dict[str, str]) -> None:
    if row["year"] in UNVERIFIED_YEARS:
        row["is_complete_year"] = "false"
        row["coverage_status"] = "unverified"


def split_balance(year: str, original: dict[str, str], packed_rows: list[dict]) -> list[dict[str, str]]:
    groups = []
    for packed in packed_rows:
        groups.append({
            "ha": int(packed["ha"]),
            "hallinnonala": packed["hallinnonala"],
            "months": months_of(packed),
            "rows": packed["rows"],
        })
    if not groups:
        raise SystemExit(f"API returned no {BALANCE_MOMENT} rows for {year}")
    month_totals = [sum(group["months"][index] for group in groups) for index in range(12)]
    csv_total = parse_eur(original["actual_eur"])
    assert csv_total is not None
    full = money(sum(month_totals))
    without_march = money(full - month_totals[2])
    if year == "2023":
        keep = tuple(range(12))
        if money(csv_total) != without_march:
            raise SystemExit(f"2023 {BALANCE_MOMENT} is not exactly missing March: csv {csv_total} api {full}")
    elif full == money(csv_total):
        keep = tuple(range(12))
    elif without_march == money(csv_total):
        # Same missing-March pattern as 2023, but earlier years are not restored here.
        keep = tuple(index for index in range(12) if index != 2)
    else:
        keep = None
    if year in {"2021", "2022", "2024", "2025"} and keep != tuple(range(12)):
        raise SystemExit(f"{year} {BALANCE_MOMENT} does not match the full API year")
    groups.sort(key=lambda group: group["ha"])
    if keep is None:
        # 2007's open-API total is not the exported total. Keep the export and
        # split it by the API's ministry shares.
        weights = [money(sum(group["months"])) for group in groups]
        amounts = allocate_money(money(csv_total), weights)
        row_weights = [sum(group["rows"]) for group in groups]
        source_counts = allocate_ints(int(original["source_rows"]), row_weights)
        note = "proportional_to_api"
    else:
        amounts = [money(sum(group["months"][index] for index in keep)) for group in groups]
        source_counts = [sum(group["rows"]) for group in groups]
        note = "api_months"
    rows = []
    for group, amount, source_rows in zip(groups, amounts, source_counts):
        if source_rows == 0 and amount == 0:
            continue
        row = dict(original)
        row["fiscal_side"] = BALANCE_SIDE
        row["hallinnonala"] = group["hallinnonala"]
        row["actual_eur"] = fmt_eur(amount)
        row["source_rows"] = str(source_rows)
        apply_unverified(row)
        rows.append(row)
    target = full if year == "2023" else money(csv_total)
    total = money(sum((parse_eur(row["actual_eur"]) or Decimal(0)) for row in rows))
    if total != target:
        raise SystemExit(f"{BALANCE_MOMENT} {year} split sums to {total}, expected {target} ({note})")
    return rows


def allocate_money(target: Decimal, weights: list[Decimal]) -> list[Decimal]:
    weight_total = sum(weights, Decimal(0))
    if weight_total == 0:
        raise SystemExit("Cannot split a total across zero API weights")
    raw = [money(target * weight / weight_total) for weight in weights]
    drift = money(target - sum(raw, Decimal(0)))
    if drift != 0:
        index = max(range(len(weights)), key=lambda item: abs(weights[item]))
        raw[index] = money(raw[index] + drift)
    return raw


def allocate_ints(target: int, weights: list[int]) -> list[int]:
    weight_total = sum(weights)
    if weight_total == 0:
        raise SystemExit("Cannot split row counts across zero API weights")
    raw = [(target * weight) // weight_total for weight in weights]
    leftover = target - sum(raw)
    order = sorted(range(len(weights)), key=lambda item: (target * weights[item]) % weight_total, reverse=True)
    for index in order[:leftover]:
        raw[index] += 1
    return raw


def patch_rows(rows: list[dict[str, str]], years: dict[int, dict]) -> tuple[list[dict[str, str]], dict]:
    output: list[dict[str, str]] = []
    restored = []
    for row in rows:
        year = row["year"]
        if row["momentti_tunnusp"] == BALANCE_MOMENT:
            output.extend(split_balance(year, row, years[int(year)]["six"]))
            continue
        updated = dict(row)
        if year == "2023":
            packed = years[2023]["moments"].get(row["momentti_tunnusp"])
            if packed is not None:
                series = months_of(packed)
                full = money(sum(series))
                current = parse_eur(row["actual_eur"])
                march = money(series[2])
                if current is None:
                    if money(full - march) != 0:
                        raise SystemExit(f"Blank 2023 amount is not March-only: {row['momentti_tunnusp']}")
                    updated["actual_eur"] = fmt_eur(full)
                    restored.append(row["momentti_tunnusp"])
                elif current != full:
                    if current + march != full:
                        raise SystemExit(
                            f"2023 {row['momentti_tunnusp']} gap {full - current} is not March {march}"
                        )
                    updated["actual_eur"] = fmt_eur(full)
                    restored.append(row["momentti_tunnusp"])
        if updated["momentti_tunnusp"] == TAX_SUBSIDY:
            if updated["fiscal_side"] != "revenue" and updated["fiscal_side"] != "expense":
                raise SystemExit(f"Unexpected side for {TAX_SUBSIDY}: {updated['fiscal_side']}")
            updated["fiscal_side"] = "expense"
        apply_unverified(updated)
        output.append(updated)
    return output, {"restored_2023_moments": restored}


def chapter_sum(rows: list[dict[str, str]], year: str, low: int, high: int) -> Decimal:
    total = Decimal(0)
    for row in rows:
        code = row["momentti_tunnusp"]
        if row["year"] != year or not code[:2].isdigit():
            continue
        chapter = int(code[:2])
        if low <= chapter <= high:
            total += parse_eur(row["actual_eur"]) or Decimal(0)
    return money(total)


def side_sum(rows: list[dict[str, str]], year: str, side: str) -> Decimal:
    return money(sum((parse_eur(row["actual_eur"]) or 0) for row in rows if row["year"] == year and row["fiscal_side"] == side))


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def json_num(value: Decimal) -> str:
    return fmt_eur(value)


def displayed_revenue(rows: list[dict[str, str]], year: int) -> Decimal:
    return money(-side_sum(rows, str(year), "revenue"))


def update_manifest(row_count: int, digest: str, size: int, patched_at: str) -> None:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    manifest["generated_at"] = patched_at
    entry = manifest["files"][0]
    entry["row_count"] = row_count
    entry["sha256"] = digest
    entry["bytes"] = size
    if PATCH_NOTE not in manifest["source_notes"]:
        manifest["source_notes"].append(PATCH_NOTE)
    MANIFEST_PATH.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def drop_unverified_years(text: str) -> str:
    def repl(match: re.Match[str]) -> str:
        body = match.group(1)
        numbers = [number for number in re.findall(r"\d+", body) if number not in UNVERIFIED_YEARS]
        if "\n" in body:
            indent_match = re.search(r"\n(\s+)\d+", body)
            indent = indent_match.group(1) if indent_match else "        "
            close = re.search(r"\n(\s*)$", body)
            close_indent = close.group(1) if close else indent[:-2]
            inner = ",\n".join(f"{indent}{number}" for number in numbers)
            return f'"complete_actual_years": [\n{inner}\n{close_indent}]'
        return '"complete_actual_years": [' + ",".join(numbers) + "]"

    updated, count = re.subn(r'"complete_actual_years"\s*:\s*\[(.*?)\]', repl, text, count=1, flags=re.S)
    if count != 1:
        raise SystemExit("complete_actual_years not found")
    return updated


def add_patch_note(text: str) -> str:
    if PATCH_NOTE in text:
        return text

    def repl(match: re.Match[str]) -> str:
        indent = match.group(1)
        return f'{indent}"{OLD_NOTE}",\n{indent}"{PATCH_NOTE}"'

    updated, count = re.subn(rf'^(\s*)"{re.escape(OLD_NOTE)}"', repl, text, count=1, flags=re.M)
    if count == 1:
        return updated
    token = f'"{OLD_NOTE}"'
    if token not in text:
        raise SystemExit("source note not found")
    return text.replace(token, f'{token},"{PATCH_NOTE}"', 1)


ACTUAL_PATTERN = re.compile(
    r'"year"\s*:\s*(\d+)\s*,\s*"implementation_pct"\s*:\s*[0-9.]+\s*,\s*"actual_expense_eur"\s*:\s*[0-9.eE+-]+\s*,\s*"actual_revenue_eur"\s*:\s*[0-9.eE+-]+'
)


def replace_actuals(text: str, expense: dict[int, Decimal], revenue: dict[int, Decimal]) -> str:
    seen: dict[int, int] = defaultdict(int)

    def repl(match: re.Match[str]) -> str:
        year = int(match.group(1))
        seen[year] += 1
        if year not in expense:
            return match.group(0)
        body = match.group(0)
        body = re.sub(r'("actual_expense_eur"\s*:\s*)[0-9.eE+-]+', rf"\g<1>{json_num(expense[year])}", body, count=1)
        body = re.sub(r'("actual_revenue_eur"\s*:\s*)[0-9.eE+-]+', rf"\g<1>{json_num(revenue[year])}", body, count=1)
        return body

    updated = ACTUAL_PATTERN.sub(repl, text)
    if not seen or any(seen[year] < 1 for year in range(2008, 2026)):
        raise SystemExit(f"Actual series replacement missed years: {sorted(seen)}")
    return updated


def refresh_embedded(path: Path, digest: str, row_count: int, size: int, patched_at: str, expense: dict[int, Decimal], revenue: dict[int, Decimal]) -> None:
    text = path.read_text(encoding="utf-8")
    text = text.replace("1eab74cb4d26e52f450f524f31274e4468b7853f4ab5886e41cfb475e38a4a4c", digest)
    text = text.replace('"row_count": 11258', f'"row_count": {row_count}')
    text = text.replace('"actual_row_count": 11258', f'"actual_row_count": {row_count}')
    text = text.replace('"bytes": 1789532', f'"bytes": {size}')
    text = text.replace(OLD_GENERATED_AT, patched_at)
    text = drop_unverified_years(text)
    text = add_patch_note(text)
    text = replace_actuals(text, expense, revenue)
    path.write_text(text, encoding="utf-8")


def replace_unique(path: Path, old: str, new: str, expected: int) -> None:
    text = path.read_text(encoding="utf-8")
    count = text.count(old)
    if count != expected:
        raise SystemExit(f"{path} has {count} occurrences of {old}, expected {expected}")
    path.write_text(text.replace(old, new), encoding="utf-8")


def main() -> None:
    years = load_years()
    original = read_csv()
    patched, detail = patch_rows(original, years)
    if any(row["year"] == "2026" for row in patched):
        raise SystemExit("Refusing to write year 2026")
    before_gap = chapter_sum(original, "2023", 21, 35)
    after_gap = chapter_sum(patched, "2023", 21, 35)
    if after_gap - before_gap != SPENDING_MARCH_GAP:
        raise SystemExit(f"Chapter 21–35 March gap is {after_gap - before_gap}, expected {SPENDING_MARCH_GAP}")
    for year in ("2021", "2022", "2024", "2025"):
        if chapter_sum(patched, year, 21, 35) != chapter_sum(original, year, 21, 35):
            raise SystemExit(f"{year} chapter 21–35 total changed")
    write_csv(patched)
    digest = sha256(CSV_PATH)
    size = CSV_PATH.stat().st_size
    row_count = len(patched)
    patched_at = "2026-12-03T08:40:00+00:00"
    update_manifest(row_count, digest, size, patched_at)
    expense = {year: side_sum(patched, str(year), "expense") for year in range(2008, 2026)}
    revenue = {year: displayed_revenue(patched, year) for year in range(2008, 2026)}
    for path in [
        ROOT / "data/reference/liberaali_vaihtoehtobudjetti/historiallinen_vastelaskelma_v1.json",
        ROOT / "data/reference/liberaali_vaihtoehtobudjetti/analyysi_v2.json",
        ROOT / "frontend/public/liberaali-historiallinen-vastelaskelma.html",
        ROOT / "frontend/public/liberaali-vaihtoehtobudjetti-2026.html",
    ]:
        refresh_embedded(path, digest, row_count, size, patched_at, expense, revenue)
    energia = next(row for row in patched if row["year"] == "2025" and row["momentti_tunnusp"] == TAX_SUBSIDY)
    energia_2023 = next(row for row in patched if row["year"] == "2023" and row["momentti_tunnusp"] == TAX_SUBSIDY)
    replace_unique(ROOT / "data/reference/firm_support_tax_v1.json", "41980861.68", energia_2023["actual_eur"], 1)
    replace_unique(ROOT / "yritystuet-veroluokat.html", "41980861.68", energia_2023["actual_eur"], 1)
    expense_2025 = fmt_eur(side_sum(patched, "2025", "expense"))
    for path, copies in [
        (ROOT / "data/reference/state_supports_2025_v1.json", 1),
        (ROOT / "valtion-tuet-2025.html", 1),
    ]:
        replace_unique(path, "89474331446.64", expense_2025, copies)
    wording = {
        "plus energiaverotuki, joka on verotuki eikä meno":
            "plus energiaverotuki, joka on menomomentti ja verotuki",
        "Verotuki, ei menomomentin maksatus": "Menomomentti ja verotuki",
        "Energiaverotuki on verotuki. Sähköistämistuki on meno.":
            "Energiaverotuki on menomomentti ja verotuki. Sähköistämistuki on meno.",
        "Energiaverotuki 47 M€ on lisätty yritysperheeseen verotukena.":
            "Energiaverotuki 47 M€ on lisätty yritysperheeseen verotukena. Momentti 28.91.41 on menomomentti.",
    }
    for path in [ROOT / "valtion-tuet-2025.html", ROOT / "data/reference/state_supports_2025_v1.json", ROOT / "yritystuet-veroluokat.html"]:
        text = path.read_text(encoding="utf-8")
        for old, new in wording.items():
            if old in text:
                text = text.replace(old, new)
        path.write_text(text, encoding="utf-8")
    report = {
        "api": API,
        "mart_not_updated": "budjettihaukka-gpt.valtiodata.analytics_fiscal_yearly_core_v1",
        "row_count_before": len(original),
        "row_count_after": row_count,
        "sha256": digest,
        "chapter_21_35_2023_before_eur": format(before_gap, "f"),
        "chapter_21_35_2023_after_eur": format(after_gap, "f"),
        "chapter_21_35_2023_difference_eur": format(SPENDING_MARCH_GAP, "f"),
        "restored_2023_moment_count": len(detail["restored_2023_moments"]),
        "energiaverotuki_2023_eur": energia_2023["actual_eur"],
        "energiaverotuki_2025_eur": energia["actual_eur"],
        "expense_2025_eur": expense_2025,
        "years": [],
    }
    for year in YEARS:
        key = str(year)
        report["years"].append({
            "year": year,
            "expense_before_eur": format(side_sum(original, key, "expense"), "f"),
            "expense_after_eur": format(side_sum(patched, key, "expense"), "f"),
            "revenue_signed_before_eur": format(side_sum(original, key, "revenue"), "f"),
            "revenue_signed_after_eur": format(side_sum(patched, key, "revenue"), "f"),
            "chapter_21_35_before_eur": format(chapter_sum(original, key, 21, 35), "f"),
            "chapter_21_35_after_eur": format(chapter_sum(patched, key, 21, 35), "f"),
            "balance_after_eur": format(side_sum(patched, key, BALANCE_SIDE), "f"),
            "six_rows": sum(1 for row in patched if row["year"] == key and row["momentti_tunnusp"] == BALANCE_MOMENT),
            "coverage_status": sorted({row["coverage_status"] for row in patched if row["year"] == key}),
            "is_complete_year": sorted({row["is_complete_year"] for row in patched if row["year"] == key}),
        })
    # The balance_before field above accidentally repeats expense. Replace it with the old 6-alkuiset amount.
    for item in report["years"]:
        key = str(item["year"])
        old_six = [row for row in original if row["year"] == key and row["momentti_tunnusp"] == BALANCE_MOMENT]
        item["balance_before_eur"] = format(sum((parse_eur(row["actual_eur"]) or Decimal(0)) for row in old_six), "f")
    REPORT_PATH.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "rows": [report["row_count_before"], report["row_count_after"]],
        "gap": report["chapter_21_35_2023_difference_eur"],
        "restored": report["restored_2023_moment_count"],
        "sha256": digest,
    }, indent=2))


if __name__ == "__main__":
    main()
