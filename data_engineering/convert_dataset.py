"""Fusionne les deux feuilles Online Retail II dans un CSV UTF-8."""

import csv
from pathlib import Path
from tempfile import NamedTemporaryFile

from openpyxl import load_workbook

RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"
WORKBOOK = RAW_DIR / "online_retail_II.xlsx"
OUTPUT = RAW_DIR / "online_retail_II.csv"
EXPECTED_ROWS = 1_067_371


def main():
    workbook = load_workbook(WORKBOOK, read_only=True, data_only=True)
    try:
        if len(workbook.worksheets) != 2:
            raise ValueError("Le classeur doit contenir exactement deux feuilles.")

        # Compare les colonnes dans leur ordre d'origine avant d'écrire les données.
        rows_by_sheet = [sheet.values for sheet in workbook.worksheets]
        headers = [next(rows, ()) for rows in rows_by_sheet]
        if not headers[0] or not all(headers[0]) or headers[0] != headers[1]:
            raise ValueError(f"En-tetes incoherents entre les feuilles : {headers!r}")

        with NamedTemporaryFile(dir=RAW_DIR, delete=False, suffix=".csv") as temporary:
            draft = Path(temporary.name)
        try:
            with draft.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(headers[0])
                for sheet, rows in zip(workbook.worksheets, rows_by_sheet):
                    count = 0
                    # Conserve les cellules vides, les doublons et l'ordre des lignes.
                    for row in rows:
                        writer.writerow(row)
                        count += 1
                    print(f"{sheet.title} : {count} lignes")

            # Le lecteur CSV distingue les enregistrements des sauts de ligne en cellule.
            with draft.open(encoding="utf-8", newline="") as stream:
                reader = csv.reader(stream)
                next(reader)
                total = sum(1 for _ in reader)
            if total != EXPECTED_ROWS:
                raise ValueError(f"Le CSV contient {total} lignes au lieu de {EXPECTED_ROWS}.")
            draft.replace(OUTPUT)
        finally:
            draft.unlink(missing_ok=True)
    finally:
        workbook.close()

    print(f"CSV verifie : {total} lignes hors en-tete dans {OUTPUT}")


if __name__ == "__main__":
    main()
