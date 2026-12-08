"""Télécharge le classeur Online Retail II depuis le dépôt UCI."""

from pathlib import Path
from shutil import copyfileobj
from tempfile import NamedTemporaryFile, TemporaryDirectory
from urllib.request import urlopen
from zipfile import BadZipFile, ZipFile

URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"
WORKBOOK = RAW_DIR / "online_retail_II.xlsx"


def is_valid_workbook(path):
    """Vérifie la structure minimale du classeur et l'intégrité de son contenu."""
    if not path.is_file():
        return False

    try:
        with ZipFile(path) as workbook:
            required = {
                "[Content_Types].xml",
                "xl/workbook.xml",
                "xl/worksheets/sheet1.xml",
                "xl/worksheets/sheet2.xml",
            }
            return required.issubset(workbook.namelist()) and workbook.testzip() is None
    except BadZipFile:
        return False


def main():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    if is_valid_workbook(WORKBOOK):
        print(f"Classeur deja present et valide : {WORKBOOK}")
        return

    # Le fichier définitif n'est publié qu'après vérification.
    with TemporaryDirectory(dir=RAW_DIR) as directory:
        archive_path = Path(directory) / "dataset.zip"
        with urlopen(URL, timeout=60) as response, archive_path.open("wb") as archive_file:
            copyfileobj(response, archive_file)

        with NamedTemporaryFile(dir=RAW_DIR, delete=False, suffix=".xlsx") as target:
            workbook_path = Path(target.name)
        try:
            with (
                ZipFile(archive_path) as archive,
                archive.open(WORKBOOK.name) as source,
                workbook_path.open("wb") as target,
            ):
                copyfileobj(source, target)

            if not is_valid_workbook(workbook_path):
                raise ValueError("Le classeur extrait est invalide.")
            workbook_path.replace(WORKBOOK)
        finally:
            workbook_path.unlink(missing_ok=True)

    print(f"Classeur telecharge, extrait et verifie : {WORKBOOK}")


if __name__ == "__main__":
    main()
