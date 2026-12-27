"""Simule un flux de ventes : dépose un lot JSON à intervalle régulier."""

import argparse
import json
import os
import random
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "processed" / "transactions_clean"
OUTPUT = ROOT / "data" / "streaming" / "input"
COLUMNS = [
    "invoice", "invoice_source", "stock_code_source", "description", "description_status",
    "quantity", "invoice_date", "unit_price", "customer_id", "country",
]


def load_invoices(start, end, source=SOURCE):
    """Renvoie les factures de la période, dans l'ordre : [(numéro, événements), ...]."""
    frame = pd.read_parquet(source, columns=COLUMNS)
    # Une facture est datée par sa première ligne : elle reste entière dans la période et le tri.
    frame["debut"] = frame.groupby("invoice")["invoice_date"].transform("min")
    after_end = pd.Timestamp(end + timedelta(days=1))
    frame = frame[(frame["debut"] >= pd.Timestamp(start)) & (frame["debut"] < after_end)]
    frame = frame.sort_values(["debut", "invoice"], kind="stable")
    return [
        (invoice, [to_event(row) for row in rows.to_dict("records")])
        for invoice, rows in frame.groupby("invoice", sort=False)
    ]


def to_event(row):
    """Reconstitue les huit champs bruts d'une ligne de vente."""
    original = row["description_status"] == "original"
    return {
        "invoice": row["invoice_source"],
        "stock_code": row["stock_code_source"],
        # Une description imputée par le prétraitement était absente à l'origine.
        "description": row["description"] if original else None,
        "quantity": int(row["quantity"]),
        "invoice_date": row["invoice_date"].strftime("%Y-%m-%dT%H:%M:%S"),
        # En chaîne, le prix décimal ne subit aucun arrondi.
        "unit_price": str(row["unit_price"]),
        "customer_id": None if pd.isna(row["customer_id"]) else row["customer_id"],
        "country": row["country"],
    }


def invalid_lines(batch_number, valid_count, rate):
    """Fabrique des lignes invalides, avec des factures fictives reproductibles."""
    # Le numéro de lot sert de graine : une même commande donne toujours les mêmes lignes.
    generator = random.Random(batch_number)
    count = sum(generator.random() < rate for _ in range(valid_count))
    lines = []
    for index in range(count):
        event = {
            "invoice": f"INVALIDE-{batch_number:05d}-{index + 1:04d}",
            "stock_code": "00000", "description": "LIGNE INVALIDE", "quantity": 1,
            "invoice_date": "2011-12-01T00:00:00", "unit_price": "1.000",
            "customer_id": None, "country": "United Kingdom",
        }
        kind = generator.choice(("json_tronque", "quantite_non_numerique", "prix_absent"))
        if kind == "quantite_non_numerique":
            event["quantity"] = "abc"
        elif kind == "prix_absent":
            del event["unit_price"]
        line = json.dumps(event, ensure_ascii=False)
        lines.append(line[:len(line) // 2] if kind == "json_tronque" else line)
    return lines


def write_batch(output, number, lines):
    """Écrit un lot complet, invisible pour Spark tant qu'il n'est pas terminé."""
    target = output / f"batch_{number:05d}.json"
    # Spark ignore les fichiers dont le nom commence par un point.
    draft = output / f".{target.name}.tmp"
    draft.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    os.replace(draft, target)
    return target


def read_progress(output):
    """Relit les lots déposés : dernier numéro de lot et factures déjà envoyées."""
    last, sent = 0, set()
    for path in output.glob("batch_*.json"):
        last = max(last, int(path.stem.removeprefix("batch_")))
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                sent.add(json.loads(line)["invoice"].strip().upper())
            except json.JSONDecodeError:
                continue  # Ligne volontairement tronquée par --invalid-rate.
    return last, sent


def reset(output):
    """Supprime uniquement les fichiers créés par le simulateur."""
    for pattern in ("batch_*.json", ".batch_*.json.tmp"):
        for path in output.glob(pattern):
            path.unlink()


def simulate(invoices, output=OUTPUT, interval=5, invoices_per_batch=10,
             max_batches=None, invalid_rate=0):
    """Dépose les factures restantes par lots et renvoie le nombre de lots écrits."""
    output.mkdir(parents=True, exist_ok=True)
    last, sent = read_progress(output)
    remaining = [item for item in invoices if item[0] not in sent]
    print(f"{len(invoices)} factures dans la période, {len(remaining)} à envoyer.", flush=True)

    batches = [remaining[i:i + invoices_per_batch]
               for i in range(0, len(remaining), invoices_per_batch)][:max_batches]
    for index, batch in enumerate(batches):
        if index:
            time.sleep(interval)
        number = last + index + 1
        lines = [json.dumps(event, ensure_ascii=False) for _, events in batch for event in events]
        invalid = invalid_lines(number, len(lines), invalid_rate)
        path = write_batch(output, number, lines + invalid)
        print(f"{path.name} : {len(batch)} factures, {len(lines)} lignes, "
              f"{len(invalid)} invalides", flush=True)
    return len(batches)


def parse_arguments(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=float, default=5, help="secondes entre deux lots")
    parser.add_argument("--invoices-per-batch", type=int, default=10, help="factures par lot")
    parser.add_argument("--max-batches", type=int, help="nombre maximal de lots à déposer")
    parser.add_argument("--start", type=date.fromisoformat, default=date(2011, 12, 1),
                        help="premier jour inclus (AAAA-MM-JJ)")
    parser.add_argument("--end", type=date.fromisoformat, default=date(2011, 12, 31),
                        help="dernier jour inclus (AAAA-MM-JJ)")
    parser.add_argument("--invalid-rate", type=float, default=0,
                        help="proportion de lignes invalides ajoutées, entre 0 et 1")
    parser.add_argument("--reset", action="store_true", help="supprime les lots et recommence")
    options = parser.parse_args(arguments)
    if options.interval < 0:
        parser.error("--interval doit être positif ou nul.")
    if options.invoices_per_batch < 1:
        parser.error("--invoices-per-batch doit valoir au moins 1.")
    if options.max_batches is not None and options.max_batches < 1:
        parser.error("--max-batches doit valoir au moins 1.")
    if not 0 <= options.invalid_rate <= 1:
        parser.error("--invalid-rate doit être compris entre 0 et 1.")
    if options.start > options.end:
        parser.error("--start doit précéder --end.")
    return options


def main():
    options = parse_arguments()
    try:
        invoices = load_invoices(options.start, options.end)
        if options.reset:
            reset(OUTPUT)
            print("Lots supprimés. Relancer aussi le job Spark avec --reset : son checkpoint "
                  "ignorerait les nouveaux fichiers de même nom.", flush=True)
        count = simulate(invoices, OUTPUT, options.interval, options.invoices_per_batch,
                         options.max_batches, options.invalid_rate)
        print(f"Simulation terminée : {count} lots déposés dans {OUTPUT}")
    except KeyboardInterrupt:
        print("\nSimulateur arrêté. Relancer sans --reset pour continuer.")


if __name__ == "__main__":
    main()
