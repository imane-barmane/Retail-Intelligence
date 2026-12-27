"""Tests du module streaming, dans des dossiers temporaires."""

import json
from collections import Counter
from datetime import date
from decimal import Decimal

import pandas as pd
import pytest

from streaming import simulator

FIELDS = ["invoice", "stock_code", "description", "quantity", "invoice_date",
          "unit_price", "customer_id", "country"]


@pytest.fixture(scope="module")
def invoices():
    return simulator.load_invoices(date(2011, 12, 1), date(2011, 12, 31))


def read_batches(output):
    """Renvoie {nom du fichier : événements valides} et la liste des lignes invalides."""
    batches, invalid = {}, []
    for path in sorted(output.glob("batch_*.json")):
        batches[path.name] = []
        for line in path.read_text(encoding="utf-8").splitlines():
            if "INVALIDE" in line:
                invalid.append(line)
            else:
                batches[path.name].append(json.loads(line))
    return batches, invalid


def contents(output):
    return {path.name: path.read_bytes() for path in output.iterdir()}


def expected_events(invoices):
    return [event for _, events in invoices for event in events]


def sent_events(output):
    return [event for events in read_batches(output)[0].values() for event in events]


def test_simulateur_factures_entieres_sans_doublon(invoices, tmp_path):
    assert simulator.simulate(invoices, tmp_path, interval=0) == 102
    batches, _ = read_batches(tmp_path)
    files_by_invoice = {}
    for name, events in batches.items():
        for event in events:
            files_by_invoice.setdefault(event["invoice"], set()).add(name)
    assert len(files_by_invoice) == 1015
    assert all(len(names) == 1 for names in files_by_invoice.values())
    # Même contenu et même ordre que la source : ni perte, ni doublon.
    assert sent_events(tmp_path) == expected_events(invoices)
    assert len(sent_events(tmp_path)) == 25_247


def test_simulateur_fidele_a_la_source(invoices):
    """Compare les événements aux lignes sources, lues indépendamment du simulateur."""
    source = pd.read_parquet(simulator.SOURCE)
    source = source[source["invoice_date"] >= "2011-12-01"]
    events = expected_events(invoices)
    assert all(list(event) == FIELDS for event in events)
    assert all(isinstance(event["unit_price"], str) for event in events)
    assert sum(event["quantity"] * Decimal(event["unit_price"]) for event in events) \
        == source["amount"].sum()
    dates = [event["invoice_date"] for event in events]
    assert dates == sorted(dates) and dates[0] == "2011-12-01T08:12:00"

    def key(row):
        return tuple(None if pd.isna(value) else value for value in row)

    columns = ["invoice_source", "stock_code_source", "quantity", "unit_price",
               "customer_id", "country"]
    names = ["invoice", "stock_code", "quantity", "unit_price", "customer_id", "country"]
    expected = Counter(map(key, source[columns].astype({"unit_price": str}).itertuples(index=False)))
    assert Counter(tuple(event[name] for name in names) for event in events) == expected
    missing = sum(event["description"] is None for event in events)
    assert missing == (source["description_status"] != "original").sum() == 15


def test_simulateur_reprise_identique(invoices, tmp_path):
    complete, resumed = tmp_path / "complet", tmp_path / "reprise"
    simulator.simulate(invoices, complete, interval=0, invalid_rate=0.05)
    assert simulator.simulate(invoices, resumed, interval=0, max_batches=3, invalid_rate=0.05) == 3
    simulator.simulate(invoices, resumed, interval=0, invalid_rate=0.05)
    assert contents(resumed) == contents(complete)
    # Une fois tout envoyé, une nouvelle relance n'ajoute rien.
    assert simulator.simulate(invoices, resumed, interval=0) == 0


def test_simulateur_reprise_autre_taille_de_lot(invoices, tmp_path):
    simulator.simulate(invoices, tmp_path, interval=0, max_batches=2)
    simulator.simulate(invoices, tmp_path, interval=0, invoices_per_batch=37)
    assert sent_events(tmp_path) == expected_events(invoices)


def test_simulateur_panne_pendant_ecriture(invoices, tmp_path, monkeypatch):
    simulator.simulate(invoices, tmp_path, interval=0, max_batches=2)

    def failure(*_):
        raise OSError("panne simulée")

    with monkeypatch.context() as patch:
        patch.setattr(simulator.os, "replace", failure)
        with pytest.raises(OSError, match="panne simulée"):
            simulator.simulate(invoices, tmp_path, interval=0)
    # Seul un brouillon caché reste : Spark ne voit aucun lot incomplet.
    assert (tmp_path / ".batch_00003.json.tmp").exists()
    assert not (tmp_path / "batch_00003.json").exists()
    simulator.simulate(invoices, tmp_path, interval=0)
    assert sent_events(tmp_path) == expected_events(invoices)
    assert not list(tmp_path.glob(".*"))


def test_simulateur_lignes_invalides(invoices, tmp_path):
    simulator.simulate(invoices, tmp_path, interval=0, invalid_rate=0.05)
    _, invalid = read_batches(tmp_path)
    assert sent_events(tmp_path) == expected_events(invoices)
    assert 0.04 < len(invalid) / 25_247 < 0.06
    kinds = Counter()
    for line in invalid:
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            kinds["json_tronque"] += 1
            continue
        kinds["prix_absent" if "unit_price" not in event else event["quantity"]] += 1
    assert set(kinds) == {"json_tronque", "prix_absent", "abc"}


def test_simulateur_reset(tmp_path):
    for name in ("batch_00001.json", ".batch_00002.json.tmp", "notes.txt"):
        (tmp_path / name).write_text("{}", encoding="utf-8")
    simulator.reset(tmp_path)
    assert [path.name for path in tmp_path.iterdir()] == ["notes.txt"]


def test_simulateur_facture_sur_deux_dates(tmp_path):
    """Une facture à cheval sur minuit reste entière et dans une seule période."""
    source = tmp_path / "source.parquet"
    rows = [("A", "2011-12-01 23:59:00"), ("B", "2011-12-02 00:00:00"), ("A", "2011-12-02 00:01:00")]
    pd.DataFrame([{
        "invoice": invoice, "invoice_source": invoice, "stock_code_source": "10000",
        "description": "TEST", "description_status": "original", "quantity": 1,
        "invoice_date": pd.Timestamp(moment), "unit_price": Decimal("1.000"),
        "customer_id": None, "country": "France",
    } for invoice, moment in rows]).to_parquet(source)

    def sizes(start, end):
        found = simulator.load_invoices(date(2011, 12, start), date(2011, 12, end), source)
        return [(invoice, len(events)) for invoice, events in found]

    assert sizes(1, 2) == [("A", 2), ("B", 1)]
    assert sizes(1, 1) == [("A", 2)]
    assert sizes(2, 2) == [("B", 1)]


@pytest.mark.parametrize("arguments", [
    ["--interval", "-1"], ["--invoices-per-batch", "0"], ["--max-batches", "0"],
    ["--invalid-rate", "2"], ["--start", "2011-12-09", "--end", "2011-12-01"],
])
def test_simulateur_options_invalides(arguments):
    with pytest.raises(SystemExit):
        simulator.parse_arguments(arguments)


def test_simulateur_ctrl_c(invoices, tmp_path, monkeypatch, capsys):
    def interruption(_):
        raise KeyboardInterrupt

    monkeypatch.setattr(simulator, "OUTPUT", tmp_path)
    monkeypatch.setattr(simulator, "load_invoices", lambda *_: invoices)
    monkeypatch.setattr(simulator.time, "sleep", interruption)
    monkeypatch.setattr("sys.argv", ["simulator.py"])
    simulator.main()  # L'interruption est interceptée, sans trace d'erreur.
    assert "Simulateur arrêté" in capsys.readouterr().out
    assert [path.name for path in tmp_path.iterdir()] == ["batch_00001.json"]
