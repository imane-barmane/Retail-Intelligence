"""Tests du module streaming, dans des dossiers temporaires."""

import json
import threading
from collections import Counter
from datetime import date
from decimal import Decimal

import pandas as pd
import pytest
from pyspark.errors import StreamingQueryException

from streaming import simulator
from streaming import stream_processing as job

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


# Job Spark : des lots de 100 factures gardent les tests rapides.

@pytest.fixture(scope="module")
def spark():
    session = job.build_spark()
    yield session
    session.stop()


@pytest.fixture(scope="module")
def december(invoices, tmp_path_factory):
    """Décembre 2011 complet, sans ligne invalide."""
    folder = tmp_path_factory.mktemp("decembre")
    assert simulator.simulate(invoices, folder, interval=0, invoices_per_batch=100) == 11
    return folder


def run_job(spark, source, folder):
    """Traite tous les fichiers présents puis s'arrête."""
    job.start_stream(spark, source, folder / "sortie", folder / "checkpoint", once=True) \
        .awaitTermination()


def read_output(folder):
    """Renvoie une ligne par lot, triée, après avoir contrôlé les dossiers et les comptages."""
    paths = sorted((folder / "sortie" / "batches").iterdir(), key=lambda p: int(p.name.split("=")[1]))
    assert [path.name for path in paths] == [f"batch_id={i}" for i in range(len(paths))]
    assert all((path / "_SUCCESS").exists() for path in paths)
    frames = [pd.read_parquet(next(path.glob("*.parquet"))) for path in paths]
    assert all(len(frame) == 1 for frame in frames)
    result = pd.concat(frames, ignore_index=True)
    assert (result.lignes_recues == result.lignes_vente + result.lignes_retour
            + result.lignes_autres + result.lignes_invalides).all()
    return result


def check_december(result):
    assert result.chiffre_affaires.sum() == Decimal("614490.920")
    assert result.nb_transactions.sum() == 816
    assert result.quantites_vendues.sum() == 312_647
    assert result.lignes_vente.sum() == 24_753
    assert result.lignes_retour.sum() == 359
    assert result.lignes_autres.sum() == 135
    assert result.montant_retours.sum() == Decimal("-205089.270")
    assert result.date_min.min() == pd.Timestamp("2011-12-01 08:12:00")
    assert result.date_max.max() == pd.Timestamp("2011-12-09 12:50:00")


def line_counts(source):
    return sorted(len(path.read_text(encoding="utf-8").splitlines())
                  for path in source.glob("batch_*.json"))


def test_job_decembre_complet(spark, december, tmp_path):
    folder = tmp_path / "été d'essai"  # Espace, accent et apostrophe dans le chemin.
    run_job(spark, december, folder)
    result = read_output(folder)
    check_december(result)
    assert result.lignes_invalides.sum() == 0 and result.lignes_recues.sum() == 25_247
    # Un fichier JSON donne exactement un lot.
    assert sorted(result.lignes_recues) == line_counts(december)


def test_job_lignes_invalides(spark, invoices, tmp_path):
    source = tmp_path / "entree"
    simulator.simulate(invoices, source, interval=0, invoices_per_batch=100, invalid_rate=0.05)
    run_job(spark, source, tmp_path)
    result = read_output(tmp_path)
    check_december(result)
    assert result.lignes_invalides.sum() == len(read_batches(source)[1]) > 1_000
    assert sorted(result.lignes_recues) == line_counts(source)


def test_job_arret_et_reprise(spark, invoices, tmp_path):
    source = tmp_path / "entree"
    simulator.simulate(invoices, source, interval=0, invoices_per_batch=100, max_batches=4)
    run_job(spark, source, tmp_path)
    first = read_output(tmp_path)
    assert len(first) == 4
    simulator.simulate(invoices, source, interval=0, invoices_per_batch=100)
    run_job(spark, source, tmp_path)
    result = read_output(tmp_path)
    assert len(result) == 11
    check_december(result)
    # Les quatre premiers lots n'ont pas été recalculés.
    assert (result.traite_le[:4] == first.traite_le).all()


def test_job_panne_apres_ecriture(spark, december, tmp_path, monkeypatch):
    process_batch = job.process_batch

    def failing(rows, batch_id, output):
        process_batch(rows, batch_id, output)
        if batch_id == 3:
            raise RuntimeError("panne simulée")

    with monkeypatch.context() as patch:
        patch.setattr(job, "process_batch", failing)
        with pytest.raises(StreamingQueryException, match="panne simulée"):
            run_job(spark, december, tmp_path)
    # Le lot 3 est écrit, mais le checkpoint ne l'a pas validé : il sera rejoué.
    before = read_output(tmp_path)
    assert len(before) == 4
    assert not (tmp_path / "checkpoint" / "commits" / "3").exists()
    run_job(spark, december, tmp_path)
    result = read_output(tmp_path)
    check_december(result)
    assert len(result) == 11 and result.traite_le[3] > before.traite_le[3]


def test_job_arret_demande(spark, invoices, tmp_path):
    """Le drapeau levé par Ctrl+C arrête le flux continu sans laisser de lot à moitié traité."""
    source, stop = tmp_path / "entree", threading.Event()
    simulator.simulate(invoices, source, interval=0, invoices_per_batch=100, max_batches=2)
    query = job.start_stream(spark, source, tmp_path / "sortie", tmp_path / "checkpoint")
    threading.Timer(1, stop.set).start()
    job.follow(query, stop)
    assert not query.isActive and query.exception() is None
    written = len(list((tmp_path / "sortie" / "batches").glob("*/_SUCCESS")))
    assert written == len([p for p in (tmp_path / "checkpoint" / "commits").iterdir() if p.name.isdigit()])


def test_job_lots_sans_vente(spark, invoices, tmp_path):
    """Un lot d'annulations, puis un lot entièrement invalide : 0 et jamais null."""
    source = tmp_path / "entree"
    assert invoices[0][0].startswith("C")
    simulator.simulate(invoices, source, interval=0, invoices_per_batch=1, max_batches=1)
    run_job(spark, source, tmp_path)
    simulator.write_batch(source, 2, simulator.invalid_lines(2, 6, 1))
    run_job(spark, source, tmp_path)
    result = read_output(tmp_path)
    for column in ("chiffre_affaires", "nb_transactions", "quantites_vendues", "lignes_vente"):
        assert list(result[column]) == [0, 0]
    assert result.montant_retours[0] < 0 and result.montant_retours[1] == 0
    assert list(result.lignes_invalides) == [0, 6]
    assert pd.isna(result.date_min[1])  # Aucune ligne valide, donc aucune période.


def test_job_nettoyage(spark, tmp_path):
    """Identifiants normalisés, et ligne illisible écartée même si ses montants sont lisibles."""
    event = {"invoice": " 5000a ", "stock_code": " 85123a ", "description": "SAC", "quantity": 2,
             "invoice_date": "2011-12-01T10:00:00", "unit_price": "1.255", "customer_id": "  ",
             "country": " France "}
    lines = [event, {**event, "invoice": "5000A"}, {**event, "stock_code": "post"},
             {**event, "unit_price": "0.000"}, {**event, "invoice_date": "hier"}]
    simulator.write_batch(tmp_path, 1, [json.dumps(line) for line in lines])
    rows = job.clean(spark.read.schema(job.SCHEMA).json(tmp_path.as_posix())).collect()
    assert [row.transaction_type for row in rows] == ["sale", "sale", "adjustment", "zero_price", "invalid"]
    assert (rows[0].invoice, rows[0].stock_code, rows[0].customer_id, rows[0].country) \
        == ("5000A", "85123A", None, "France")
    assert rows[0].amount == Decimal("2.510")


def make_state(folder, written=(), planned=(), committed=()):
    output, checkpoint = folder / "sortie", folder / "checkpoint"
    for number in written:
        path = output / "batches" / f"batch_id={number}"
        path.mkdir(parents=True)
        (path / "_SUCCESS").touch()
    for name, numbers in (("offsets", planned), ("commits", committed)):
        (checkpoint / name).mkdir(parents=True)
        for number in numbers:
            (checkpoint / name / str(number)).touch()
    return output, checkpoint


@pytest.mark.parametrize("state", [
    {},                                                         # premier démarrage
    {"planned": [0]},                                           # panne pendant le premier lot
    {"written": [0, 1], "planned": [0, 1], "committed": [0, 1]},  # arrêt normal
    {"written": [0, 1], "planned": [0, 1], "committed": [0]},     # panne avant validation
])
def test_job_etat_coherent(tmp_path, state):
    job.check_state(*make_state(tmp_path, **state))


@pytest.mark.parametrize("state", [
    {"written": [0, 1]},                                        # sortie sans checkpoint
    {"written": [0]},                                           # même cas, un seul lot
    {"planned": [0, 1], "committed": [0, 1]},                   # checkpoint sans sortie
    {"written": [0, 2], "planned": [0, 1, 2], "committed": [0, 1, 2]},  # lot manquant
])
def test_job_etat_incoherent(tmp_path, state):
    with pytest.raises(job.IncoherentState, match="--reset"):
        job.check_state(*make_state(tmp_path, **state))


def test_job_reset(tmp_path):
    output, checkpoint = make_state(tmp_path, written=[0], planned=[0], committed=[0])
    job.reset(output, checkpoint)
    assert not output.exists() and not checkpoint.exists()
