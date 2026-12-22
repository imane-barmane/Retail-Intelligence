"""Test manuel en lecture seule de la connexion PySpark à MySQL."""

import os
import sys
import warnings
from getpass import GetPassWarning, getpass
from pathlib import Path

from py4j.protocol import Py4JError
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession

JAR = Path(__file__).resolve().parents[1] / "libs" / "mysql-connector-j-9.7.0.jar"
URL = "jdbc:mysql://localhost:3306/retail_intelligence"
USER = "retail_user"
DRIVER = "com.mysql.cj.jdbc.Driver"
QUERIES = (
    "SELECT 1 AS connexion",
    "SELECT VERSION() AS version_mysql",
    "SELECT DATABASE() AS base_active",
)


def main() -> int:
    if not JAR.is_file():
        print(f"Connecteur introuvable : {JAR}. Voir libs/README.md.", file=sys.stderr)
        return 1

    password = ""
    spark = None
    status = 0
    step = "saisie du mot de passe"
    try:
        # Refuser le mode de secours de getpass si la saisie risque d'être visible.
        with warnings.catch_warnings():
            warnings.simplefilter("error", GetPassWarning)
            password = getpass(f"Mot de passe MySQL de {USER} : ")

        step = "démarrage de Spark"
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        # Charger le pilote dès la création de la session, même sous Windows.
        spark = (
            SparkSession.builder.appName("RetailIntelligenceJDBC")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "50")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.jars", JAR.as_uri())
            .getOrCreate()
        )

        # Chaque appel à show() déclenche la lecture JDBC, sans accès aux tables.
        for query in QUERIES:
            step = query
            print(f"\n{query}", flush=True)
            (
                spark.read.format("jdbc")
                .option("url", URL)
                .option("driver", DRIVER)
                .option("user", USER)
                .option("password", password)
                .option("query", query)
                .load()
                .show(truncate=False)
            )
        print("Les trois requêtes JDBC ont réussi.")
    except (EOFError, GetPassWarning):
        print(
            "Saisie masquée indisponible. Utilisez un terminal interactif.",
            file=sys.stderr,
        )
        status = 1
    except KeyboardInterrupt:
        print("\nTest interrompu.", file=sys.stderr)
        status = 130
    except (
        Py4JError,
        PySparkException,
        OSError,
        RuntimeError,
        TypeError,
        ValueError,
    ) as exc:
        # Ne pas afficher les options JDBC ni une trace pouvant contenir des secrets.
        detail = str(exc).splitlines() or [type(exc).__name__]
        message = detail[0]
        if password:
            message = message.replace(password, "***")
        print(
            f"Échec pendant {step} ({type(exc).__name__}) : {message}", file=sys.stderr
        )
        status = 1
    finally:
        if spark is not None:
            try:
                spark.stop()
            except (
                Py4JError,
                PySparkException,
                OSError,
                RuntimeError,
                TypeError,
                ValueError,
            ) as exc:
                print(
                    f"Erreur à la fermeture de Spark ({type(exc).__name__}).",
                    file=sys.stderr,
                )
                status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
