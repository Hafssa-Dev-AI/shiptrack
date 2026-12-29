
# ============================================================
# PROJET SHIPTRACK - PERSONNE 2 : SPARK ET STOCKAGE
# ============================================================

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ------------------------------------------------------------
# 1. CREATION DE LA SESSION SPARK
# ------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("ShipTrack")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "3")

    # Configuration du stockage compatible S3 (Silo)
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")

    .getOrCreate()
)


# ------------------------------------------------------------
# 2. DEFINITION DU SCHEMA DES DONNEES AIS
# ------------------------------------------------------------

schema = """
    mmsi LONG,
    ship_name STRING,
    event_time TIMESTAMP,
    lat DOUBLE,
    lon DOUBLE,
    speed DOUBLE,
    heading INT
"""


# ------------------------------------------------------------
# 3. LECTURE DES DONNEES DEPUIS KAFKA
# ------------------------------------------------------------

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "ais.positions")
    .option("startingOffsets", "earliest")
    .load()
)


# ------------------------------------------------------------
# 4. CONVERSION DU JSON EN COLONNES ET NETTOYAGE
# ------------------------------------------------------------

ships = (
    raw.select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data")
    )
    .select("data.*")

    # Garder uniquement les positions avec MMSI et date valides
    .where(
        F.col("mmsi").isNotNull()
        & F.col("event_time").isNotNull()
    )
)


# ------------------------------------------------------------
# 5. STOCKAGE DES POSITIONS BRUTES EN PARQUET DANS S3
# ------------------------------------------------------------

ships_with_day = ships.withColumn(
    "day",
    F.to_date("event_time")
)

raw_query = (
    ships_with_day.writeStream
    .format("parquet")
    .option("path", "s3a://shiptrack/raw")
    .option(
        "checkpointLocation",
        "s3a://shiptrack/checkpoints/raw"
    )
    .partitionBy("day")
    .trigger(processingTime="30 seconds")
    .start()
)


# ------------------------------------------------------------
# 6. FONCTION POUR ENREGISTRER LES RESULTATS DANS POSTGRESQL
# ------------------------------------------------------------

def save_to_postgres(table_name):

    def write_batch(dataframe, batch_id):

        (
            dataframe.write
            .format("jdbc")
            .option(
                "url",
                "jdbc:postgresql://postgres:5432/shiptrack"
            )
            .option("driver", "org.postgresql.Driver")
            .option("dbtable", table_name)
            .option("user", "shiptrack")
            .option("password", os.environ["PG_PASSWORD"])
            .mode("append")
            .save()
        )

    return write_batch


# ------------------------------------------------------------
# 7. NOMBRE DE NAVIRES PAR MINUTE
# ------------------------------------------------------------

counts = (
    ships

    # Accepter les données qui arrivent avec 2 minutes de retard
    .withWatermark("event_time", "2 minutes")

    # Regrouper les positions dans des fenêtres d'une minute
    .groupBy(
        F.window("event_time", "1 minute")
    )

    # Compter approximativement les MMSI distincts
    .agg(
        F.approx_count_distinct("mmsi").alias("ships")
    )

    # Garder le début de la fenêtre et le nombre de navires
    .select(
        F.col("window.start").alias("window_start"),
        F.col("ships")
    )
)


counts_query = (
    counts.writeStream
    .outputMode("append")
    .foreachBatch(save_to_postgres("ships_per_minute"))
    .option(
        "checkpointLocation",
        "s3a://shiptrack/checkpoints/counts"
    )
    .start()
)


# ------------------------------------------------------------
# 8. DETECTION DES NAVIRES A L'ARRET
# ------------------------------------------------------------

stopped = (
    ships

    # Watermark de 2 minutes pour gérer les données en retard
    .withWatermark("event_time", "2 minutes")

    # Regrouper par fenêtre de 10 minutes et par navire
    .groupBy(
        F.window("event_time", "10 minutes"),
        F.col("mmsi")
    )

    # Calculer la vitesse maximale et le nombre de positions
    .agg(
        F.max("speed").alias("max_speed"),
        F.count("*").alias("positions")
    )

    # Un navire est considéré arrêté si :
    # - sa vitesse maximale est inférieure à 0,5 nœud
    # - il possède au moins 3 positions
    .where(
        (F.col("max_speed") < 0.5)
        & (F.col("positions") >= 3)
    )

    # Préparer les colonnes pour PostgreSQL
    .select(
        F.col("window.start").alias("window_start"),
        F.col("mmsi"),
        F.col("max_speed"),
        F.col("positions")
    )
)


stopped_query = (
    stopped.writeStream
    .outputMode("append")
    .foreachBatch(save_to_postgres("stopped_ships"))
    .option(
        "checkpointLocation",
        "s3a://shiptrack/checkpoints/stopped"
    )
    .start()
)


# ------------------------------------------------------------
# 9. MAINTENIR LES TROIS TRAITEMENTS ACTIFS
# ------------------------------------------------------------

print("========================================")
print(" SHIPTRACK : SPARK EST DEMARRE")
print("========================================")
print("1. Positions brutes vers S3 / Parquet")
print("2. Nombre de navires par minute")
print("3. Detection des navires a l'arret")
print("========================================")

spark.streams.awaitAnyTermination()
