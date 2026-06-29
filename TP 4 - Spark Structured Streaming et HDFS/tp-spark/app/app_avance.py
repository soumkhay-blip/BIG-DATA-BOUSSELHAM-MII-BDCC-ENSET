"""TP PySpark - Travail complementaire.

Ameliorations demandees :
  - seuil different selon le type de capteur (temperature vs humidite) ;
  - colonne 'statut' (NORMAL / ANORMAL) ;
  - enregistrement des alertes dans HDFS/local au format Parquet ;
  - affichage des seuls capteurs dont la moyenne depasse un seuil.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, lit, max, min, when
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

SOURCE_PATH = os.getenv("SOURCE_PATH", "file:///opt/stream/capteurs")
CHECKPOINT_STATS = os.getenv("CHECKPOINT_STATS", "file:///opt/checkpoints/avance_stats")
CHECKPOINT_ALERTES = os.getenv("CHECKPOINT_ALERTES", "file:///opt/checkpoints/avance_alertes")
OUTPUT_ALERTES = os.getenv("OUTPUT_ALERTES", "file:///opt/output/alertes")

SEUIL_TEMP = float(os.getenv("SEUIL_TEMP", "35.0"))
SEUIL_HUM = float(os.getenv("SEUIL_HUM", "80.0"))
SEUIL_MOYENNE = float(os.getenv("SEUIL_MOYENNE", "30.0"))

spark = (SparkSession.builder
         .appName("TP PySpark Streaming - Capteurs (avance)")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema_capteurs = StructType([
    StructField("id", IntegerType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("capteur", StringType(), True),
    StructField("valeur", DoubleType(), True),
    StructField("unite", StringType(), True),
])

df_stream = (spark.readStream
             .option("header", "true")
             .option("maxFilesPerTrigger", 1)
             .schema(schema_capteurs)
             .csv(SOURCE_PATH))

# Colonne statut : seuil different selon le type de capteur
df_statut = df_stream.withColumn(
    "statut",
    when((col("capteur").contains("TEMP")) & (col("valeur") > SEUIL_TEMP), lit("ANORMAL"))
    .when((col("capteur").contains("HUM")) & (col("valeur") > SEUIL_HUM), lit("ANORMAL"))
    .otherwise(lit("NORMAL"))
)

# Statistiques + filtre sur la moyenne
stats_capteurs = (df_statut.groupBy("capteur")
                  .agg(
                      avg("valeur").alias("moyenne_valeur"),
                      min("valeur").alias("valeur_min"),
                      max("valeur").alias("valeur_max"),
                      count("*").alias("nombre_mesures"),
                  )
                  .filter(col("moyenne_valeur") > SEUIL_MOYENNE))

# Alertes = lignes ANORMAL, enregistrees en Parquet
alertes = (df_statut.filter(col("statut") == "ANORMAL")
           .select("id", "timestamp", "capteur", "valeur", "unite", "statut"))

query_stats = (stats_capteurs.writeStream
               .outputMode("complete")
               .format("console")
               .option("truncate", "false")
               .option("checkpointLocation", CHECKPOINT_STATS)
               .trigger(processingTime="10 seconds")
               .start())

query_alertes = (alertes.writeStream
                 .outputMode("append")
                 .format("parquet")
                 .option("path", OUTPUT_ALERTES)
                 .option("checkpointLocation", CHECKPOINT_ALERTES)
                 .trigger(processingTime="10 seconds")
                 .start())

spark.streams.awaitAnyTermination()
