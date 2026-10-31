import os
import joblib
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType

HDFS = "hdfs://localhost:9000/sensor-pipeline"
MODELES = os.path.expanduser("~/sensor-anomaly-pipeline/models")
SEUIL = 0.538
CAPTEURS = ["capteur2", "capteur3", "capteur4", "capteur7", "capteur8", "capteur11",
            "capteur12", "capteur13", "capteur15", "capteur17", "capteur20", "capteur21"]

scaler = joblib.load(f"{MODELES}/scaler.pkl")
iso = joblib.load(f"{MODELES}/isolation_forest.pkl")
rf = joblib.load(f"{MODELES}/rul_rf_fenetre10.pkl")

champs = [StructField("moteur", IntegerType()), StructField("cycle", IntegerType())]
champs += [StructField(f"reglage{i}", DoubleType()) for i in range(1, 4)]
champs += [StructField(f"capteur{i}", DoubleType()) for i in range(1, 22)]
schema = StructType(champs)

spark = SparkSession.builder.appName("pipeline-capteurs").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# mémoire du job : les 10 derniers cycles de chaque moteur
etat = pd.DataFrame()

def traiter(batch_df, batch_id):
    global etat
    nouveau = batch_df.toPandas()
    if nouveau.empty:
        return

    # 1) copie brute dans HDFS
    batch_df.write.mode("append").parquet(f"{HDFS}/brut")

    # 2) mise à l'échelle des nouvelles mesures
    nouveau = nouveau.sort_values(["moteur", "cycle"]).reset_index(drop=True)
    nouveau = nouveau[["moteur", "cycle"] + CAPTEURS].copy()
    nouveau[CAPTEURS] = scaler.transform(nouveau[CAPTEURS])
    nouveau["nouveau"] = True

    # 3) on ajoute l'historique gardé en mémoire
    comb = pd.concat([etat, nouveau], ignore_index=True)
    comb = comb.sort_values(["moteur", "cycle"]).reset_index(drop=True)
    masque = comb["nouveau"].astype(bool)

    # 4) moyenne glissante sur 10 cycles
    moy = comb.groupby("moteur")[CAPTEURS].transform(lambda s: s.rolling(10, min_periods=1).mean())
    moy.columns = [c + "_moy" for c in CAPTEURS]
    X = pd.concat([comb[CAPTEURS], moy], axis=1)

    # 5) niveau 1 : score d'anomalie, lissé sur 5 cycles, puis alerte
    comb.loc[masque, "anomalie"] = -iso.score_samples(comb.loc[masque, CAPTEURS])
    comb["anomalie_lisse"] = comb.groupby("moteur")["anomalie"].transform(
        lambda s: s.rolling(5, min_periods=1).mean())
    comb["alerte"] = comb["anomalie_lisse"] > SEUIL

    # 6) niveau 2 : RUL prédite
    comb.loc[masque, "rul_predite"] = rf.predict(X[masque])

    # 7) résultats dans HDFS
    res = comb[masque][["moteur", "cycle", "anomalie", "anomalie_lisse", "rul_predite", "alerte"]]
    spark.createDataFrame(res).write.mode("append").parquet(f"{HDFS}/resultats")

    # 8) on garde seulement les 10 derniers cycles de chaque moteur
    comb["nouveau"] = False
    etat = comb.groupby("moteur").tail(10)[["moteur", "cycle", "anomalie"] + CAPTEURS + ["nouveau"]]
    print(f"lot {batch_id} : {len(res)} mesures traitées")

flux = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "capteurs-raw")
        .option("startingOffsets", "earliest")
        .load())

mesures = (flux.select(from_json(col("value").cast("string"), schema).alias("m"))
           .select("m.*"))

requete = (mesures.writeStream
           .foreachBatch(traiter)
           .option("checkpointLocation", f"{HDFS}/checkpoints/pipeline")
           .trigger(processingTime="10 seconds")
           .start())
requete.awaitTermination()
