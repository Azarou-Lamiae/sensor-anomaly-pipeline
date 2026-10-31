import json
import time
import pandas as pd
from kafka import KafkaProducer

cols = ["moteur", "cycle", "reglage1", "reglage2", "reglage3"] + [f"capteur{i}" for i in range(1, 22)]
df = pd.read_csv("data/test_FD001.txt", sep=r"\s+", header=None, names=cols)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# on envoie les mesures cycle par cycle, moteur par moteur
for _, ligne in df.iterrows():
    message = ligne.to_dict()
    message["moteur"] = int(message["moteur"])
    message["cycle"] = int(message["cycle"])
    producer.send("capteurs-raw", message)
    print("envoyé : moteur", message["moteur"], "cycle", message["cycle"])
    time.sleep(0.05)

producer.flush()
