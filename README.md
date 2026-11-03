# Sensor Anomaly Pipeline

Pipeline Big Data temps réel de maintenance prédictive.

**Résultats clés**
- 23 moteurs sur 25 proches de la panne détectés, 0 fausse alerte sur 34 moteurs sains
- Prédiction de la durée de vie restante : erreur moyenne de 9,8 cycles près de la panne
- 13 096 mesures traitées en temps réel, sans perte ni doublon

Des mesures de capteurs de moteurs sont envoyées en continu dans Kafka, traitées par
Spark Structured Streaming, puis stockées dans HDFS. Deux modèles tournent dans le flux :

- **Isolation Forest** : détecte les moteurs qui s'écartent d'un comportement sain et déclenche une alerte.
- **Random Forest** : prédit la RUL (Remaining Useful Life), le nombre de cycles restants avant la panne.

Les données sont simulées (NASA C-MAPSS) et rejouées par un producer Python.
La méthode est transposable à d'autres équipements (matériel roulant, infrastructures).

## Architecture

```
Producer Python --> Kafka (topic capteurs-raw) --> Spark Structured Streaming --> HDFS
(rejoue le fichier)                                 |  scaler + moyenne glissante (10 cycles)
                                                    |  Isolation Forest --> score d'anomalie + alerte
                                                    |  Random Forest    --> RUL prédite
                                                    '--> HDFS : /brut (mesures) et /resultats
```

## Technologies

Kafka 3.7.1 (mode KRaft), Spark 3.5.3 (Structured Streaming), HDFS (Hadoop),
Python (pandas, scikit-learn), Streamlit pour le dashboard.

## Données

Dataset NASA C-MAPSS (sous-ensemble FD001), des moteurs simulés qui s'usent jusqu'à la panne.
Chaque ligne est une mesure d'un moteur à un cycle : 3 réglages et 21 capteurs.

- `train_FD001.txt` : 100 moteurs suivis jusqu'à la panne (apprentissage).
- `test_FD001.txt` : 100 autres moteurs, jamais vus par les modèles, rejoués dans Kafka.
- `RUL_FD001.txt` : vraie RUL de chaque moteur de test, utilisée uniquement pour évaluer.

Sélection des capteurs : 6 capteurs constants supprimés (1, 5, 10, 16, 18, 19),
puis 3 capteurs peu corrélés à la RUL (6, 9, 14). Il reste 12 capteurs.

## Modèles

**Niveau 1, détection d'anomalies (Isolation Forest).**
Appris uniquement sur les 50 premiers cycles de chaque moteur (comportement sain).
Le score est lissé sur 5 cycles ; l'alerte se déclenche au-dessus d'un seuil de 0,538
(niveau que 99 % des cycles sains ne dépassent pas).
Durée de la phase saine testée à 30, 50 et 80 cycles : résultats équivalents à 30 et 50, moins bons à 80.

**Niveau 2, prédiction de la RUL (Random Forest).**
Entrées : les 12 capteurs standardisés et leur moyenne glissante sur 10 cycles.
RUL plafonnée à 125 pour l'apprentissage (convention de la littérature sur ce dataset).
Séparation apprentissage/test par moteur, pas par ligne, pour éviter les fuites de données.
Trois modèles comparés (Ridge, Random Forest, Gradient Boosting) : Random Forest retenu.

## Résultats

**Niveau 1, alertes (Isolation Forest).**
Sur les 100 moteurs d'apprentissage, 100 sur 100 déclenchent une alerte, en moyenne
58 cycles avant la panne (médiane 45, minimum 19). 2 fausses alertes (plus de 150 cycles avant la panne).
Dans le pipeline temps réel, sur les 100 moteurs de test (jamais vus) : 23 moteurs sur 25
proches de la panne (RUL <= 30) sont en alerte, et 0 sur 34 moteurs sains (RUL >= 100).

**Niveau 2, RUL (Random Forest).** Erreur moyenne absolue (MAE) en cycles, sur 20 moteurs
de test séparés par moteur :

| Modèle | MAE globale | MAE quand RUL <= 50 |
|---|---|---|
| Modèle de référence (moyenne constante) | 36,9 | n.m. |
| Ridge | 16,3 | 16,4 |
| Gradient Boosting | 12,9 | 9,9 |
| **Random Forest (moyenne glissante 10)** | **12,7** | **9,8** |
| Random Forest sans moyenne glissante | 15,2 | 12,5 |

Dans le pipeline, sur les 33 moteurs de test dont la RUL vraie est <= 50, la MAE est de 12,5 cycles
(un seul point par moteur, son dernier cycle).

**Pipeline.** 13 096 mesures traitées, aucune perte entre le fichier source, HDFS brut et HDFS résultats, et aucun doublon dans les résultats.
Micro-lots Spark toutes les 10 secondes (latence de l'ordre de 10 s, non mesurée précisément).

## Limites

- **Données simulées** : le dataset est une simulation NASA de moteurs d'avion, rejouée en flux par un producer.
  Il n'y a ni vrais capteurs ni matériel ferroviaire ; le pipeline reste identique avec une vraie source.
- **Peu de moteurs pour évaluer** : 20 moteurs de test dans le notebook, 33 dans le pipeline.
  Les erreurs (9,8 à 12,5 cycles) varient selon les moteurs choisis et sont à lire comme des ordres de grandeur.
- **Une seule condition de fonctionnement** : le sous-ensemble FD001 n'en a qu'une. Les sous-ensembles FD002 et FD004
  en ont six (comme un changement de saison ou de charge), ce qui provoquerait des fausses alertes avec ce modèle.
- **Plafond de RUL (125) et durée de phase saine** : le plafond reprend une convention de la littérature et n'a pas été testé ;
  la phase saine (50 cycles) a été testée à 30, 50 et 80.
- **État en mémoire** : les 10 derniers cycles de chaque moteur (moyenne glissante) sont gardés dans la mémoire du job Spark.
  Après un plantage, les premières moyennes sont calculées sur moins de cycles.
- **Latence non mesurée** : micro-lots de 10 secondes, sans mesure de bout en bout.

## Améliorations possibles

- Recharger l'historique des 10 derniers cycles depuis HDFS au redémarrage du job.
- Tester d'autres plafonds de RUL (100, 125, 150) et comparer l'alerte par RUL prédite à celle de l'Isolation Forest.
- Évaluer sur FD002 et FD004 (plusieurs conditions de fonctionnement).
- Essayer un modèle séquentiel (LSTM) et mesurer la latence de bout en bout.

## Lancer le projet

Prérequis : Java 8, Kafka 3.7.1 (KRaft), Hadoop/HDFS, Spark 3.5.3, Python 3.10.

```bash
# 0. Environnement Python et données
python3 -m venv .venv && source .venv/bin/activate
pip install pandas numpy scikit-learn kafka-python matplotlib joblib streamlit pyarrow
# placer train_FD001.txt, test_FD001.txt et RUL_FD001.txt (NASA C-MAPSS) dans data/

# 1. Entraîner les modèles (le notebook notebooks/01_exploration.ipynb documente l'exploration)
python models/train.py   # produit models/scaler.pkl, isolation_forest.pkl, rul_rf_fenetre10.pkl

# 2. Démarrer Kafka (terminal dédié) et créer le topic
cd /usr/local/kafka && bin/kafka-server-start.sh config/kraft/server.properties
bin/kafka-topics.sh --create --topic capteurs-raw --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# 3. Préparer HDFS (vérifier avec jps que NameNode et DataNode tournent)
hdfs dfs -mkdir -p /sensor-pipeline/brut /sensor-pipeline/resultats

# 4. Lancer le job Spark (terminal dédié)
export PYSPARK_PYTHON=$HOME/sensor-anomaly-pipeline/.venv/bin/python
/usr/local/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 streaming/pipeline_job.py

# 5. Envoyer les mesures (simulation de capteurs)
python producer/producer.py

# 6. Dashboard
mkdir -p data/resultats && hdfs dfs -get /sensor-pipeline/resultats/*.parquet data/resultats/
streamlit run dashboard/app.py
```
