# TP - PySpark Structured Streaming - Capteurs

Application Spark Structured Streaming qui lit des fichiers CSV deposes
progressivement, calcule des statistiques par capteur en continu et detecte
les valeurs anormales. Version Docker (Spark master + worker), source = dossier
local monte (HDFS tolere : voir variante plus bas).

## Structure
```
tp-spark/
  docker-compose.yml        Spark master + worker
  app/app.py                application principale
  app/app_avance.py         travail complementaire
  data/                     les 3 CSV sources (capteurs_1/2/3.csv)
  stream/capteurs/          dossier surveille par le streaming (vide au depart)
  checkpoints/              checkpoints Spark
  output/                   sortie Parquet (travail complementaire)
```

## Prerequis
- Docker Desktop installe et demarre.

## Etapes d'execution

### 1. Demarrer le cluster Spark
Dans le dossier du projet :
```bash
docker compose up -d
```
Verifier : interface web du master sur http://localhost:8080 (1 worker connecte).

### 2. Lancer l'application streaming
Dans un terminal, lancer spark-submit DANS le conteneur master :
```bash
docker exec -it spark-master spark-submit --master spark://spark-master:7077 /opt/app/app.py
```
Laisse ce terminal ouvert : il affiche les resultats a chaque micro-batch.
Au depart, le dossier surveille est vide, donc les tables sont vides.

### 3. Deposer les fichiers progressivement
Dans un AUTRE terminal (sur l'hote), copie les CSV un par un dans le dossier
surveille. Spark les detecte automatiquement :
```bash
# Windows PowerShell
Copy-Item data\capteurs_1.csv stream\capteurs\
# attendre ~10s, observer la console Spark, puis :
Copy-Item data\capteurs_2.csv stream\capteurs\
Copy-Item data\capteurs_3.csv stream\capteurs\
```
(Sur Mac/Linux : `cp data/capteurs_1.csv stream/capteurs/`)

### 4. Observer
La console Spark (terminal de l'etape 2) affiche apres chaque fichier :
- la table des statistiques par capteur (moyenne, min, max, nombre) ;
- les alertes (valeurs > 35), ex. 40.7 et 45.3.

### 5. Arreter
```bash
# Ctrl+C dans le terminal spark-submit, puis :
docker compose down
```

### Travail complementaire
Memes etapes mais avec `app_avance.py` (statut NORMAL/ANORMAL, seuils par type,
alertes en Parquet dans output/) :
```bash
docker exec -it spark-master spark-submit --master spark://spark-master:7077 /opt/app/app_avance.py
```

## Variante HDFS (optionnelle, plus lourde)
Si tu veux la vraie source HDFS, ajoute ces services au docker-compose :
```yaml
  namenode:
    image: bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8
    environment:
      - CLUSTER_NAME=tp
      - CORE_CONF_fs_defaultFS=hdfs://namenode:8020
    ports: ["9870:9870"]
  datanode:
    image: bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8
    environment:
      - CORE_CONF_fs_defaultFS=hdfs://namenode:8020
      - SERVICE_PRECONDITION=namenode:9870
    depends_on: [namenode]
```
Creer les dossiers HDFS :
```bash
docker exec -it namenode hdfs dfs -mkdir -p /streaming/capteurs
docker exec -it namenode hdfs dfs -mkdir -p /streaming/checkpoints/capteurs_stats
docker exec -it namenode hdfs dfs -mkdir -p /streaming/checkpoints/capteurs_alertes
```
Lancer l'app avec les chemins HDFS :
```bash
docker exec -it spark-master bash -c "\
  SOURCE_PATH=hdfs://namenode:8020/streaming/capteurs \
  CHECKPOINT_STATS=hdfs://namenode:8020/streaming/checkpoints/capteurs_stats \
  CHECKPOINT_ALERTES=hdfs://namenode:8020/streaming/checkpoints/capteurs_alertes \
  spark-submit --master spark://spark-master:7077 /opt/app/app.py"
```
Deposer les fichiers dans HDFS :
```bash
docker cp data/capteurs_1.csv namenode:/tmp/
docker exec -it namenode hdfs dfs -put /tmp/capteurs_1.csv /streaming/capteurs/
```

---

## Reponses aux 10 questions de comprehension

**1. Pourquoi un schema explicite ?**
En streaming, le flux demarre avant qu'il y ait des donnees, donc Spark ne peut
pas inferer le schema (l'inference exigerait de lire un echantillon). Le schema
explicite garantit des types corrects et stables, evite une lecture couteuse et
fiabilise le parsing des CSV.

**2. Role du checkpoint ?**
Il sauvegarde l'etat d'avancement du flux : offsets des fichiers deja traites et
etat des agregations. Il permet de reprendre apres un arret ou une panne sans
retraiter ni perdre de donnees, et soutient la garantie exactly-once.

**3. Difference append vs complete ?**
`append` n'ecrit que les nouvelles lignes (sorties sans agregation, ou avec
watermark). `complete` reecrit toute la table de resultats a chaque micro-batch ;
c'est necessaire pour les agregations sans watermark, car les agregats evoluent
quand de nouvelles donnees arrivent.

**4. Pourquoi maxFilesPerTrigger ?**
Pour limiter le nombre de fichiers traites par micro-batch. Cela controle le
debit, maitrise la memoire, et surtout (en TP) permet d'observer la progression
fichier par fichier.

**5. Redemarrage avec le meme checkpoint ?**
Spark reprend exactement la ou il s'etait arrete : il ne retraite pas les fichiers
deja consommes, restaure l'etat des agregations et continue. (Un changement
incompatible de logique ou de schema peut faire echouer la reprise.)

**6. Pourquoi micro-batch ?**
Par defaut, Structured Streaming decoupe le flux en petits lots traites a chaque
trigger ; chaque micro-batch est un job Spark classique. Ce n'est donc pas du
traitement evenement par evenement (sauf mode continuous experimental), mais une
succession de mini-batchs : d'ou le terme "micro-batch".

**7. Quand Kafka plutot que HDFS comme source ?**
Quand on veut un vrai temps reel a faible latence, un flux d'evenements a haut
debit, plusieurs producteurs/consommateurs, de la retention et du replay, et des
garanties de livraison. HDFS-comme-source convient pour des fichiers deposes
periodiquement (latence plus elevee, oriente lots de fichiers).

**8. Enregistrer les stats dans HDFS au lieu de la console ?**
Remplacer le sink console par un sink fichier. Attention : une agregation en mode
`complete` n'est pas supportee par le sink fichier (qui n'accepte qu'`append`).
Deux solutions : (a) ajouter un watermark + `outputMode("append")`, ou (b) utiliser
`foreachBatch` pour ecrire la table agregee a chaque batch en overwrite :
```python
def ecrire(df_batch, epoch_id):
    df_batch.write.mode("overwrite").parquet("file:///opt/output/stats")
stats_capteurs.writeStream.outputMode("complete").foreachBatch(ecrire) \
    .option("checkpointLocation", CHECKPOINT_STATS).start()
```

**9. Batch classique vs Structured Streaming ?**
Le batch traite un jeu de donnees fini, une seule fois, puis se termine. Le
streaming traite un flux non borne en continu, par micro-batchs, en maintenant un
etat entre les batchs et en reprenant via checkpoint. L'API DataFrame est la meme
pour les deux (API unifiee batch/streaming).

**10. Pourquoi complete pour les agregations ?**
Parce qu'un agregat (moyenne, min, max, count par capteur) peut changer quand de
nouvelles mesures arrivent pour une cle deja vue. En `append`, une ligne ne peut
sortir que lorsqu'elle est definitive (jamais, sans watermark). `complete` reemet
toute la table a jour a chaque batch, refletant les agregats courants.
