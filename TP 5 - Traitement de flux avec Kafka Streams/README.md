# TP5 - Traitement de flux avec Kafka Streams

Trois exercices : (1) nettoyage/validation de texte, (2) analyse meteo,
(3) comptage de clics avec Spring Boot. Kafka tourne dans Docker (mode KRaft,
sans ZooKeeper). Les applications Java se lancent depuis IntelliJ.

## Prerequis
- Docker Desktop demarre.
- JDK 17 (verifier dans IntelliJ : Project Structure -> SDK = 17, et
  Settings -> Build Tools -> Gradle/Maven -> JVM = 17).
- IntelliJ IDEA (les projets sont en Maven).

## 1. Demarrer Kafka
Dans le dossier du projet :
```bash
docker compose up -d
docker compose ps         # kafka doit etre "Up"
```

## 2. Creer les topics
Sous Linux/Mac : `bash creer-topics.sh`. Sous Windows, lance les commandes une par une :
```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic text-input        --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic text-clean        --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic text-dead-letter  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic weather-data      --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic station-averages  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic clicks            --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic click-counts      --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

---
## Exercice 1 - Nettoyage de texte
Ouvre le projet `exercices-1-2` dans IntelliJ, lance `TextCleaningApp`.
Dans un terminal, produis des messages :
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic text-input --bootstrap-server localhost:9092
```
Tape par exemple : `Bonjour Kafka Streams`, `hello world`, ` `, `this is spam message`,
`message contenant hack`.
Verifie les sorties dans deux autres terminaux :
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic text-clean       --from-beginning --bootstrap-server localhost:9092
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic text-dead-letter --from-beginning --bootstrap-server localhost:9092
```
Attendu : "BONJOUR KAFKA STREAMS" et "HELLO WORLD" dans text-clean ; les messages
vides, "spam" et "hack" dans text-dead-letter.

## Exercice 2 - Analyse meteo
Lance `WeatherAnalysisApp`. Produis dans weather-data :
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic weather-data --bootstrap-server localhost:9092
```
Tape :
```
Station1,25.3,60
Station2,35.0,50
Station2,40.0,45
Station1,32.0,70
```
Lis station-averages :
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic station-averages --from-beginning --property print.key=true --bootstrap-server localhost:9092
```
Attendu : Station2 -> 99.5 F / 47.5 % ; Station1 -> 89.6 F / 70.0 %
(Station1,25.3 est filtre car <= 30 C).

## Exercice 3 - Comptage de clics (Spring Boot)
Ouvre le projet `exercice-3-clicks`, lance `ClicksApplication`.
- Page web : http://localhost:8080  -> clique sur "Cliquez ici" plusieurs fois.
- API REST : http://localhost:8080/clicks/count  ou  `curl http://localhost:8080/clicks/count`
La reponse montre le compte par utilisateur + totalClicks, qui augmente a chaque clic.

## Arret
```bash
docker compose down
```

---
## Reponses aux questions

### Exercice 1
1. **Role de text-dead-letter ?** Stocker les messages invalides/rejetes (vides,
   trop longs, mots interdits) au lieu de les perdre. On peut ensuite les
   inspecter, rejouer ou analyser sans bloquer le flux principal.
2. **Pourquoi nettoyer avant de traiter ?** Pour normaliser les donnees (espaces,
   casse) afin que les traitements et validations soient fiables et coherents,
   et eviter qu'un meme contenu echappe a une regle a cause d'un espace ou de la
   casse.
3. **Pourquoi convertir en majuscules avant de verifier les mots interdits ?**
   Pour rendre la detection insensible a la casse : "spam", "Spam", "SPAM"
   doivent tous etre rejetes. En passant tout en majuscules, une seule
   comparaison avec "SPAM" suffit.
4. **Gerer une liste de mots interdits externe ?** Charger la liste depuis un
   fichier (ou une base/Redis) au demarrage, voire la recharger periodiquement
   sans redeployer. On peut aussi l'injecter via configuration (Spring) ou la
   stocker dans une KTable alimentee par un topic de configuration.

### Exercice 2
1. **Pourquoi regrouper par station avant les moyennes ?** Une moyenne se calcule
   par cle : il faut rassembler toutes les mesures d'une meme station pour
   accumuler somme et nombre, sinon on melangerait les stations.
2. **Difference KStream vs KTable ?** Un KStream est un flux d'evenements
   independants (chaque message compte). Une KTable est une vue mise a jour : pour
   une cle donnee, seule la derniere valeur compte (semantique "upsert").
3. **Pourquoi une agregation donne une KTable ?** Le resultat d'une agregation
   evolue dans le temps pour chaque cle ; la KTable represente naturellement cet
   etat courant mis a jour a chaque nouvelle donnee.
4. **Gerer un message mal forme (Station1,error,60) ?** L'entourer d'un try/catch
   (ici via flatMap qui renvoie une liste vide) : la ligne fautive est ignoree
   (ou redirigee vers un dead-letter) sans arreter l'application.
5. **Pourquoi Kafka Streams est adapte ?** Traitement en continu, scalable et
   tolerant aux pannes, avec gestion d'etat (agregations), exactly-once, et une
   API declarative (filter, map, groupBy, aggregate) directement au-dessus de Kafka.

---
## Architecture (a personnaliser dans ton compte-rendu)
- Un broker Kafka (Docker, KRaft) heberge tous les topics.
- Ex1/Ex2 : applications Kafka Streams autonomes (lecture topic -> transformation
  -> ecriture topic).
- Ex3 : Spring Boot = producteur web (bouton -> topic clicks) + topologie Streams
  (comptage -> topic click-counts) + consommateur REST (lecture click-counts ->
  API GET /clicks/count).

## Difficultes rencontrees (a completer avec les tiennes)
Exemples : configuration des listeners Kafka en mode KRaft ; choix des serdes ;
gestion des messages mal formes pour eviter l'arret de l'application ; coordination
des trois roles dans l'exercice 3.
