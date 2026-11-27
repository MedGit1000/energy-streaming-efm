# Campagne de validation complète · Sujet 09 Énergie

Pour le PC Windows de 16 Go du binôme (Docker Desktop en mode WSL 2, déjà installé et
déjà vérifié le 26 novembre : 13 conteneurs démarrés ensemble). Pas de vérification
matérielle à refaire : on repart d'un clone propre et on lance directement les tests
à montrer au professeur. Tout se tape dans le terminal **Ubuntu (WSL)**, jamais dans PowerShell.

## 1. Repartir de zéro (5 min)

1. **Garder le fichier UCI déjà téléchargé** (évite le téléchargement lent) et les anciens
   rapports, puis effacer l'ancien cluster et l'ancien dossier :

   ```bash
   cd ~/energy-streaming-efm
   cp data/raw/household_power_consumption.txt ~/ 2>/dev/null; cp -r reports ~/anciens-rapports 2>/dev/null
   docker compose down -v
   cd ~ && rm -rf ~/energy-streaming-efm
   ```

2. **Cloner la version à jour** depuis notre dépôt, et remettre le fichier UCI :

   ```bash
   git clone https://github.com/MedGit1000/energy-streaming-efm.git ~/energy-streaming-efm
   cd ~/energy-streaming-efm
   mv ~/household_power_consumption.txt data/raw/ 2>/dev/null; ls -lh data/raw/
   ```

3. **Vérifier que c'est la bonne version** :

   ```bash
   make -n campagne
   ```

   On doit lire `bash scripts/full-validation.sh`. Si `make` répond
   `No rule to make target 'campagne'`, ce n'est pas la bonne version : refaire l'étape 2.

## 2. Lancer les tests

```bash
make campagne
```

C'est tout : environ **2 h 15 à 2 h 30**, sans surveillance. Si le temps manque, lancer
d'abord les phases qui comptent le plus à la soutenance, dans cet ordre (environ 2 h) :

```bash
for p in cluster reprise cassandra workers 200k export; do make campagne PHASE=$p; done
```

Le script écrit chaque commande dans `reports/<campagne>/commandes.log`, toute la sortie
dans `console.log`, et une ligne de verdict par phase dans `verdicts.txt`, par exemple :

```text
phase 200k : OK, 200000 livrés, ... acceptés, ... fenêtres, 0 écart ; délai émission -> Cassandra p95 ... ms sur ... observations
```

Une phase en échec est notée `ÉCHEC`, la campagne passe à la suivante ; on la relance
seule avec `make campagne PHASE=<phase>`. Chaque exécution prend un run neuf (identifiant,
topic Kafka et checkpoints neufs) : relancer ne mélange jamais deux essais. À la sortie
d'une phase, même après Ctrl+C, le script redémarre `cassandra2` et `spark-worker2`.

| Phase | Durée | Ce qu'elle montre au professeur |
|---|---|---|
| `cluster` | 10 à 20 min | **2 workers Spark, 3 DataNodes, 2 nœuds Cassandra, 3 brokers** ; fichier UCI dans HDFS et `hdfs fsck -files -blocks -locations` |
| `prepare` | 5 min | Fichier complet (2 075 259 lignes) lu dans HDFS par Spark : 2 049 280 propres, 25 979 rejets, plan physique, seuil 4,31 kW recalculé |
| `200k` | 45 min | Rejeu de **200 000 mesures**, **comparaison flux / batch**, **délai p95** émission → Cassandra (≥ 100 observations), `kafka-topics --describe`, 3 requêtes Cassandra |
| `defauts` | 8 min | **Doublons** et **retards** injectés, comptés par la déduplication et la watermark |
| `reprise` | 10 min | **Panne 1 : kill -9 du flux** en plein rejeu, relance sur les checkpoints : 0 perdu, 0 écart |
| `cassandra` | 25 min | **Panne 2 : cassandra2 arrêté**, écritures et lectures à ONE puis à QUORUM, retour du nœud |
| `workers` | 25 min | **1 puis 2 workers**, 3 essais chacun, **médiane** |
| `nosql` | 2 min | `nodetool status`, `nodetool getendpoints`, avant / après sur Cassandra |
| `export` | 1 min | L'archive à renvoyer (section 5, toujours en dernier) |

Pendant la campagne, ne rien lancer d'autre sur le cluster (une seule application Spark à la fois).

## 3. Deux captures à faire pendant la phase `200k`

- `http://localhost:8080` dans Windows : **2 workers ALIVE**, une application en `RUNNING`.
- `http://localhost:4040`, onglet **Executors** : un exécuteur sur chaque worker.

Enregistrer les deux captures en PNG dans `reports/<campagne>/`
(`explorer.exe "$(wslpath -w reports)"` ouvre ce dossier dans Windows).

## 4. Dépannage

| Symptôme | Correction |
|---|---|
| `$'\r': command not found` ou `ARRÊT : fins de ligne Windows (CRLF)` | Le dépôt a été cloné depuis Windows. Recloner depuis Ubuntu (section 1, étape 2). |
| `port is already allocated` (8080, 8888, 9870...) | Une autre pile tourne. `docker ps`, l'arrêter, puis `make campagne PHASE=cluster`. |
| `Topologie ... attendu 2 3 2 3` qui dure | Cassandra démarre ses deux nœuds l'un après l'autre (environ 2 min 30, le script attend 10 min). Sinon `docker compose restart cassandra2`. |
| Application Spark en `WAITING`, ou `une application Spark occupe encore les 4 cœurs` | `docker compose exec jupyter pkill -f spark-submit`, puis relancer la phase. |
| Conteneur `Exited (137)`, Windows qui rame | Mémoire trop juste : fermer navigateur et IDE, relancer la phase. |
| `ARRÊT : Docker ne répond pas` | Démarrer Docker Desktop, *Settings → Resources → WSL Integration* : Ubuntu activé. |
| Téléchargement UCI très lent | Copier le fichier `household_power_consumption.txt` dans `data/raw/` avant `make campagne`. |

## 5. Pour finir : exporter et renvoyer les résultats

Toujours la dernière étape, même si une phase a échoué (la campagne complète la lance déjà
en dernier ; la refaire après avoir ajouté les captures ne coûte qu'une minute) :

```bash
make campagne PHASE=export
cat reports/validation-*/verdicts.txt
explorer.exe "$(wslpath -w reports)"
```

Renvoyer **le seul fichier** `reports/validation-AAAAMMJJ-HHMMSS-results.zip` (quelques Mo),
plus une capture de `verdicts.txt`. Une ligne `À VÉRIFIER` ou `ÉCHEC` se renvoie telle quelle :
un résultat négatif expliqué compte dans le rapport.

Côté étudiant, à la racine du projet :

```bash
unzip -o ~/Downloads/validation-*-results.zip -d .
make dashboard        # http://127.0.0.1:8090 liste les runs de la campagne
```

La démonstration de soutenance (2 min, avec une panne) a son propre script :
[DEMO_SOUTENANCE.md](DEMO_SOUTENANCE.md).
