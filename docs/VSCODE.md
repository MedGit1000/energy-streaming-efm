# Utiliser le projet dans VS Code

## 1. Ouvrir le dossier

Dans VS Code : **File → Open Folder…**, puis choisissez `energy-streaming-efm`.
Ouvrez **Terminal → New Terminal**. Les commandes suivantes s’exécutent dans ce
terminal, à la racine du projet. Docker Desktop doit être démarré.

Le projet propose l’extension Python et sélectionne l’environnement `.venv`.
Sur une nouvelle installation : `make setup`, puis `make image`.

## 2. Lancer et tester dans le terminal

```bash
make test
make smoke-dev
```

Attendez la fin du petit test complet. Son dernier message indique le dossier
`reports/smoke-…/` contenant les résultats. Le code et les commandes restent visibles
et modifiables dans VS Code.

## 3. Afficher les résultats

Ouvrez un **deuxième terminal** dans VS Code :

```bash
make dashboard
```

Ouvrez <http://127.0.0.1:8090>. Choisissez l’expérience à présenter. Le tableau de
bord affiche les rapports et les dernières mesures enregistrées. **Lire Cassandra**
interroge réellement la base quand les services sont démarrés. La date et le
capteur sélectionnés délimitent cette lecture ; les rapports de validation restent
ceux de l’expérience entière.

Les consultations sont sauvegardées : elles restent présentables après l’arrêt du
cluster. Leur date de lecture est affichée. Aucun hébergement n’est nécessaire.

## 4. Inspecter HDFS comme dans les TP

Pendant que les services sont actifs, ouvrez un troisième terminal :

```bash
docker compose exec -e HADOOP_HEAPSIZE_MAX=128 namenode bash
hdfs dfs -ls /energy
hdfs dfs -ls /energy/runs
exit
```

`docker compose exec` ouvre un terminal dans le NameNode. `exit` ramène au terminal
du Mac. Nos commandes `make` sont des raccourcis définis dans le `Makefile` ; elles
utilisent les mêmes outils Docker, HDFS et Spark que les commandes du TP.

## 5. Terminer la session

Dans le terminal qui sert le tableau de bord : **Ctrl+C**. Dans le premier :

```bash
make stop-dev
```

Les rapports, les mesures enregistrées et les checkpoints sont conservés.

Références VS Code : [terminal intégré](https://code.visualstudio.com/docs/terminal/basics),
[configuration Python](https://code.visualstudio.com/docs/python/settings-reference).
