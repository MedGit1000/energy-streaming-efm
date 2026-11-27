# Démonstration de soutenance · Sujet 09 Énergie

Soutenance de 8 minutes, questions comprises : 1 min de problème, 2 min
d'architecture et de choix de Cassandra, **2 min de démonstration avec une panne**,
1 min de résultats contre la référence et de limites, 2 min de questions.
Ce document est le script des 2 minutes de démonstration.

Comme en TP : pour chaque étape, **on prédit d'abord**, on lance la commande, on
constate, puis on dit la phrase prévue. Si l'observation ne correspond pas à la
prédiction, on le dit : un écart expliqué vaut mieux qu'un écart caché.

## La machine

- La pile complète du sujet 09 (3 brokers Kafka, HDFS à 3 DataNodes, 2 workers Spark,
  2 nœuds Cassandra) demande environ 8 Go pour Docker, donc **un PC de 16 Go**.
  Le README du cluster le dit : sur 8 Go, le sujet 09 ne passe pas.
- La démonstration se fait donc sur **le PC de 16 Go du binôme**, avec `compose.yaml`
  seul, préparé selon [FULL_TEST_RUNBOOK.md](FULL_TEST_RUNBOOK.md).
- Le Mac M3 de 8 Go sert aux **répétitions** avec la topologie réduite de
  développement (`make up-dev`, `make smoke-dev`, voir [DEVELOPMENT_MAC.md](DEVELOPMENT_MAC.md)) :
  un seul worker et un seul nœud Cassandra actifs. On y répète l'enchaînement des
  commandes, pas les mesures.

## Avant la soutenance : check-list (J-1 puis H-30 min)

1. [ ] Images présentes, pas besoin d'internet : `make image` puis `docker compose pull --ignore-buildable` la veille.
2. [ ] Docker a au moins 8 Go ; `make doctor` indique `full_cluster_ram_requirement_met: true`.
3. [ ] Cluster démarré **30 min avant** : `make up`, puis `make status` ; Cassandra met environ 2 min 30 s à démarrer ses deux nœuds.
4. [ ] `make cassandra-noeuds` : 2 nœuds `UN`. `make workers` : 2 workers `ALIVE`. `make hdfs-rapport` : 3 DataNodes vivants.
5. [ ] Fichier UCI dans HDFS : `make upload`, puis `make hdfs-blocs` montre des blocs à 2 copies.
6. [ ] Run de démonstration neuf, avec son topic (un run = un topic = des checkpoints) :

   ```bash
   RUN=demo-$(date -u +%Y%m%d%H%M)
   demo() { docker compose exec -T -e ENERGY_RUN_ID="$RUN" -e ENERGY_TOPIC="energy-$RUN" \
       -e ENERGY_THRESHOLD_KW=4.31 -e ENERGY_MAX_OFFSETS=50 jupyter "$@"; }
   demo python -m energy_streaming.cli init-topic
   ```

   Garder ces deux lignes (`RUN=...` et `demo() ...`) dans **chaque** terminal ouvert.
   Le seuil 4,31 kW vient de la calibration ([STATUS.md](STATUS.md#alert-threshold-calibration)).
7. [ ] Terminal A (flux, reste visible à l'écran) : `demo spark-submit /workspace/jobs/stream.py`,
   attendre la ligne `Flux prêt : audit, accept et windows démarrées`.
8. [ ] Une répétition complète la veille sur le PC de 16 Go, avec un autre `RUN`, jusqu'à
   `demo spark-submit /workspace/jobs/validate.py` : son `comparison.json` sert de plan B.
9. [ ] Terminal C : `make dashboard`, puis http://127.0.0.1:8090 ouvert sur le run de répétition.
10. [ ] Vidéo de secours de 2 à 3 minutes sur le bureau, lisible hors ligne.
11. [ ] Navigateur fermé sauf l'onglet du tableau de bord et http://localhost:4040 (Spark).

## Minute 0 de la soutenance : lancer le producteur

Pendant que l'on présente le problème, le terminal B rejoue 300 mesures réelles du
24 décembre 2006, à 5 messages par seconde (une minute d'envoi), avec un pic étiqueté
et des retards :

```bash
demo python -m energy_streaming.cli replay --file /workspace/data/raw/household_power_consumption.txt \
    --start 10600 --count 300 --rate 5 --spike-line 10651 --spike-kw 9 --delay-every 50 --delay-rows 64
```

`--delay-rows 64` renvoie une mesure sur 50 avec 64 lignes de retard, soit 64 minutes en
temps de l'événement : au-delà de la watermark de 10 minutes. Dans le terminal A, les
lignes `micro-lot n : k mesures écrites` et `micro-lot n : k fenêtres écrites` défilent.

## Les 2 minutes de démonstration

### Étape 1 · La répartition (15 s)

- **Prédiction :** la partition (run, capteur, jour) est sur les deux nœuds Cassandra (RF 2 sur 2 nœuds) ; le topic a 3 partitions avec un leader et 2 copies chacune.
- **Commande :**

  ```bash
  make cassandra-cle RUN=$RUN DAY=2006-12-24
  make kafka-topic RUN=$RUN
  ```

- **On doit voir :** deux adresses IP pour la clé ; pour le topic, `PartitionCount: 3`, `ReplicationFactor: 2` et des leaders répartis entre les brokers.
- **À dire :** « Les mesures d'une journée d'un capteur forment une seule partition Cassandra, copiée sur les deux nœuds. Côté Kafka, la clé du message est le capteur : même clé, même partition, donc l'ordre des mesures d'un capteur est garanti. »

### Étape 2 · Le pic et le retard (25 s)

- **Prédiction :** le pic de 9 kW fait monter `max_kw` dans les fenêtres qui le contiennent. L'alerte dépend de la moyenne sur 5 minutes, donc un seul pic ne suffit pas toujours. Les mesures arrivées 64 minutes en retard sont écartées et **comptées**.
- **Commande :**

  ```bash
  demo python -m energy_streaming.cli query recent --day 2006-12-24 --limit 5
  demo python -m energy_streaming.cli metrics
  ```

  Ou, dans le tableau de bord, choisir le run, `house01`, `2006-12-24`, puis **Lire Cassandra**.
- **On doit voir :** dans les fenêtres, `max_kw` à 9 et `is_alert` selon la moyenne ; dans `metrics`, `late_rows_dropped_by_state_operators` supérieur à 0.
- **À dire :** « Un pic n'est pas une panne : notre règle d'alerte est une moyenne de 5 minutes au-dessus de 4,31 kW, avec au moins 3 mesures. Les retardataires au-delà de 10 minutes ne sont pas perdus en silence : ils sont comptés et restent dans le journal HDFS. »

### Étape 3 · Arrêt brutal puis reprise sur checkpoint (35 s)

- **Prédiction :** après un `kill -9` du driver, la relance repart des offsets notés dans le checkpoint HDFS : les numéros de micro-lot continuent au lieu de repartir de 0, et aucun événement n'est perdu ni compté deux fois.
- **Commande :**

  ```bash
  make panne-flux                                    # terminal B : kill -9 du driver
  demo spark-submit /workspace/jobs/stream.py        # terminal A : même run, mêmes checkpoints
  ```

  (Équivalent : `make reprise-flux RUN=$RUN SEUIL=4.31`. Sans le même seuil, le contrat du run refuse la reprise, c'est voulu.)
- **On doit voir :** le terminal A s'arrête net ; à la relance, `Flux prêt`, puis des micro-lots dont le numéro suit le dernier d'avant la panne.
- **À dire :** « Kafka a gardé les messages et leurs offsets. Spark a noté dans HDFS les offsets lus et l'état des fenêtres. Un micro-lot interrompu est rejoué, et comme chaque fenêtre a une clé fixe (capteur, jour, début de fenêtre), la réécriture remplace la ligne : pas de doublon. Nous ne promettons pas l'exactly-once de bout en bout : c'est de l'au-moins-une-fois vers une écriture idempotente. »

### Étape 4 · Comparaison flux / batch (15 s)

- **Prédiction :** sur les mêmes mesures acceptées, 0 fenêtre différente.
- **Commande :** dans le tableau de bord, ouvrir le run de répétition de la veille : bloc de comparaison (`comparison.json`).
  Le calcul en direct (`demo spark-submit /workspace/jobs/validate.py`) prend plus d'une minute et attend que le flux libère les cœurs : on le lance après la soutenance si le jury le demande.
- **On doit voir :** fenêtres attendues = fenêtres stockées, écarts = 0.
- **À dire :** « Le batch relit d'un coup dans HDFS les mesures acceptées, refait les fenêtres avec la même fonction, et une jointure complète avec Cassandra compte toute fenêtre manquante ou différente. »

### Étape 5 · Un nœud Cassandra arrêté : ONE contre QUORUM (30 s)

- **Prédiction :** avec 2 copies, une lecture en `ONE` répond avec un seul nœud ; en `QUORUM`, elle échoue, car le quorum de 2 copies est 2.
- **Commande :**

  ```bash
  make panne-cassandra                               # docker compose stop cassandra2, puis nodetool status
  make lecture-one RUN=$RUN DAY=2006-12-24
  make lecture-quorum RUN=$RUN DAY=2006-12-24
  make retour-cassandra
  ```

- **On doit voir :** `nodetool status` montre `DN` pour le nœud arrêté ; `lecture-one` affiche des fenêtres ; `lecture-quorum` répond `Cannot achieve consistency level QUORUM` (ou `Unavailable`). Le flux, réglé en `ONE`, continue d'écrire.
- **À dire :** « Répliquer, c'est pouvoir lire malgré une panne, au prix de la cohérence choisie. En ONE, on lit la copie restante ; en QUORUM, Cassandra refuse plutôt que de répondre avec une seule copie. C'est notre choix pour un flux d'écritures continues : la disponibilité d'abord. »

Fin de la démonstration. Relancer `make retour-cassandra` si ce n'est pas fait, et laisser le flux tourner pour les questions.

## Plan B

Si une commande échoue ou si le temps manque :

1. **Ne pas déboguer devant le jury.** Dire ce qui était attendu, puis passer au plan B.
2. **Rapports sauvegardés :** `make dashboard`, puis http://127.0.0.1:8090. Le tableau de bord
   relit les rapports enregistrés (`reports/<run>/`) : mesures, fenêtres, alertes, comparaison
   batch, indicateurs. Les lectures Cassandra sauvegardées gardent leur date de capture : on
   précise que ce n'est pas du direct.
3. **Vidéo de secours** (2 à 3 min) : la même démonstration enregistrée lors de la répétition.
4. Si le PC de 16 Go n'est pas disponible : la topologie réduite sur le Mac (`make smoke-dev`)
   montre le trajet complet sur la fixture synthétique (5 mesures, 9 fenêtres, 1 alerte,
   0 écart). Le dire clairement : un worker et un nœud Cassandra actifs, pas la topologie
   du sujet.

## Répéter sur le Mac de 8 Go

```bash
make up-dev                     # étapes successives ; cassandra2 et spark-worker2 restent arrêtés
make smoke-dev                  # trajet complet sur la fixture, rapport dans reports/smoke-*/
make cassandra-noeuds           # un nœud UN, l'autre DN : la lecture QUORUM échoue déjà
make lecture-one RUN=<smoke-...> DAY=2007-01-01
make lecture-quorum RUN=<smoke-...> DAY=2007-01-01
make stop-dev
```

On y répète l'ordre des commandes et les phrases, pas les chiffres : les mesures de
débit, de délai p95 et de passage de 1 à 2 workers viennent uniquement du PC de 16 Go.

## Questions probables

- **« Dix fois plus de données, qu'est-ce qui casse ? »** Le débit du producteur unique et
  la mémoire des workers d'abord ; les partitions Cassandra restent bornées à une journée
  d'un capteur. Répondre avec les mesures de la campagne, pas avec une estimation.
- **« Pourquoi Cassandra et pas Redis comme le sujet 10 ? »** Un historique relu par
  (capteur, jour), des écritures continues, deux copies sur disque : Redis sert des
  compteurs en mémoire, pas un historique de mesures.
- **« Et si vous relancez deux fois ? »** Mêmes clés, mêmes lignes : le nombre de mesures,
  de fenêtres et d'alertes ne bouge pas (vérifié sur la fixture : 6 puis 12 livraisons,
  toujours 5 mesures, 9 fenêtres, 1 alerte).
