#!/usr/bin/env bash
# Campagne de validation complète du sujet 09 (PC de 16 Go, compose.yaml seul).
#
#     bash scripts/full-validation.sh            toutes les phases, dans l'ordre, puis l'archive
#     bash scripts/full-validation.sh 200k       une seule phase (relance après un échec)
#     make campagne PHASE=200k                   la même chose depuis make
#
# Phases : cluster prepare 200k defauts reprise cassandra workers nosql export
# Chaque exécution d'une phase prend un run neuf (identifiant, topic et checkpoints neufs) :
# relancer une phase ne mélange jamais deux essais.
# Preuves : reports/<campagne>/ (verdicts.txt, console.log, commandes.log, fichiers <phase>-*).
set -euo pipefail
cd "$(dirname "$0")/.."

PHASES=(cluster prepare 200k defauts reprise cassandra workers nosql export)
RAW=/workspace/data/raw/household_power_consumption.txt
SEUIL=4.31   # seuil calibré (p95 de la semaine de référence), le même pour tous les runs

mkdir -p reports
[[ -f reports/campagne.env ]] ||
    printf 'EFM_SUITE=validation-%s\n' "$(date -u +%Y%m%d-%H%M%S)" > reports/campagne.env
source reports/campagne.env
E="reports/$EFM_SUITE"
mkdir -p "$E"

# --- Outils -----------------------------------------------------------------------

abandon() { printf 'ARRÊT : %s\n' "$*" >&2; exit 1; }
verdict() { printf 'phase %s : %s\n' "$PHASE" "$*" | tee -a "$E/verdicts.txt"; }
nouveau_run() { echo "$EFM_SUITE-$1-$(date +%H%M%S)"; }

dc() {  # docker compose, avec la commande exacte notée dans commandes.log
    printf '%s $ docker compose %s\n' "$(date +%T)" "$*" >> "$E/commandes.log"
    docker compose "$@"
}

app() {  # run consistance commande... : exécuter dans le conteneur driver (jupyter)
    local run=$1 consistance=$2
    shift 2
    dc exec -T -e "ENERGY_RUN_ID=$run" -e "ENERGY_TOPIC=${SUJET_KAFKA:-energy-$run}" \
        -e "ENERGY_THRESHOLD_KW=$SEUIL" -e "ENERGY_CONSISTENCY=$consistance" \
        -e ENERGY_KEYSPACE=energy -e ENERGY_CASSANDRA_HOSTS=cassandra1,cassandra2 \
        -e ENERGY_WINDOW_MINUTES=5 -e ENERGY_SLIDE_MINUTES=1 -e ENERGY_WATERMARK_MINUTES=10 \
        -e ENERGY_MIN_SAMPLES=3 -e ENERGY_PARTITIONS=4 -e ENERGY_TRIGGER_SECONDS=5 \
        -e "ENERGY_MAX_OFFSETS=${MAX_OFFSETS:-1000}" jupyter "$@" < /dev/null
}

maitre() {  # expression Python sur l'état JSON du master Spark (d)
    curl -fsS http://127.0.0.1:8080/json/ |
        python3 -c "import json, sys; d = json.load(sys.stdin); print($1)"
}

topologie() {  # « workers DataNodes Cassandra-UN brokers », attendu : 2 3 2 3
    local w d c k
    w=$(maitre 'sum(x["state"] == "ALIVE" for x in d["workers"])' 2>/dev/null || true)
    d=$(docker compose exec -T namenode hdfs dfsadmin -report 2>/dev/null |
        sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' || true)
    c=$(docker compose exec -T cassandra1 nodetool status 2>/dev/null | grep -c '^UN' || true)
    k=$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server kafka1:9092 2>/dev/null | grep -c '(id:' || true)
    echo "${w:-0} ${d:-0} ${c:-0} ${k:-0}"
}

attendre_topologie() {  # jusqu'à 10 min : Cassandra met environ 2 min 30 à démarrer ses deux nœuds
    local i etat
    for i in $(seq 60); do
        etat=$(topologie)
        [[ $etat == "2 3 2 3" ]] && return 0
        echo "Topologie (workers, DataNodes, Cassandra UN, brokers) : $etat, attendu 2 3 2 3 ($i/60)"
        sleep 5
    done
    abandon "topologie incomplète ($etat) : voir docker compose ps et la section Dépannage du runbook"
}

attendre_workers() {  # n : le master doit voir exactement n workers vivants
    local i
    for i in $(seq 36); do
        [[ $(maitre 'sum(x["state"] == "ALIVE" for x in d["workers"])' 2>/dev/null) == "$1" ]] && return 0
        sleep 5
    done
    abandon "le master Spark ne voit pas $1 worker(s) vivant(s)"
}

spark_libre() {  # une seule application à la fois : sinon elle attend des cœurs (WAITING)
    local i
    for i in $(seq 24); do
        [[ $(maitre 'len(d["activeapps"])' 2>/dev/null) == 0 ]] && return 0
        sleep 5
    done
    abandon "une application Spark occupe encore les 4 cœurs (http://127.0.0.1:8080)"
}

soumettre() {  # run consistance job [options] : spark-submit sur le cluster
    local run=$1 consistance=$2 job=$3
    shift 3
    spark_libre
    app "$run" "$consistance" spark-submit "/workspace/jobs/$job" "$@"
}

duree() { sed -n 's/^Durée totale : \([0-9.]*\) s.*/\1/p' "$1" | tail -n 1; }

flux_demarrer() {  # run consistance journal : flux en arrière-plan, attendre « Flux prêt »
    local run=$1 consistance=$2 journal=$3 i
    spark_libre
    app "$run" "$consistance" spark-submit /workspace/jobs/stream.py > "$journal" 2>&1 &
    STREAM_PID=$!
    for i in $(seq 60); do
        grep -q 'Flux prêt' "$journal" && { echo "Flux prêt : $run"; return 0; }
        kill -0 "$STREAM_PID" 2>/dev/null || break
        sleep 5
    done
    abandon "le flux $run n'a pas démarré : voir $journal"
}

flux_arreter() {  # arrêt propre (TERM), puis KILL après 60 s
    local i
    [[ -n ${STREAM_PID:-} ]] || return 0
    docker compose exec -T jupyter pkill -TERM -f /workspace/jobs/stream.py || true
    for i in $(seq 30); do
        kill -0 "$STREAM_PID" 2>/dev/null || break
        sleep 2
    done
    docker compose exec -T jupyter pkill -KILL -f /workspace/jobs/stream.py || true
    wait "$STREAM_PID" || true
    STREAM_PID=
}

nettoyer() {  # toujours : aucun driver ni producteur orphelin, aucun nœud laissé arrêté
    set +e
    flux_arreter
    docker compose exec -T jupyter pkill -f 'energy_streaming.cli replay' > /dev/null 2>&1
    docker compose start cassandra2 spark-worker2 > /dev/null 2>&1
}

produire() {  # run consistance nombre débit [options du producteur]
    local run=$1 consistance=$2 nombre=$3 debit=$4
    shift 4
    echo "Producteur : $nombre mesures à $debit/s (environ $((nombre / ${debit%.*} / 60 + 1)) min)" >&2
    app "$run" "$consistance" python -m energy_streaming.cli replay --file "$RAW" \
        --count "$nombre" --rate "$debit" "$@"
}

bilan() {  # label run expression : expression Python sur les rapports du run
    # q = quality.json, c = comparison.json, m = indicateurs, p = p95 de requête, n = avant/après NoSQL
    python3 - "$E/$1-metrics.json" "reports/$2" "$3" <<'PY'
import json, sys
from pathlib import Path
from statistics import median
from types import SimpleNamespace as N

def lire(chemin):
    try:
        return json.loads(Path(chemin).read_text(), object_hook=lambda d: N(**d))
    except OSError:
        return N()

r = Path(sys.argv[2])
m = lire(sys.argv[1])
q, c = lire(r / "quality.json"), lire(r / "comparison.json")
p, n = lire(r / "query-benchmark.json"), lire(r / "nosql-benchmark.json")
print(eval(sys.argv[3]))
PY
}

juge() {  # label run condition texte : une ligne de verdict, OK ou À VÉRIFIER
    local etat="À VÉRIFIER"
    [[ $(bilan "$1" "$2" "$3") == True ]] && etat=OK
    verdict "$etat, $(bilan "$1" "$2" "$4")"
}

repartition_run() {  # label run : copies Kafka et exécuteurs Spark, pendant que le flux tourne
    dc exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 \
        --describe --topic "energy-$2" > "$E/$1-kafka-topic.log" || true
    curl -fsS "http://127.0.0.1:4040/api/v1/applications/$(curl -fsS http://127.0.0.1:4040/api/v1/applications |
        python3 -c 'import json, sys; print(json.load(sys.stdin)[0]["id"])')/executors" \
        > "$E/$1-spark-executeurs.json" || true
}

valider() {  # label run consistance : vidage depuis le checkpoint, comparaison batch, indicateurs
    soumettre "$2" "$3" stream.py --drain-and-exit 2>&1 | tee "$E/$1-vidage.log"
    # Un écart flux / batch fait sortir validate.py en code 1 : il est consigné, pas caché.
    soumettre "$2" "$3" validate.py 2>&1 | tee "$E/$1-validation.log" || true
    app "$2" "$3" python -m energy_streaming.cli metrics > "$E/$1-metrics.json"
}

mesure_flux() {  # label run consistance nombre débit [options] : flux vivant, rejeu, arrêt, vidage, comparaison
    local label=$1 run=$2 consistance=$3
    shift 3
    app "$run" "$consistance" python -m energy_streaming.cli init-topic > "$E/$label-topic.json"
    flux_demarrer "$run" "$consistance" "$E/$label-flux.log"
    repartition_run "$label" "$run"
    produire "$run" "$consistance" "$@" | tee "$E/$label-producteur.json"
    sleep 30   # quelques déclenchements de 5 s : le flux vivant rattrape son retard
    flux_arreter
    valider "$label" "$run" "$consistance"
}

# --- Phases -----------------------------------------------------------------------

phase_cluster() {  # topologie complète, source dans HDFS, répartition des blocs
    if [[ ! -f data/raw/household_power_consumption.txt ]]; then
        PYTHONPATH=src python3 -m energy_streaming.cli download | tee "$E/cluster-telechargement.json"
    fi
    sha256sum data/raw/household_power_consumption.txt | tee "$E/cluster-source-sha256.txt"
    dc build jupyter
    dc up -d
    attendre_topologie
    dc ps > "$E/cluster-services.log"
    curl -fsS http://127.0.0.1:8080/json/ > "$E/cluster-spark-master.json"
    dc exec -T namenode hdfs dfsadmin -report > "$E/cluster-hdfs-report.log"
    dc exec -T cassandra1 nodetool status > "$E/cluster-cassandra-status.log"
    dc exec -T kafka1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka1:9092 \
        > "$E/cluster-kafka-brokers.log"
    dc exec -T namenode hdfs dfs -mkdir -p /energy/raw
    dc exec -T namenode hdfs dfs -put -f /donnees/household_power_consumption.txt /energy/raw/
    dc exec -T namenode hdfs fsck /energy/raw/household_power_consumption.txt -files -blocks -locations \
        > "$E/cluster-hdfs-fsck.log"
    local blocs
    blocs=$(sed -n 's/^ *Total blocks (validated):[[:space:]]*\([0-9]*\).*/\1/p' "$E/cluster-hdfs-fsck.log")
    grep -q 'is HEALTHY' "$E/cluster-hdfs-fsck.log" || abandon "fichier HDFS non sain : voir $E/cluster-hdfs-fsck.log"
    verdict "OK, 2 workers Spark, 3 DataNodes, 2 nœuds Cassandra UN, 3 brokers ; fichier HDFS HEALTHY en $blocs blocs de 16 Mo à 2 copies"
}

phase_prepare() {  # profil qualité du fichier complet (2 M lignes, HDFS -> Parquet) et calibration
    attendre_topologie
    local run
    run=$(nouveau_run prepare)
    soumettre "$run" ONE prepare.py 2>&1 | tee "$E/prepare-spark.log"
    soumettre "$(nouveau_run calibration)" ONE calibrate.py \
        --input "hdfs://namenode:8020/energy/runs/$run/source-quality/clean" \
        --baseline-start 2006-12-17 2>&1 | tee "$E/prepare-calibration.log"
    local etat="À VÉRIFIER"
    grep -q 2049280 "$E/prepare-spark.log" && grep -q 25979 "$E/prepare-spark.log" && etat=OK
    verdict "$etat, 2 049 280 lignes propres et 25 979 rejets attendus, $(duree "$E/prepare-spark.log") s sur 2 workers ; seuil calibré dans prepare-calibration.log (attendu 4,31 kW)"
}

phase_200k() {  # rejeu de 200 000 mesures : débit, délai p95, comparaison batch, requêtes
    attendre_topologie
    local run kind
    run=$(nouveau_run 200k)
    echo "$run" > "$E/200k-run.txt"
    mesure_flux 200k "$run" ONE 200000 100
    for kind in measurements recent alerts; do
        app "$run" ONE python -m energy_streaming.cli query "$kind" --day 2006-12-16 > "$E/200k-requete-$kind.json"
    done
    app "$run" ONE python -m energy_streaming.cli benchmark-query --day 2006-12-16 --repetitions 100 \
        > "$E/200k-requete-p95.json"
    juge 200k "$run" \
        'q.delivered_messages == 200000 and c.expected_windows == c.stored_windows > 0 and c.mismatched_windows == 0 and m.p95_requirement_met' \
        'f"{q.delivered_messages} livrés, {q.accepted_unique} acceptés, {c.stored_windows}/{c.expected_windows} fenêtres, {c.mismatched_windows} écart ; délai émission -> Cassandra p95 {round(m.measurement_ack_p95_ms or 0)} ms sur {m.measurement_latency_observations} observations ; {round(median(m.processed_rows_per_second_by_query.audit))} lignes/s (médiane audit)"'
}

phase_defauts() {  # doublons et retards injectés, comptés
    attendre_topologie
    local run
    run=$(nouveau_run doublons)
    mesure_flux doublons "$run" ONE 200 10 --duplicate-every 10
    juge doublons "$run" 'q.delivered_messages == 220 and c.mismatched_windows == 0' \
        'f"doublons : {q.delivered_messages} livrés dont 20 doublons injectés, {m.duplicate_rows_dropped} écartés par la déduplication, {q.accepted_unique} acceptés, {c.mismatched_windows} écart"'
    run=$(nouveau_run retards)
    # Micro-lots de 50 offsets : la watermark avance entre les lots, un retard de 64 min est écarté.
    MAX_OFFSETS=50 mesure_flux retards "$run" ONE 300 5 --delay-every 20 --delay-rows 64
    juge retards "$run" 'm.late_rows_dropped_by_state_operators > 0' \
        'f"retards : {q.delivered_messages} livrés, {m.late_rows_dropped_by_state_operators} lignes écartées par la watermark (10 min), {q.valid_unique_not_accepted} valides non acceptées, {c.mismatched_windows} fenêtre(s) en écart avec le batch, à expliquer"'
}

phase_reprise() {  # kill -9 du driver en plein rejeu, reprise sur checkpoint
    attendre_topologie
    local run producteur
    run=$(nouveau_run reprise)
    app "$run" ONE python -m energy_streaming.cli init-topic > "$E/reprise-topic.json"
    flux_demarrer "$run" ONE "$E/reprise-flux-avant.log"
    produire "$run" ONE 10000 25 > "$E/reprise-producteur.json" 2>&1 &
    producteur=$!
    sleep 90   # plusieurs micro-lots et checkpoints écrits
    dc exec -T namenode hdfs dfs -ls "/energy/runs/$run/checkpoints/*/commits" > "$E/reprise-checkpoints-avant.log" || true
    echo "Arrêt brutal du driver (kill -9) à $(date +%T), producteur toujours actif"
    dc exec -T jupyter pkill -KILL -f /workspace/jobs/stream.py
    wait "$STREAM_PID" || true
    STREAM_PID=
    flux_demarrer "$run" ONE "$E/reprise-flux-apres.log"   # même run : mêmes checkpoints
    wait "$producteur"
    sleep 30
    flux_arreter
    dc exec -T namenode hdfs dfs -ls "/energy/runs/$run/checkpoints/*/commits" > "$E/reprise-checkpoints-apres.log" || true
    valider reprise "$run" ONE
    juge reprise "$run" 'q.delivered_messages == 10000 and q.valid_unique_not_accepted == 0 and c.mismatched_windows == 0' \
        'f"driver tué après 90 s puis relancé sur ses checkpoints ; {q.delivered_messages} livrés, {q.accepted_unique} acceptés, {q.valid_unique_not_accepted} perdu, {c.mismatched_windows} écart flux/batch (aucun double compte)"'
}

sondes() {  # run label : lecture et écriture à ONE puis QUORUM, cassandra2 arrêté
    local niveau sortie lecture ecriture
    for niveau in ONE QUORUM; do
        sortie=$(dc exec -T cassandra1 cqlsh -e "CONSISTENCY $niveau; SELECT count(*) FROM energy.measurements_by_day WHERE run_id='$1' AND sensor_id='house01' AND day='2006-12-16';" 2>&1) || true
        printf '%s\n' "--- lecture $niveau" "$sortie" >> "$E/$2-sondes.log"
        lecture=réussie
        grep -qiE 'error|unavailable|timeout|nohost' <<< "$sortie" && lecture=refusée
        sortie=$(dc exec -T cassandra1 cqlsh -e "CONSISTENCY $niveau; INSERT INTO energy.measurements_by_day (run_id, sensor_id, day, event_time, event_id, power_kw) VALUES ('$1-sonde', 'house01', '2006-12-16', '2006-12-16 17:24:00+0000', 'sonde-$niveau', 0.0);" 2>&1) || true
        printf '%s\n' "--- écriture $niveau" "$sortie" >> "$E/$2-sondes.log"
        ecriture=réussie
        grep -qiE 'error|unavailable|timeout|nohost' <<< "$sortie" && ecriture=refusée
        printf 'lecture %s %s, écriture %s %s ; ' "$niveau" "$lecture" "$niveau" "$ecriture"
    done
}

phase_cassandra() {  # cassandra2 arrêté pendant les écritures, à ONE puis à QUORUM
    local niveau label run producteur etat resultat
    for niveau in ONE QUORUM; do
        attendre_topologie
        label="cassandra-${niveau,,}"
        run=$(nouveau_run "$label")
        app "$run" "$niveau" python -m energy_streaming.cli init-topic > "$E/$label-topic.json"
        flux_demarrer "$run" "$niveau" "$E/$label-flux.log"
        produire "$run" "$niveau" 10000 25 > "$E/$label-producteur.json" 2>&1 &
        producteur=$!
        sleep 60
        dc stop cassandra2
        sleep 10   # le temps que cassandra1 voie le nœud DN
        dc exec -T cassandra1 nodetool status > "$E/$label-noeud-arrete.log" || true
        resultat=$(sondes "$run" "$label")
        sleep 60
        etat="toujours actif"
        kill -0 "$STREAM_PID" 2>/dev/null || etat="arrêté (écritures refusées, voir $label-flux.log)"
        dc start cassandra2
        attendre_topologie
        dc exec -T cassandra1 nodetool status > "$E/$label-noeud-revenu.log"
        wait "$producteur"
        sleep 30
        flux_arreter
        valider "$label" "$run" "$niveau"
        juge "$label" "$run" 'c.mismatched_windows == 0' \
            "f\"écritures à $niveau : flux $etat pendant 70 s de panne ; sondes : $resultat après retour du nœud {c.stored_windows}/{c.expected_windows} fenêtres, {c.mismatched_windows} écart\""
    done
}

phase_workers() {  # 1 puis 2 workers, 3 essais chacun : batch 2 M lignes et vidage de 20 000 messages
    attendre_topologie
    local arriere w t run SUJET_KAFKA
    arriere=$(nouveau_run bench-source)
    app "$arriere" ONE python -m energy_streaming.cli init-topic > "$E/workers-topic.json"
    produire "$arriere" ONE 20000 1000 > "$E/workers-producteur.json"
    SUJET_KAFKA="energy-$arriere"   # tous les essais vident le même arriéré Kafka
    printf 'workers\tessai\tbatch_2M_s\tflux_20k_s\n' > "$E/workers-essais.tsv"
    for w in 1 2; do
        if [[ $w == 1 ]]; then dc stop spark-worker2; else dc start spark-worker2; fi
        attendre_workers "$w"
        curl -fsS http://127.0.0.1:8080/json/ > "$E/workers-w$w-maitre.json"
        for t in 1 2 3; do
            run=$(nouveau_run "bench-w$w-t$t")
            soumettre "$run" ONE prepare.py > "$E/workers-w$w-t$t-batch.log" 2>&1
            soumettre "$run" ONE stream.py --drain-and-exit > "$E/workers-w$w-t$t-flux.log" 2>&1
            printf '%s\t%s\t%s\t%s\n' "$w" "$t" "$(duree "$E/workers-w$w-t$t-batch.log")" \
                "$(duree "$E/workers-w$w-t$t-flux.log")" | tee -a "$E/workers-essais.tsv"
        done
    done
    verdict "OK, $(python3 - "$E/workers-essais.tsv" "$E/workers-mediane.json" <<'PY'
import csv, json, sys
from statistics import median
lignes = list(csv.DictReader(open(sys.argv[1]), delimiter="\t"))
res = {w: {k: median(float(l[k]) for l in lignes if l["workers"] == w) for k in ("batch_2M_s", "flux_20k_s")}
       for w in ("1", "2")}
res["cache"] = "non vidé entre essais ; même machine, mêmes réglages Spark"
json.dump(res, open(sys.argv[2], "w"), indent=2)
print(f"médianes de 3 essais : batch 2 M lignes {res['1']['batch_2M_s']:.1f} s (1 worker) contre "
      f"{res['2']['batch_2M_s']:.1f} s (2 workers) ; vidage 20 000 messages {res['1']['flux_20k_s']:.1f} s "
      f"contre {res['2']['flux_20k_s']:.1f} s")
PY
)"
}

phase_nosql() {  # répartition Cassandra et mesure avant / après sur le run 200k
    attendre_topologie
    [[ -f $E/200k-run.txt ]] || abandon "lancer d'abord la phase 200k"
    local run
    run=$(cat "$E/200k-run.txt")
    dc exec -T cassandra1 nodetool status energy > "$E/nosql-nodetool-status.log"
    dc exec -T cassandra1 nodetool getendpoints energy windows_by_day "$run:house01:2006-12-17" \
        > "$E/nosql-getendpoints.log" || true
    app "$run" ONE python /workspace/jobs/benchmark_cassandra.py --sensor house01 --day 2006-12-17 \
        --repetitions 100 > "$E/nosql-avant-apres.json"
    juge 200k "$run" 'n.results_equal' \
        'f"10 dernières fenêtres, {n.measurements.descending_natural_scan.observations} mesures : avant (tri croissant) {n.measurements.ascending_reverse_scan.median_ms:.2f} ms, après (tri décroissant) {n.measurements.descending_natural_scan.median_ms:.2f} ms en médiane ; répliques {n.replicas} ; p95 requête par clé de partition {p.p95_ms:.1f} ms"'
}

phase_export() {  # une archive à renvoyer
    verdict "OK, archive $(python3 scripts/export_validation.py "$EFM_SUITE")"
}

# --- Lancement --------------------------------------------------------------------

if [[ -n ${EFM_PHASE:-} ]]; then   # processus enfant : une phase, nettoyage garanti
    PHASE=$EFM_PHASE
    trap nettoyer EXIT
    echo "=== phase $PHASE ($(date +%T)) ==="
    "phase_$PHASE"
    exit
fi

for p in "$@"; do
    declare -F "phase_$p" > /dev/null || abandon "phase inconnue : $p (phases : ${PHASES[*]})"
done
exec > >(tee -a "$E/console.log") 2>&1
echo "Campagne $EFM_SUITE, preuves dans $E/"

# Avant de commencer : seuls Docker et les fins de ligne bloquent ; dossier, mémoire et
# disque sont seulement signalés, la campagne continue.
[[ $PWD != /mnt/* ]] || echo "ATTENTION : projet sous /mnt (disque Windows), la campagne sera plus lente"
docker info > /dev/null 2>&1 || abandon "Docker ne répond pas : démarrer Docker Desktop (moteur WSL 2)"
if grep -lq $'\r' compose.yaml infra/hadoop.env infra/spark/* scripts/*.sh .env.example 2>/dev/null; then
    abandon "fins de ligne Windows (CRLF) : voir la section Dépannage du runbook"
fi
[[ -f .env ]] || cp .env.example .env
PYTHONPATH=src python3 -m energy_streaming.cli doctor > "$E/doctor.json" || true
python3 - "$E/doctor.json" <<'PY' || echo "ATTENTION : mémoire Docker < 10 Gio ou disque < 20 Gio, la campagne continue (voir $E/doctor.json)"
import json, sys
d = json.load(open(sys.argv[1]))
print(f"RAM Windows {d.get('ram_gib')} Gio, WSL {d.get('wsl_ram_gib')} Gio, Docker {d.get('docker_ram_gib')} Gio, disque libre {d['disk_free_gib']} Gio")
sys.exit(not ((d.get("docker_ram_gib") or 0) >= 10 and d["disk_free_gib"] >= 20))
PY

(( $# )) || set -- "${PHASES[@]}"
PHASE=campagne
for p in "$@"; do
    EFM_PHASE=$p bash scripts/full-validation.sh || {
        code=$?
        PHASE=$p verdict "ÉCHEC (code $code), voir $E/console.log ; relancer : bash scripts/full-validation.sh $p"
        [[ $p != cluster ]] || abandon "cluster indisponible, campagne interrompue"
    }
done
echo "--- Verdicts ($E/verdicts.txt)"
cat "$E/verdicts.txt"
