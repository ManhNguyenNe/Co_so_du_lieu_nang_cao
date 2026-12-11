#!/bin/bash
# Kich ban trung lap: phat lai ban tin CDC da xu ly vao Kafka (gia lap gui lap at-least-once).
#  Dot A: 300 su kien transactions + 100 su kien ledger_entries moi nhat (trong vung watermark)
#  Dot B: 200 su kien transactions cu nhat (commit truoc watermark -> vua trung vua den tre)
source "$(dirname "$0")/lib.sh"
log "== dup: bat dau"
py /opt/pipeline/tools/bench/snapshot.py --label dup_before > /dev/null
py /opt/pipeline/tools/bench/replay.py recent --table transactions --n 300 --label dupA_tx
py /opt/pipeline/tools/bench/replay.py recent --table ledger_entries --n 100 --label dupA_le
replay_kafka replay_dupA_tx.txt bank.public.transactions
replay_kafka replay_dupA_le.txt bank.public.ledger_entries
log "da phat lai dot A"; sleep 75
py /opt/pipeline/tools/bench/snapshot.py --label dup_afterA > /dev/null
py /opt/pipeline/tools/bench/replay.py oldest --table transactions --n 200 --label dupB_tx
replay_kafka replay_dupB_tx.txt bank.public.transactions
log "da phat lai dot B"; sleep 75
py /opt/pipeline/tools/bench/snapshot.py --label dup_afterB > /dev/null
log "doi soat toan bo: $(trigger_wait bank_reconcile_publish full_reconcile.json)"
py /opt/pipeline/tools/bench/last_run.py --label dup_recon
py /opt/pipeline/tools/bench/snapshot.py --label dup_final > /dev/null
log "== dup: xong"
