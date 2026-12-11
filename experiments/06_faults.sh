#!/bin/bash
# Kich ban sai lech giua cac tang: tiem loi vao Silver -> doi soat toan bo -> do thoi gian phat hien,
# khoi phuc tu Bronze -> phe duyet HALF_OPEN -> doi soat lai -> CLOSED. Ghi tung vong vao faults.jsonl.
source "$(dirname "$0")/lib.sh"
ROUNDS=${1:-"delete:3 amount:2 status:2 compensate:1 ledger:1 delete:5 amount:1 status:3 compensate:1 ledger:2"}
i=0
for spec in $ROUNDS; do
  i=$((i+1)); IFS=: read mode n <<< "$spec"; label="f${i}_${mode}"
  log "== $label"
  g0=$(py /opt/pipeline/tools/bench/snapshot.py --label "${label}_before" | grep -o '"gold_version": [0-9]*' | grep -o '[0-9]*$')
  t_inj=$(date +%s.%N)
  if [ "$mode" = "compensate" ]; then pyroot /opt/pipeline/tools/bench/fault.py compensate --amount 1000000 --label "$label" --seed $i > /dev/null
  else pyroot /opt/pipeline/tools/bench/fault.py "$mode" --n "$n" --label "$label" --seed $i > /dev/null; fi
  r1=$(trigger_wait bank_reconcile_publish full_reconcile.json); t_det=$(date +%s.%N)
  det=$(py /opt/pipeline/tools/bench/last_run.py --fault "$label" --label "${label}_detect")
  g1=$(py /opt/pipeline/tools/bench/snapshot.py --label "${label}_open" | grep -o '"gold_version": [0-9]*' | grep -o '[0-9]*$')
  t_rep0=$(date +%s.%N)
  req=$(py /opt/pipeline/tools/request_repair.py | head -1)
  rep=$(docker exec spark bash /opt/pipeline/spark/repair.sh 2>&1 | grep -E 'Da dung lai|Hoan tat' | tr '\n' ' ')
  t_rep1=$(date +%s.%N)
  r2=$(trigger_wait circuit_breaker_control bench/half_open.json)
  r3=$(trigger_wait bank_reconcile_publish full_reconcile.json); t_ok=$(date +%s.%N)
  fin=$(py /opt/pipeline/tools/bench/last_run.py --label "${label}_closed")
  g2=$(py /opt/pipeline/tools/bench/snapshot.py --label "${label}_after" | grep -o '"gold_version": [0-9]*' | grep -o '[0-9]*$')
  echo "{\"label\":\"$label\",\"mode\":\"$mode\",\"n\":$n,\"t_inject\":$t_inj,\"t_detect\":$t_det,\"t_repair_start\":$t_rep0,\"t_repair_end\":$t_rep1,\"t_closed\":$t_ok,\"gold_before\":$g0,\"gold_during_open\":$g1,\"gold_after\":$g2,\"dag_detect\":\"$r1\",\"dag_halfopen\":\"$r2\",\"dag_recheck\":\"$r3\",\"repair\":\"$rep\",\"detect\":$det,\"final\":$fin}" >> "$RES/faults.jsonl"
  log "$label: $(echo "$det" | grep -o '"status": "[A-Z]*"\|"detected": [0-9]*\|"injected": [0-9]*' | tr '\n' ' ') -> $(echo "$fin" | grep -o '"status": "[A-Z]*"\|"breaker": "[A-Z_]*"' | tr '\n' ' ')"
done
