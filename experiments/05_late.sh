#!/bin/bash
# Kich ban du lieu den tre: 20 giao dich vua commit bi "giu lai tren duong truyen" (go khoi Silver),
# sau DELAY giay moi giao lai dung cac ban tin CDC goc (giu nguyen thoi diem commit).
#   A: DELAY=180  (tre 3 phut  < watermark 10 phut)
#   B: DELAY=960  (tre 16 phut > watermark 10 phut)
source "$(dirname "$0")/lib.sh"
run_case() {
  local label=$1 delay=$2 gendur=$(( $2 + 200 ))
  log "== $label: tre ${delay}s"
  py /opt/pipeline/tools/bench/snapshot.py --label "${label}_before" > /dev/null
  ( gen 5 "$gendur" > "$RES/gen_$label.txt" ) & GP=$!
  sleep 60
  keys=$(recent_keys 20 40)
  t_del=$(now_iso)
  pyroot /opt/pipeline/tools/bench/fault.py delete-keys --keys "$keys" --label "$label" > /dev/null
  log "giu lai 20 giao dich luc $t_del"
  sleep "$delay"
  log "truoc khi giao lai: $(runs_since "$t_del")"
  py /opt/pipeline/tools/bench/snapshot.py --label "${label}_held" > /dev/null
  py /opt/pipeline/tools/bench/replay.py keys --table transactions --keys "$keys" --label "$label"
  replay_kafka "replay_$label.txt" bank.public.transactions
  t_rep=$(now_iso); log "da giao lai luc $t_rep"
  sleep 80
  py /opt/pipeline/tools/bench/snapshot.py --label "${label}_delivered" > /dev/null
  wait $GP; log "generator: $(cat "$RES/gen_$label.txt")"
  echo "$label t_del=$t_del t_rep=$t_rep keys=$keys" >> "$RES/late.txt"
}
run_case lateA 180
sleep 60
run_case lateB 960
# sau khi giao lai: breaker dang OPEN (neu da phat hien) -> phe duyet HALF_OPEN -> doi soat lai
log "trang thai: $(py /opt/pipeline/tools/bench/last_run.py | grep -o '"status": "[A-Z]*"\|"breaker": "[A-Z_]*"' | tr '\n' ' ')"
log "doi soat sau khi du lieu tre ve: $(trigger_wait bank_reconcile_publish)"
py /opt/pipeline/tools/bench/last_run.py --label lateB_after
if py /opt/pipeline/tools/bench/last_run.py | grep -q '"breaker": "OPEN"'; then
  log "HALF_OPEN: $(trigger_wait circuit_breaker_control bench/half_open.json)"
  log "doi soat lai: $(trigger_wait bank_reconcile_publish full_reconcile.json)"
  py /opt/pipeline/tools/bench/last_run.py --label lateB_closed
fi
py /opt/pipeline/tools/bench/snapshot.py --label lateB_final > /dev/null
log "== late: xong"
