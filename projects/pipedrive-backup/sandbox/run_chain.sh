#!/bin/bash
# Runs the four backup steps in the ruled order (note comments last, owner 2026-12-01), each to completion (the owner's yes: records 2026-11-23,
# the other three 2026-11-27). Run from the project folder: bash sandbox/run_chain.sh
# A step that stops on the daily allowance ends the run; owner starts the next run by saying so (2026-11-27).
# Finished steps cost almost nothing to pass through again.
# A dropped database connection (the VM slept) retries in 2 minutes. Anything else stops the chain.
PY=${PY:-python3}
step() {  # $1 = label, rest = command
  label=$1; shift
  for i in $(seq 1 400); do
    "$@" > "logs/chain_$label.out" 2>&1; code=$?
    echo "$(date '+%m-%d %H:%M') $label attempt $i exit $code: $(tail -n 1 "logs/chain_$label.out")"
    if grep -q "under the floor" "logs/chain_$label.out"; then
      # a refused read can stop a step while most of the day's allowance is left: that is not a spent day
      left=$(grep -o "budget left [0-9]*" "logs/chain_$label.out" | tail -n 1 | grep -o "[0-9]*$")
      if [ "${left:-0}" -gt 40000 ]; then echo "refused with allowance left ($left), retry in 5 minutes"; sleep ${RETRY_WAIT:-300}; continue; fi
      echo "DAY DONE at $label: allowance spent, run again after the next reset"; exit 0
    elif grep -q "OperationalError" "logs/chain_$label.out"; then sleep 120
    elif [ $code -eq 0 ]; then return 0
    # a finished pass that left failed items (425 files whose contents the storage host refuses, every night since
    # 2026-12-09) must not hold the next step: this held note comments for 2.5 days, 2026-12-11 to 12-14
    elif [ $code -eq 1 ] && grep -q "INCOMPLETE" "logs/chain_$label.out"; then echo "$label left failed items, next step"; return 0
    else echo "CHAIN STOPPED at $label"; exit 1; fi
  done
}
step records  $PY -u scripts/backup_pipedrive.py --apply --skip note_comments,filter,filter_ids
$PY -u scripts/backup_pipedrive_files.py --what mail > logs/chain_mail_dryrun.out 2>&1
step mail     $PY -u scripts/backup_pipedrive_files.py --what mail --apply --workers ${WORKERS:-40}
step files    $PY -u scripts/backup_pipedrive_files.py --what files --apply --workers ${WORKERS:-40}
step comments $PY -u scripts/backup_pipedrive.py --apply --only note_comments
echo "$(date '+%m-%d %H:%M') CHAIN DONE"
