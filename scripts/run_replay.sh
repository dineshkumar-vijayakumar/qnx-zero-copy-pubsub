#!/bin/sh
# run_replay.sh - one-shot replay run on the QNX Pi
# usage:  sh run_replay.sh <trace.csv> <tag> [max_seconds]
#   e.g.  sh run_replay.sh OBTAINED__can_trace.csv test 10
cd /tmp || exit 1
T=$1
TAG=$2
MAX=${3:-0}
if [ ! -f "$T" ]; then echo "trace file '$T' not found in /tmp"; exit 1; fi

echo "== starting broker"
./lola_mw broker > broker_$TAG.log 2>&1 &
BP=$!
sleep 1

echo "== starting replay ($T, max ${MAX}s)"
./can_replay "$T" 21 16384 1000 $MAX > replay_$TAG.log 2>&1 &
RP=$!
sleep 1

echo "== starting 3 subscribers"
./lola_mw sub brake_ecu speed 21 > sub_brake_$TAG.log 2>&1 &
./lola_mw sub hmi_speed speed 10 > sub_hmispeed_$TAG.log 2>&1 &
./lola_mw sub hmi_temp  temp  10 > sub_hmitemp_$TAG.log 2>&1 &

echo "== running... please wait"
wait $RP
sleep 2
kill $BP 2>/dev/null

echo "================ RESULTS ($TAG) ================"
grep -E "frames,|subscribers:|RESULT|cannot|failed" replay_$TAG.log
grep -h RESULT sub_brake_$TAG.log sub_hmispeed_$TAG.log sub_hmitemp_$TAG.log
echo "================ DONE ================"
