#!/bin/sh
# Reproduces every result quoted in findings/06-formal-methods.md. Needs only `quint` (0.34.0) and python3.
# --backend typescript is the evaluator bundled with the npm package. Without that flag Quint 0.34 defaults to
# the Rust evaluator and DOWNLOADS it into ~/.quint on first use.
cd "$(dirname "$0")" || exit 1
mkdir -p output
Q="quint run --backend typescript --verbosity 1"

cex() { # module invariant max-steps seed : expect a violation, save the ITF trace and print it compactly
  spec=$1; mod=$2; inv=$3; steps=$4; seed=$5
  echo "### $spec $mod: expecting a violation of $inv (--max-steps $steps --seed $seed)"
  $Q "$spec" --main "$mod" --invariant "$inv" --max-samples 30000 --max-steps "$steps" --seed "$seed" \
     --mbt --out-itf "output/$mod-$inv.itf.json" 2>&1 | tail -4
  python3 -I itf_trace.py "output/$mod-$inv.itf.json"
  echo
}
hold() { # module invariant samples steps seed : expect no violation
  spec=$1; mod=$2; inv=$3; samples=$4; steps=$5; seed=$6
  echo "### $spec $mod: expecting $inv to hold ($samples samples x $steps steps, seed $seed)"
  $Q "$spec" --main "$mod" --invariant "$inv" --max-samples "$samples" --max-steps "$steps" --seed "$seed" 2>&1 | tail -3
  echo
}

echo "===== typecheck"; quint typecheck MlTerminate.qnt && quint typecheck DispatcherPendingRead.qnt && echo ok

echo "===== Prototype 1: managed ledger terminate vs. adds in flight (#26678, #27018)"
cex MlTerminate.qnt pre26678 everyAddAnswered 10 0x8cb
cex MlTerminate.qnt pre27018 noStoredAddReportedFailed 6 0xbb9
cex MlTerminate.qnt pre27018 callbacksInOrder 7 0x1b7c
cex MlTerminate.qnt halfFixA noStoredAddReportedFailed 6 0x21c1
cex MlTerminate.qnt halfFixB noStoredAddReportedFailed 6 0xbb9
hold MlTerminate.qnt fixed safety 200000 25 42
# non-vacuity: the fixed model must be able to reach the interesting states
cex MlTerminate.qnt fixed witnessStoredAfterTerminate 25 1
cex MlTerminate.qnt fixed witnessQueuedBehindInFlight 25 1
echo "### scripted PR scenario as a test: fails before the fix, passes after"
quint test MlTerminate.qnt --main pre27018 --backend typescript 2>&1 | grep -E "passing|failed|ok |[0-9]+\) " | head -5
quint test MlTerminate.qnt --main fixed --backend typescript 2>&1 | grep -E "passing|failed|ok " | head -5
echo

echo "===== Prototype 2: dispatcher pending-read flag (#27059)"
hold DispatcherPendingRead.qnt happyPathOnly noOrphanFlag 50000 20 7
cex DispatcherPendingRead.qnt pre27059 noOrphanFlag 20 7
hold DispatcherPendingRead.qnt post27059 noOrphanFlag 100000 30 7
hold DispatcherPendingRead.qnt post27059 atMostOneRead 100000 30 7
cex DispatcherPendingRead.qnt post27059 witnessReadsAgainAfterFault 20 7
cex DispatcherPendingRead.qnt post27059FaultAfterHandoff atMostOneRead 20 0x106
