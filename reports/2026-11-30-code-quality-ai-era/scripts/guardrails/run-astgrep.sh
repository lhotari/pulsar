#!/bin/bash
# Run each prototype ast-grep rule read-only against the repo and count hits in main vs test sources.
R=$1; P=$2
for rule in "$P"/*.yml; do
  id=$(basename "$rule" .yml)
  ast-grep scan --rule "$rule" --json=stream "$R" 2>/dev/null \
    | python3 -I -c '
import sys, json, collections
m=t=o=0; fm=set(); ft=set()
for line in sys.stdin:
    try: d=json.loads(line)
    except Exception: continue
    f=d["file"]
    if "/build/" in f or "/generated" in f: continue
    if "/src/main/java/" in f: m+=1; fm.add(f)
    elif "/src/test/java/" in f: t+=1; ft.add(f)
    else: o+=1
print(f"{sys.argv[1]:40} main={m:5} ({len(fm)} files)  test={t:5} ({len(ft)} files) other={o}")
' "$id"
done
