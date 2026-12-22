#!/bin/zsh
# Run several blocks one after another and push the results after each.   ./run_blocks.sh "checks 1 checks-alone" "steady 4" ...
# Each argument: case file name, cases at a time, and optionally another name for the results.
# A block named *-alone runs each case once and stops everything if its outcomes differ from the block run side by side.
cd "${0:a:h}" || exit 1
for job in "$@"; do
  set -- ${=job}
  name=${3:-$1}
  extra=()
  [[ $name == *-alone ]] && extra=(--repeats 1)
  echo "$(date '+%H:%M:%S') $name starts"
  caffeinate -is ./run_cases.py cases/$1.json --jobs $2 --block $name $extra > runs/$name.log 2>&1
  tail -1 runs/$name.log
  git add results && git commit -qm "Add laptop pilot results: $name

Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>" && git push -q
  echo "$(date '+%H:%M:%S') $name done, $(grep -c '"outcome":"error"' results/$name.jsonl) failed runs"
  if [[ $name == *-alone ]]; then ./same.py ${name%-alone} $name || exit 1; fi
done
