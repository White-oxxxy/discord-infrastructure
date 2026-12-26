set -euo pipefail
snapshot=${1:?Expected deployment snapshot}
report=${2:?Expected verified report}

jq -cSn --slurpfile history "$snapshot" --slurpfile release "$report" '
    if ($history | length) == 1 and ($release | length) == 1
    then [$history[0], $release[0]] else error("Invalid admission inputs") end
' | shasum -a 256 | cut -d ' ' -f1
