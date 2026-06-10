#!/usr/bin/env bash
# Generates test log files for checking the program.
# Usage: ./gen_logs.sh <dir> [num_files] [lines_per_file]
#   e.g.: ./gen_logs.sh logs 8 200
set -euo pipefail

dir="${1:-logovi}"
nfiles="${2:-5}"
nlines="${3:-100}"

mkdir -p "$dir"

# INFO is intentionally the most frequent (as in the assignment example).
levels=(INFO INFO INFO INFO INFO WARNING ERROR)
msgs=(
    "Connection timeout"
    "User login failed"
    "Session expired for user"
    "Cache miss"
    "Disk write completed"
    "Notification task scheduled at: 0/60 * * * * *"
)

for ((f = 1; f <= nfiles; f++)); do
    file="$dir/app_$f.log"
    : > "$file"
    for ((i = 1; i <= nlines; i++)); do
        lvl="${levels[$((RANDOM % ${#levels[@]}))]}"
        msg="${msgs[$((RANDOM % ${#msgs[@]}))]}"
        ts="2026-05-29T00:$(printf '%02d' $((RANDOM % 60))):$(printf '%02d' $((RANDOM % 60))).000Z"
        echo "$i. $ts severity=\"$lvl\" $msg" >> "$file"
    done
done

echo "Generisano $nfiles fajlova (po $nlines linija) u '$dir'."
echo "Test inkrementalne obrade -> dopisi nove linije, npr.:"
echo "  echo '101. 2026-05-29T01:00:00.000Z severity=\"ERROR\" Disk full' >> $dir/app_1.log"
