#!/usr/bin/env bash
set -euo pipefail

script="$PWD/scripts/source-revision.sh"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE
mkdir "$work/repo"
cd "$work/repo"
git init --quiet
git -c user.name=Test -c user.email=test@example.invalid -c commit.gpgsign=false \
    -c core.hooksPath=/dev/null commit --quiet --allow-empty -m baseline
clean="$(bash "$script")"
[[ "$clean" == "$(git rev-parse HEAD)" ]]

mkdir target
ln -s target directory
ln -s missing dangling
path=$'-link with spaces\nand newline'
printf 'same' > ../a
cp ../a ../b
ln -s ../a "./$path"
first="$(bash "$script")"
[[ "$first" == "$clean-dirty-"* ]]
ln -sf ../b "./$path"
second="$(bash "$script")"
[[ "$first" != "$second" ]]
printf 'changed outside checkout' > ../b
[[ "$(bash "$script")" == "$second" ]]
unlink "./$path"
printf '../b' > "./$path"
[[ "$(bash "$script")" != "$second" ]]
