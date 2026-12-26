#!/usr/bin/env bash
set -euo pipefail
umask 077
if (( $# != 5 )); then
  echo 'Usage: package-chart.sh VERSION APP_VERSION PLUGIN_REF JOB_REF OUTPUT_DIR' >&2
  exit 2
fi

root=$(cd -P -- "$(dirname -- "$0")/.." && pwd)
source_chart=$root/charts/forgejo-krunner
auth=$(realpath -m -- "${DOCKER_CONFIG:-$HOME/.docker}")
# Neither the checkout nor the registry credentials may end up in the archive.
work=$(mktemp -d /tmp/krunner-chart.XXXXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
if [[ $work/ == "$root"/* || $work/ == "$auth"/* || $auth/ == "$source_chart"/* ]]; then
  echo 'Keep the chart, credential directory and staging area separate' >&2
  exit 1
fi
links=$(find "$source_chart" -type l -print -quit)
if [[ -n $links ]]; then
  echo 'Chart source must not contain symlinks' >&2
  exit 1
fi

cp -R -- "$source_chart" "$work/chart"
node "$root/scripts/package-chart.cjs" "$work/chart/values.yaml" "$1" "$2" "$3" "$4"
helm package "$work/chart" --version "$1" --app-version "$2" --destination "$work" >/dev/null
archive=forgejo-krunner-$1.tgz
mkdir -p -- "$5"
mv -T -- "$work/$archive" "$5/$archive"
printf 'Packaged %s/%s\n' "$5" "$archive"
