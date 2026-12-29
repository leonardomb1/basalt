#!/usr/bin/env bash
# Records the demos of the README and the book into .github/assets: demo.gif (demo.tape), where
# revenue.sql joins orders in PostgreSQL with a catalog as Parquet in S3 and a rate
# from a public web API, repl.gif (repl.tape), a REPL session over the same data,
# and lake.gif (lake.tape), Delta and Iceberg tables made from the tutorial's
# orders.csv. It starts a PostgreSQL and a SeaweedFS S3 in Docker on 127.0.0.1:15432 and
# :19000, seeds them with setup.sql, records both tapes in VHS's image, and removes
# them again. Give it a release binary, as the timings show in the recording:
#
#     tools/demo/record.sh ./basalt-x86_64-linux
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
bin=$(realpath "$1")
work=$(mktemp -d)

cleanup() {
  docker rm -f basalt-demo-pg basalt-demo-s3 >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

docker run -d --name basalt-demo-pg -e POSTGRES_USER=demo -e POSTGRES_PASSWORD=demo \
  -e POSTGRES_DB=shop -p 127.0.0.1:15432:5432 postgres:16-alpine >/dev/null
docker run -d --name basalt-demo-s3 -p 127.0.0.1:19000:8333 \
  chrislusf/seaweedfs:4.40 server -s3 -dir=/data >/dev/null
until docker exec basalt-demo-pg pg_isready -h 127.0.0.1 -U demo -d shop >/dev/null 2>&1; do sleep 1; done
until curl -fs -o /dev/null -X PUT http://127.0.0.1:19000/catalog; do sleep 1; done
curl -fs -o /dev/null -X PUT http://127.0.0.1:19000/lake

export SHOP_USER=demo SHOP_PASS=demo AWS_ENDPOINT_URL=http://127.0.0.1:19000 \
  AWS_ACCESS_KEY_ID=demo AWS_SECRET_ACCESS_KEY=demo AWS_REGION=us-east-1
"$bin" run -q "$here/setup.sql"

cp "$bin" "$work/basalt"
cp "$here/revenue.sql" "$root/docs/playground/data/orders.csv" "$work/"
mkdir -p "$work/.config/basalt" "$root/.github/assets"
printf "CREATE CONNECTION shop TYPE postgres OPTIONS (host = 'localhost', port = 15432, database = 'shop');\n" \
  > "$work/.config/basalt/repl.sql"
for tape in demo repl lake; do
  docker run --rm --network host --user "$(id -u):$(id -g)" -e HOME=/tmp -w /work -v "$work":/work \
    -v "$here":/demo:ro -v "$root/.github/assets":/work/out -v /etc/ssl/certs:/etc/ssl/certs:ro \
    ghcr.io/charmbracelet/vhs:latest "/demo/$tape.tape"
done
ls -l "$root/.github/assets/"
