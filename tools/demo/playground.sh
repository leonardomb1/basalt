#!/usr/bin/env bash
# Records .github/assets/playground.gif, the book's Playground page in a browser: builds the
# book with mdBook, puts the latest release's basalt.wasm and basalt.mjs beside it
# as the Pages workflow does, drives the page with playground.mjs in Playwright's
# image, and turns the video into a GIF with the ffmpeg in VHS's image.
#
#     tools/demo/playground.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mdbook_version=v0.5.4
curl -fsSL "https://github.com/rust-lang/mdBook/releases/download/${mdbook_version}/mdbook-${mdbook_version}-x86_64-unknown-linux-musl.tar.gz" | tar -xz -C "$work"
(cd "$root" && "$work/mdbook" build -d "$work/book")
mkdir -p "$work/book/playground" "$work/out"
for f in basalt.wasm basalt.mjs; do
  curl -fsSL -o "$work/book/playground/$f" "https://github.com/leonardomb1/basalt/releases/latest/download/$f"
done

docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$work/book":/book:ro -v "$work/out":/out \
  -v "$here":/demo:ro mcr.microsoft.com/playwright:v1.64.1-noble \
  sh -c 'npm install --silent --prefix /tmp/pw playwright-core@1.64.1 && node /demo/playground.mjs'
docker run --rm --user "$(id -u):$(id -g)" -v "$work/out":/out --entrypoint sh ghcr.io/charmbracelet/vhs:latest -c \
  'cd /out && ffmpeg -v error -y -i *.webm -vf "fps=8,scale=720:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=64:stats_mode=diff[p];[b][p]paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle" playground.gif'
cp "$work/out/playground.gif" "$root/.github/assets/playground.gif"
ls -l "$root/.github/assets/playground.gif"
