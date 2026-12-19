#!/usr/bin/env bash
# Build the defense deck: ./build.sh -> main.pdf
set -euo pipefail
cd "$(dirname "$0")"
latexmk -pdf -interaction=nonstopmode -halt-on-error -file-line-error main.tex
grep -E "^(LaTeX Warning: (Reference|There were undefined)|Overfull)" main.log || echo "No undefined references or overfull boxes reported."
