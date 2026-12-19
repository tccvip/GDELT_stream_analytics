#!/usr/bin/env bash
# Single-command build of the report: ./build.sh  ->  main.pdf
set -euo pipefail
cd "$(dirname "$0")"
latexmk -pdf -interaction=nonstopmode -halt-on-error -file-line-error main.tex
grep -E "^(LaTeX Warning: (Reference|There were undefined|Label .* multiply)|Overfull)" main.log || echo "No undefined references, multiply-defined labels or overfull boxes reported."
