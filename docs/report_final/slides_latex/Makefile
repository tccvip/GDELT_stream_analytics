# Build the defense deck (pdfLaTeX via latexmk).
.PHONY: pdf clean
pdf:
	latexmk -pdf -interaction=nonstopmode -halt-on-error -file-line-error main.tex
clean:
	latexmk -C main.tex
