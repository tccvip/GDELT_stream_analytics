# Build the IT4931 final report PDF (pdfLaTeX via latexmk).
MAIN = main

.PHONY: pdf clean distclean
pdf:
	latexmk -pdf -interaction=nonstopmode -halt-on-error -file-line-error $(MAIN).tex

clean:
	latexmk -c $(MAIN).tex

distclean:
	latexmk -C $(MAIN).tex
