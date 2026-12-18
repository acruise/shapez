# LaTeX -> PDF via tectonic. Output goes to ../target/paper, which the
# repository's .gitignore already covers (target/).
#
#   make            -> ../target/paper/shapez.pdf
#   make open       build and view

OUT     := ../target/paper
SOURCES := shapez.tex refs.bib $(wildcard sections/*.tex)

.PHONY: paper open clean
paper: $(OUT)/shapez.pdf

$(OUT)/shapez.pdf: $(SOURCES)
	@mkdir -p $(OUT)
	tectonic --outdir $(OUT) shapez.tex

open: paper
	open $(OUT)/shapez.pdf

clean:
	rm -rf $(OUT)
