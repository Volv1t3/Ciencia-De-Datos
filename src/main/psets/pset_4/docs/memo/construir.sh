#!/usr/bin/env bash
# Genera docs/PSet4_memo_Arellano_Guaman_Perla_Teran.pdf: cuerpo (docs/memo/memo.md) + anexos.
#   Anexo A: docs/cambios.md · B: memo y pitch del PSet 1 · C: memo PSet 2 · D: memo PSet 3.
# Requiere pandoc, xelatex y pdfunite (poppler). Regenerar figuras: python3 docs/memo/figuras.py
set -euo pipefail
cd "$(dirname "$0")/.."   # docs/
SALIDA=PSet4_memo_Arellano_Guaman_Perla_Teran.pdf
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
COMUN=(--from markdown --pdf-engine=xelatex --include-in-header=memo/encabezado.tex --lua-filter=memo/cortes.lua
  -V papersize=a4 -V fontsize=10pt -V mainfont="Liberation Sans" -V monofont="DejaVu Sans Mono"
  -V monofontoptions=Scale=0.88 -V colorlinks=true -V linkcolor=azul -V urlcolor=azul)

# Una figura que falte (p. ej. la captura de GitHub Actions) se reemplaza por un recuadro "pendiente".
awk '
  /^# Anexos/ { print "\\newpage"; print "" }
  /^!\[.*\]\(figuras\/[^)]*\)/ {
    ruta = $0; sub(/^.*\]\(/, "", ruta); sub(/\).*$/, "", ruta)
    if (system("test -f \"memo/" ruta "\"") != 0) {
      print "AVISO: falta docs/memo/" ruta "; queda un recuadro pendiente" > "/dev/stderr"
      r = ruta; gsub(/_/, "\\_", r)
      print "\\begin{center}\\fbox{\\parbox{0.9\\linewidth}{\\centering\\vspace{1.5em}\\textbf{Pendiente:} falta \\texttt{docs/memo/" r "}.\\vspace{1.5em}}}\\end{center}"
      next } }
  { print }' memo/memo.md > "$TMP/memo.md"
pandoc "$TMP/memo.md" "${COMUN[@]}" --resource-path=memo -V geometry:margin=1.7cm -o "$TMP/cuerpo.pdf"

separador() {  # $1 = archivo, $2 = título, $3 = descripción
  printf '\\thispagestyle{empty}\\vspace*{0.35\\textheight}\n\\begin{center}{\\LARGE\\bfseries %s}\\\\[1em]%s\\end{center}\n' "$2" "$3" \
    | pandoc --from latex "${COMUN[@]}" -V geometry:margin=2cm -o "$1"
}
{ echo "# Anexo A · \`docs/cambios.md\`"; echo; sed 1d cambios.md; } > "$TMP/cambios.md"
pandoc "$TMP/cambios.md" "${COMUN[@]}" -V geometry:landscape -V geometry:margin=1.4cm -o "$TMP/anexo_a.pdf"
separador "$TMP/sep_b.pdf" "Anexo B" "Memo y pitch del PSet \\#1"
separador "$TMP/sep_c.pdf" "Anexo C" "Memo del PSet \\#2"
separador "$TMP/sep_d.pdf" "Anexo D" "Memo del PSet \\#3"

pdfunite "$TMP/cuerpo.pdf" "$TMP/anexo_a.pdf" \
  "$TMP/sep_b.pdf" historial/PSet1_memo_Perla_Guaman_Teran_Arellano.pdf historial/PSet1_pitch_Perla_Guaman_Teran_Arellano.pdf \
  "$TMP/sep_c.pdf" historial/PSet2_memo_Arellano_Guaman_Perla_Teran.pdf \
  "$TMP/sep_d.pdf" historial/PSet3_memo_Arellano_Guaman_Perla_Teran.pdf \
  "$SALIDA"
echo "OK: docs/$SALIDA · cuerpo: $(pdfinfo "$TMP/cuerpo.pdf" | awk '/^Pages/{print $2}') páginas (contando la sección Anexos)"
