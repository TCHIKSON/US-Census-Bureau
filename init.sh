#!/usr/bin/env bash
# =====================================================================================
# Récupération des données brutes du US Census Bureau.
#
# Exécuté par le conteneur "data-init" (docker compose up data-init) : télécharge les
# fichiers dans le volume monté sur $DATA_DIR (défaut /data), SANS les transformer.
# Ces fichiers bruts sont ensuite (1) archivés dans HDFS et (2) rejoués dans Kafka.
#
# Idempotent et reprenable :
#   * un fichier déjà complet (même taille que sur le serveur) n'est pas retéléchargé ;
#   * un téléchargement interrompu reprend où il s'était arrêté (curl -C -) ;
#   * chaque ZIP est vérifié (CRC) avant d'être rendu visible aux producteurs.
#
# Variables :
#   DATA_PROFILE  small (défaut, ~50 Mo, pour le dev) | full (> 3 Go, jeu "Big Data")
#   PUMS_YEARS    millésimes ACS PUMS 5 ans            (défaut : 2023)
#   PUMS_STATES   états pour le profil small           (défaut : "vt de wy")
#   CBP_YEARS     millésimes County Business Patterns  (défaut : 2022 ; ex. "2019 2020 2021 2022")
# =====================================================================================
set -Eeuo pipefail

DATA_DIR="${DATA_DIR:-/data}"
RAW_DIR="$DATA_DIR/raw"
MANIFEST="$RAW_DIR/_manifest.tsv"
DATA_PROFILE="${DATA_PROFILE:-small}"
PUMS_YEARS="${PUMS_YEARS:-2023}"
PUMS_STATES="${PUMS_STATES:-vt de wy}"
CBP_YEARS="${CBP_YEARS:-2022}"
POPEST_URL="${POPEST_URL:-https://www2.census.gov/programs-surveys/popest/datasets/2020-2024/counties/totals/co-est2024-alldata.csv}"
GEO_YEAR="${GEO_YEAR:-2023}"

CENSUS="https://www2.census.gov"
FAILED=()

log() { printf '%s [init] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

remote_size() {
  # Content-Length après redirections ; vide si le serveur ne la fournit pas.
  curl -sSIL --retry 3 --max-time 60 "$1" \
    | awk 'tolower($1)=="content-length:" { size=$2 } END { gsub(/\r/, "", size); print size }'
}

check_zip() {
  python3 - "$1" <<'PY'
import sys, zipfile
try:
    bad = zipfile.ZipFile(sys.argv[1]).testzip()
except zipfile.BadZipFile as exc:
    sys.exit(f"archive illisible: {exc}")
sys.exit(f"membre corrompu: {bad}" if bad else 0)
PY
}

download() {
  local url="$1" dest="$RAW_DIR/$2"
  mkdir -p "$(dirname "$dest")"

  local expected
  expected="$(remote_size "$url" || true)"
  if [[ -f "$dest" ]]; then
    if [[ -z "$expected" || "$(stat -c %s "$dest")" == "$expected" ]]; then
      log "déjà présent : $2"
      return 0
    fi
    log "taille différente du serveur, nouveau téléchargement : $2"
    rm -f "$dest"
  fi

  log "téléchargement : $url ($(numfmt --to=iec "${expected:-0}" 2>/dev/null || echo '?'))"
  if ! curl -fsSL --retry 5 --retry-delay 10 --retry-all-errors --connect-timeout 30 \
       -C - -o "$dest.part" "$url"; then
    log "ÉCHEC : $url"
    FAILED+=("$url")
    return 0
  fi

  if [[ -n "$expected" && "$(stat -c %s "$dest.part")" != "$expected" ]]; then
    log "ÉCHEC : taille inattendue pour $2"
    rm -f "$dest.part"; FAILED+=("$url"); return 0
  fi
  if [[ "$dest" == *.zip ]] && ! check_zip "$dest.part"; then
    log "ÉCHEC : archive corrompue $2"
    rm -f "$dest.part"; FAILED+=("$url"); return 0
  fi

  mv "$dest.part" "$dest"   # visible pour les producteurs seulement une fois complet et vérifié
  printf '%s\t%s\t%s\t%s\t%s\n' "$2" "$url" "$(stat -c %s "$dest")" \
    "$(sha256sum "$dest" | cut -d' ' -f1)" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$MANIFEST"
}

mkdir -p "$RAW_DIR"
[[ -f "$MANIFEST" ]] || printf 'path\turl\tbytes\tsha256\tdownloaded_at\n' > "$MANIFEST"
rm -f "$RAW_DIR/_SUCCESS"
log "profil=$DATA_PROFILE  destination=$RAW_DIR"

# --- 1. ACS PUMS : microdonnées personnes + logements (le gros volume) ---------------
for year in $PUMS_YEARS; do
  base="$CENSUS/programs-surveys/acs/data/pums/$year/5-Year"
  if [[ "$DATA_PROFILE" == "full" ]]; then
    download "$base/csv_pus.zip" "pums/$year/5-Year/csv_pus.zip"   # ~2,2 Go zippé
    download "$base/csv_hus.zip" "pums/$year/5-Year/csv_hus.zip"   # ~0,9 Go zippé
  else
    for st in $PUMS_STATES; do
      download "$base/csv_p$st.zip" "pums/$year/5-Year/csv_p$st.zip"
      download "$base/csv_h$st.zip" "pums/$year/5-Year/csv_h$st.zip"
    done
  fi
done

# --- 2. Estimations de population par comté (CSV Latin-1) -----------------------------
download "$POPEST_URL" "popest/$(basename "$POPEST_URL")"

# --- 3. County Business Patterns : statistiques économiques par comté ----------------
for year in $CBP_YEARS; do
  yy="${year:2:2}"
  download "$CENSUS/programs-surveys/cbp/datasets/$year/cbp${yy}co.zip" "cbp/cbp${yy}co.zip"
done

# --- 3b. ACS 5 ans : indicateurs socio-économiques par comté (API Census, batch) -----
# Remplit les colonnes ACS du dashboard (revenu médian, Gini, pauvreté, non-assurés).
# Données statiques par millésime : un seul appel API, converti en CSV. Non bloquant.
acs_dest="$RAW_DIR/acs/acs_county_${GEO_YEAR}.csv"
mkdir -p "$(dirname "$acs_dest")"
if [[ -f "$acs_dest" ]]; then
  log "déjà présent : acs/$(basename "$acs_dest")"
elif [[ -z "${CENSUS_API_KEY:-}" ]]; then
  log "ATTENTION : CENSUS_API_KEY absente -> ACS ignoré (indicateurs ACS laissés vides). Clé gratuite : https://api.census.gov/data/key_signup.html"
elif ACS_YEAR="$GEO_YEAR" DEST="$acs_dest.part" KEY="${CENSUS_API_KEY}" python3 - <<'PY'
import os, json, csv, urllib.request
year, dest, key = os.environ["ACS_YEAR"], os.environ["DEST"], os.environ["KEY"]
base = f"https://api.census.gov/data/{year}/acs/acs5"
det = base + f"?get=B01003_001E,B19013_001E,B19083_001E,B17001_001E,B17001_002E&for=county:*&key={key}"
subj = base + f"/subject?get=S2701_C05_001E&for=county:*&key={key}"

def fetch(url):
    with urllib.request.urlopen(url, timeout=180) as r:
        rows = json.load(r)
    return [dict(zip(rows[0], row)) for row in rows[1:]]

def num(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return ""
    return "" if x <= -666666666 else x

details = fetch(det)
uninsured = {(d["state"], d["county"]): num(d["S2701_C05_001E"]) for d in fetch(subj)}
with open(dest, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["state", "county", "acs_year", "acs_population",
                "median_household_income_acs", "gini_index",
                "acs_poverty_rate", "acs_uninsured_rate"])
    for d in details:
        st, co = d["state"], d["county"]
        universe, below = num(d["B17001_001E"]), num(d["B17001_002E"])
        poverty = round(below / universe, 4) if universe not in ("", 0) and below != "" else ""
        unins = uninsured.get((st, co), "")
        unins = round(unins / 100, 4) if unins != "" else ""
        w.writerow([st, co, year, num(d["B01003_001E"]), num(d["B19013_001E"]),
                    num(d["B19083_001E"]), poverty, unins])
print("ACS counties:", len(details))
PY
then
  mv "$acs_dest.part" "$acs_dest"
  printf '%s\t%s\t%s\t%s\t%s\n' "acs/$(basename "$acs_dest")" "census-api-acs5" \
    "$(stat -c %s "$acs_dest")" "$(sha256sum "$acs_dest" | cut -d' ' -f1)" \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$MANIFEST"
  log "ACS par comté récupéré : acs/$(basename "$acs_dest")"
else
  log "ATTENTION : ACS indisponible (non bloquant) — indicateurs ACS laissés vides"
  rm -f "$acs_dest.part"
fi

# --- 4. Cartographie (données non textuelles : shapefiles) -> HDFS / dashboard ------
download "$CENSUS/geo/tiger/GENZ$GEO_YEAR/shp/cb_${GEO_YEAR}_us_county_500k.zip" "geo/cb_${GEO_YEAR}_us_county_500k.zip"
download "$CENSUS/geo/tiger/GENZ$GEO_YEAR/shp/cb_${GEO_YEAR}_us_state_500k.zip"  "geo/cb_${GEO_YEAR}_us_state_500k.zip"

# --- 5. Documentation PUMS (dictionnaire des variables) -------------------------------
for year in $PUMS_YEARS; do
  span="$((year - 4))-$year"   # un fichier 5 ans couvre les années N-4 à N
  download "$CENSUS/programs-surveys/acs/tech_docs/pums/data_dict/PUMS_Data_Dictionary_$span.csv" \
           "docs/PUMS_Data_Dictionary_$span.csv"
done

log "volume total : $(du -sh "$RAW_DIR" | cut -f1)"
if (( ${#FAILED[@]} )); then
  log "${#FAILED[@]} téléchargement(s) en échec :"
  printf '   %s\n' "${FAILED[@]}"
  exit 1
fi
date -u +%Y-%m-%dT%H:%M:%SZ > "$RAW_DIR/_SUCCESS"
log "terminé : toutes les données sont disponibles dans $RAW_DIR"
