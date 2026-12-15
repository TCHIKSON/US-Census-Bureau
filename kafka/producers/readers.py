"""Lecture des fichiers bruts du Census Bureau, quels que soient leur conteneur et encodage.

Formats gérés :
  * csv      : fichier CSV simple (ex. estimations de population, encodé en Latin-1) ;
  * zip_csv  : un ou plusieurs CSV dans une archive ZIP (ex. PUMS national = 4 CSV de
               plusieurs Go). Lecture en flux depuis l'archive : aucune extraction sur
               disque, mémoire constante quelle que soit la taille du fichier.

Une "unité" = un CSV logique (un fichier, ou un membre d'archive). C'est l'unité de
checkpoint : on mémorise la dernière ligne envoyée de chaque unité.
"""

from __future__ import annotations

import csv
import fnmatch
import glob
import io
import os
import sys
import zipfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

# Certaines colonnes de fichiers Census sont longues : on relève la limite par défaut (128 Ko).
csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

SUPPORTED_FORMATS = ("csv", "zip_csv")


@dataclass(frozen=True)
class CsvUnit:
    path: Path
    member: str | None
    encoding: str

    @property
    def unit_id(self) -> str:
        return f"{self.path}!{self.member}" if self.member else str(self.path)

    @property
    def display_name(self) -> str:
        return f"{self.path.name}!{self.member}" if self.member else self.path.name

    def fingerprint(self) -> dict[str, int]:
        """Taille + date de modif. : si le fichier change, le checkpoint est invalidé."""
        st = os.stat(self.path)
        return {"size": st.st_size, "mtime": int(st.st_mtime)}

    @contextmanager
    def open_text(self) -> Iterator[io.TextIOBase]:
        if self.member is None:
            with open(self.path, encoding=self.encoding, newline="") as fh:
                yield fh
            return
        with zipfile.ZipFile(self.path) as zf, zf.open(self.member) as raw:
            yield io.TextIOWrapper(raw, encoding=self.encoding, newline="")


def discover_units(patterns: list[str], fmt: str, encoding: str = "utf-8", member_pattern: str = "*") -> list[CsvUnit]:
    if fmt not in SUPPORTED_FORMATS:
        raise ValueError(f"format non supporté: {fmt} (attendu: {SUPPORTED_FORMATS})")
    paths: list[Path] = []
    for pattern in patterns:
        paths.extend(Path(p) for p in glob.glob(pattern))
    units: list[CsvUnit] = []
    for path in sorted(set(paths)):
        if fmt == "csv":
            units.append(CsvUnit(path, None, encoding))
            continue
        try:
            with zipfile.ZipFile(path) as zf:
                members = sorted(
                    n for n in zf.namelist()
                    if not n.endswith("/") and fnmatch.fnmatch(os.path.basename(n), member_pattern)
                )
        except zipfile.BadZipFile as exc:
            raise ValueError(f"archive ZIP invalide ou incomplète: {path}") from exc
        units.extend(CsvUnit(path, m, encoding) for m in members)
    return units


@dataclass
class Row:
    line: int                     # numéro de ligne de données (1 = première ligne après l'en-tête)
    values: list[str]
    record: dict[str, str] | None  # None si la ligne est mal formée
    error: str | None = None


def iter_rows(unit: CsvUnit, start_after: int = 0) -> Iterator[tuple[list[str], Row]]:
    """Itère sur les lignes d'une unité en sautant les `start_after` premières.

    Les lignes sautées ne sont pas converties en dict (reprise rapide sur gros fichiers).
    Une ligne dont le nombre de colonnes ne correspond pas à l'en-tête est renvoyée avec
    `error` renseigné (destinée à la DLQ) au lieu de lever une exception.
    """
    with unit.open_text() as fh:
        reader = csv.reader(fh)
        try:
            header = [h.strip() for h in next(reader)]
        except StopIteration:
            return
        for line, values in enumerate(reader, start=1):
            if line <= start_after:
                continue
            if not values or (len(values) == 1 and values[0] == ""):
                continue  # ligne vide (souvent en fin de fichier)
            if len(values) != len(header):
                yield header, Row(line, values, None, f"{len(values)} colonnes au lieu de {len(header)}")
                continue
            yield header, Row(line, values, dict(zip(header, values)))
