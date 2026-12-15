"""Points de reprise (checkpoints) persistés sur disque.

Garantit la continuité de l'ingestion : si un producteur est arrêté (crash, redémarrage
du conteneur, Ctrl+C), il reprend à la dernière ligne dont la livraison à Kafka a été
CONFIRMÉE par le broker, au lieu de tout renvoyer ou de perdre des données.

Sémantique : "at-least-once". Au pire, les lignes envoyées après le dernier checkpoint
sont renvoyées une fois ; le champ `record_id` des messages permet de les dédoublonner.
"""

from __future__ import annotations

import copy
import json
import os
import tempfile
from pathlib import Path
from typing import Any


class CheckpointStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._state: dict[str, Any] = self._load()

    def _load(self) -> dict[str, Any]:
        if not self.path.exists():
            return {}
        try:
            with open(self.path, encoding="utf-8") as fh:
                return json.load(fh)
        except (OSError, json.JSONDecodeError):
            # Fichier corrompu (arrêt brutal pendant l'écriture d'une ancienne version) :
            # on le met de côté plutôt que de planter.
            self.path.rename(self.path.with_suffix(".corrupt"))
            return {}

    def get(self, unit_id: str) -> dict[str, Any]:
        # copie profonde : modifier le résultat ne change pas l'état tant qu'update() n'est pas appelé
        return copy.deepcopy(self._state.get(unit_id, {}))

    def update(self, unit_id: str, **values: Any) -> None:
        entry = self._state.setdefault(unit_id, {})
        entry.update(copy.deepcopy(values))
        self._save()

    def reset(self, unit_id: str | None = None) -> None:
        if unit_id is None:
            self._state.clear()
        else:
            self._state.pop(unit_id, None)
        self._save()

    def all(self) -> dict[str, Any]:
        return copy.deepcopy(self._state)

    def _save(self) -> None:
        # Écriture atomique : fichier temporaire puis rename (jamais de fichier à moitié écrit).
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=self.path.name, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(self._state, fh, indent=2, sort_keys=True)
            os.replace(tmp, self.path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
