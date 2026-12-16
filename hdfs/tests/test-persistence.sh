#!/usr/bin/env bash
# Script exécuté sur le PC hôte (Git Bash/WSL/Linux), jamais dans le NameNode.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
docker compose exec -T namenode prepare-persistence.sh
docker compose stop datanode-1 datanode-2 namenode
# Force la recréation des conteneurs en conservant leurs volumes nommés.
docker compose up -d --force-recreate namenode datanode-1 datanode-2
docker compose exec -T namenode verify-persistence.sh
