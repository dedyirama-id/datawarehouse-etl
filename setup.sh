#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
docker exec -i aw-etl psql -U postgres -d postgres -c "CREATE DATABASE aw_oltp;"
docker exec -i aw-etl psql -U postgres -d postgres -c "CREATE DATABASE aw_staging;"
docker exec -i aw-etl psql -U postgres -d postgres -c "CREATE DATABASE aw_dwh;"

docker exec -i -w //seed aw-etl psql -U postgres -d aw_oltp < "$SCRIPT_DIR/seed/install.sql"