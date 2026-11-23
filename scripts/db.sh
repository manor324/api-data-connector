#!/usr/bin/env bash
# Helper script to manage local PostgreSQL container
set -euo pipefail

CONTAINER_NAME="connector_postgres"
IMAGE="postgres:16-alpine"
DB_USER="postgres"
DB_PASS="postgres"
DB_NAME="connector_db"
DB_PORT="5432"

usage() {
    echo "Usage: $0 {up|down|status|logs|psql|reset}"
    exit 1
}

cmd="${1:-}"

case "$cmd" in
    up)
        if docker ps --filter "name=${CONTAINER_NAME}" --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
            echo "PostgreSQL container '${CONTAINER_NAME}' is already running."
            exit 0
        fi
        if docker ps -a --filter "name=${CONTAINER_NAME}" --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
            echo "Starting existing container '${CONTAINER_NAME}'..."
            docker start "${CONTAINER_NAME}"
        else
            echo "Creating and starting new container '${CONTAINER_NAME}'..."
            docker run -d \
                --name "${CONTAINER_NAME}" \
                -e POSTGRES_USER="${DB_USER}" \
                -e POSTGRES_PASSWORD="${DB_PASS}" \
                -e POSTGRES_DB="${DB_NAME}" \
                -p "${DB_PORT}:5432" \
                -v connector_postgres_data:/var/lib/postgresql/data \
                "${IMAGE}"
        fi
        echo "Waiting for PostgreSQL to become healthy..."
        for i in {1..30}; do
            if docker exec "${CONTAINER_NAME}" pg_isready -U "${DB_USER}" -d "${DB_NAME}" >/dev/null 2>&1; then
                echo "PostgreSQL is ready on localhost:${DB_PORT}!"
                exit 0
            fi
            sleep 1
        done
        echo "PostgreSQL did not become ready in time." >&2
        exit 1
        ;;
    down)
        echo "Stopping container '${CONTAINER_NAME}'..."
        docker stop "${CONTAINER_NAME}" || true
        ;;
    status)
        docker ps --filter "name=${CONTAINER_NAME}"
        ;;
    logs)
        docker logs -f "${CONTAINER_NAME}"
        ;;
    psql)
        docker exec -it "${CONTAINER_NAME}" psql -U "${DB_USER}" -d "${DB_NAME}"
        ;;
    reset)
        echo "Removing container and data volume..."
        docker rm -f "${CONTAINER_NAME}" || true
        docker volume rm -f connector_postgres_data || true
        echo "Reset complete."
        ;;
    *)
        usage
        ;;
esac
