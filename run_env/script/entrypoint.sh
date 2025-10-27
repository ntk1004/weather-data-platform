#!/bin/bash
set -e

if [ -e "/opt/airflow/requirements.txt" ]; then
  $(command python) -m pip install --upgrade pip || true
  $(command -v pip) install --user -r requirements.txt || true
fi

$(command -v airflow) db upgrade || ($(command -v airflow) db init && $(command -v airflow) db upgrade)

# Ensure default admin user exists (idempotent)
airflow users create \
  --username admin \
  --firstname admin \
  --lastname admin \
  --role Admin \
  --email admin@example.com \
  --password admin || true

exec airflow webserver