FROM astrocrpublic.azurecr.io/runtime:3.1-1-python-3.12
RUN python -m venv dbt_venv && source dbt_venv/bin/activate \
    && pip install --no-cache-dir dbt-clickhouse && deactivate