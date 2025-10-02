"""DAG Run Summary Plugin for Apache Airflow 3.x

This plugin provides a custom view displaying DAG run task statistics directly
in the Airflow UI. It follows Airflow 3.x best practices using FastAPI for
backend endpoints and external views for UI integration.

Features:
- FastAPI endpoints for retrieving DAG run and task statistics
- External view integration for seamless UI embedding
- Support for both Airflow 3.x (/api/v2) and 2.x (/api/v1) REST APIs
- Comprehensive error handling and logging
- Production-ready authentication integration

Architecture:
- FastAPI app serves API endpoints and HTML pages
- External view embeds the interface via iframe
- API endpoints with automatic fallback (v2 -> v1)
- JWT token authentication integration

Author: Generated using Airflow 3.1 best practices
Documentation: https://www.astronomer.io/docs/learn/using-airflow-plugins
"""

import os
import logging
from typing import Any, Dict, Optional

from airflow.plugins_manager import AirflowPlugin
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
import requests

# Configure logging
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# --- Configuration ---

AIRFLOW_API_BASE_URL_V2 = os.environ.get(
    "AIRFLOW_API_BASE_URL_V2", "http://localhost:8080/api/v2"
)
AIRFLOW_API_BASE_URL_V1 = os.environ.get(
    "AIRFLOW_API_BASE_URL_V1", "http://localhost:8080/api/v1"
)
API_TIMEOUT = int(os.environ.get("DAG_SUMMARY_API_TIMEOUT", "10"))

# --- FastAPI Application ---

app = FastAPI(
    title="DAG Summary Plugin API",
    description="Provides DAG run and task statistics for Airflow workflows",
    version="1.0.0",
)
