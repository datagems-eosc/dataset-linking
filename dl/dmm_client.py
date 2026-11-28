"""Client for registering Dataset Linking graphs in Data Model Management."""

from __future__ import annotations

import copy
import logging
import os
from typing import Any, Dict, Optional

import requests

from dl.datagems_auth import get_access_token


logger = logging.getLogger("uvicorn.error")

DMM_API_BASE_URL = os.getenv(
    "DATAGEMS_API_BASE_URL",
    "https://datagems-dev.scayle.es",
).rstrip("/")
DMM_DATASET_LINKING_REGISTER_URL = os.getenv(
    "DMM_DATASET_LINKING_REGISTER_URL",
    f"{DMM_API_BASE_URL}/dmm/api/v1/dataset-linking/register",
)
DMM_REQUEST_TIMEOUT_SECONDS = float(os.getenv("DMM_REQUEST_TIMEOUT_SECONDS", "30"))


class DMMRegistrationError(RuntimeError):
    """Raised when DMM cannot register a Dataset Linking graph."""

    def __init__(self, message: str, status_code: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code


def prepare_graph_for_dmm(graph: Dict[str, Any]) -> Dict[str, Any]:
    """Return a DMM-safe copy for Dataset Linking registration.

    Dataset and FileObject nodes are references to objects already stored in
    MoMa, so their metadata must not be sent in a relationship payload.
    ``distribution`` edges are also omitted: MoMa can reconstruct them from
    its stored dataset metadata and validates them when they are supplied.
    """
    payload = copy.deepcopy(graph)
    for node in payload.get("nodes", []) or []:
        labels = node.get("labels") or []
        if "sc:Dataset" in labels or "cr:FileObject" in labels:
            node["properties"] = {}
    payload["edges"] = [
        edge for edge in payload.get("edges", []) or []
        if "distribution" not in (edge.get("labels") or [])
    ]
    return payload


def register_graph_in_dmm(
        graph: Dict[str, Any],
        token: Optional[str] = None,
) -> Dict[str, Any]:
    """Register one graph in DMM and return its decoded response."""
    bearer_token = token or get_access_token()
    payload = prepare_graph_for_dmm(graph)
    headers = {
        "Authorization": f"Bearer {bearer_token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }

    logger.info(
        "Registering Dataset Linking graph in DMM: nodes=%s edges=%s url=%s",
        len(payload.get("nodes", []) or []),
        len(payload.get("edges", []) or []),
        DMM_DATASET_LINKING_REGISTER_URL,
    )
    try:
        response = requests.post(
            DMM_DATASET_LINKING_REGISTER_URL,
            headers=headers,
            json=payload,
            timeout=DMM_REQUEST_TIMEOUT_SECONDS,
            verify=False,
        )
        response.raise_for_status()
    except requests.Timeout as exc:
        logger.error("DMM Dataset Linking registration timed out", exc_info=True)
        raise DMMRegistrationError("DMM registration timed out") from exc
    except requests.RequestException as exc:
        status_code = getattr(exc.response, "status_code", None)
        response_text = getattr(exc.response, "text", "")
        logger.error(
            "DMM Dataset Linking registration failed: status_code=%s response=%s",
            status_code or "unavailable",
            response_text,
            exc_info=True,
        )
        raise DMMRegistrationError(
            f"DMM registration failed"
            f"{f' with HTTP {status_code}' if status_code else ''}: {response_text}",
            status_code=status_code,
        ) from exc

    try:
        response_payload = response.json()
    except ValueError:
        response_payload = {"status_code": response.status_code, "content": response.text}

    logger.info(
        "Dataset Linking graph registered successfully in DMM: status_code=%s",
        response.status_code,
    )
    return response_payload
