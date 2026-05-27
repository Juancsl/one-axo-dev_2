# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import logging
from typing import Any

import requests
from airflow.providers.sftp.hooks.sftp import SFTPHook


class PolizaNomina212Sender:
    """
    Sender custom para integración 212.

    route = ECC:
      - Envía TXT original a SFTP ECC.

    route = S4H:
      - Obtiene token CSRF.
      - Envía pólizas a SAP S4H una por una.
    """

    def send(
        self,
        out_bytes: bytes,
        destination_config: dict[str, Any],
        **kwargs,
    ) -> dict[str, Any]:

        payload = json.loads(out_bytes.decode("utf-8"))
        route = payload.get("route")

        if route == "ECC":
            return self._send_ecc(
                payload=payload,
                destination_config=destination_config,
                **kwargs,
            )

        if route == "S4H":
            return self._send_s4h(
                payload=payload,
                destination_config=destination_config,
                **kwargs,
            )

        raise ValueError(f"Route no soportada para 212: {route}")

    # ================================================================
    # ECC
    # ================================================================
    def _send_ecc(
        self,
        payload: dict[str, Any],
        destination_config: dict[str, Any],
        **kwargs,
    ) -> dict[str, Any]:

        source_file = payload.get("source_file") or kwargs.get("output_filename")
        original_text = payload.get("original_text")

        if not original_text:
            raise ValueError(
                f"No viene original_text para enviar ECC. source_file={source_file}"
            )

        ecc_conn_id = destination_config.get("ecc_sftp_conn_id")
        ecc_remote_path = destination_config.get("ecc_remote_path")

        if not ecc_conn_id:
            raise ValueError("Falta destination_config.ecc_sftp_conn_id")

        if not ecc_remote_path:
            raise ValueError("Falta destination_config.ecc_remote_path")

        remote_file_path = f"{ecc_remote_path.rstrip('/')}/{source_file}"

        logging.info(
            "212 ECC: enviando archivo %s a %s usando conn_id=%s",
            source_file,
            remote_file_path,
            ecc_conn_id,
        )

        hook = SFTPHook(ftp_conn_id=ecc_conn_id)

        with hook.get_conn() as sftp_client:
            with sftp_client.file(remote_file_path, mode="w") as remote_file:
                remote_file.write(original_text)

        return {
            "route": "ECC",
            "status": "SUCCEEDED",
            "target": remote_file_path,
            "source_file": source_file,
        }

    # ================================================================
    # S4H
    # ================================================================
    def _send_s4h(
        self,
        payload: dict[str, Any],
        destination_config: dict[str, Any],
        **kwargs,
    ) -> dict[str, Any]:

        service_url = destination_config.get("s4h_service_url")
        username = destination_config.get("s4h_username")
        password = destination_config.get("s4h_password")

        if not service_url:
            raise ValueError("Falta destination_config.s4h_service_url")

        if not username or not password:
            raise ValueError("Faltan credenciales S4H en destination_config")

        polizas = payload.get("polizas") or []

        if not polizas:
            raise ValueError(
                f"No hay pólizas para enviar a S4H. source_file={payload.get('source_file')}"
            )

        session = requests.Session()
        session.auth = (username, password)

        logging.info("212 S4H: solicitando CSRF token a %s", service_url)

        token_response = session.get(
            service_url,
            headers={
                "Accept": "application/json",
                "x-csrf-token": "fetch",
            },
            timeout=60,
        )

        token_response.raise_for_status()

        csrf_token = token_response.headers.get("x-csrf-token")

        if not csrf_token:
            raise ValueError("No se recibió x-csrf-token desde S4H")

        results = []

        for poliza in polizas:
            idext = poliza.get("IDEXT")

            logging.info(
                "212 S4H: enviando póliza IDEXT=%s source_file=%s",
                idext,
                payload.get("source_file"),
            )

            response = session.post(
                service_url,
                headers={
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                    "x-csrf-token": csrf_token,
                },
                json=poliza,
                timeout=120,
            )

            result = {
                "IDEXT": idext,
                "status_code": response.status_code,
                "ok": response.ok,
                "response_text": response.text[:2000],
            }

            results.append(result)

            if not response.ok:
                raise RuntimeError(
                    f"Falló envío S4H para IDEXT={idext}. "
                    f"HTTP {response.status_code}: {response.text[:1000]}"
                )

        return {
            "route": "S4H",
            "status": "SUCCEEDED",
            "target": service_url,
            "source_file": payload.get("source_file"),
            "polizas_sent": len(results),
            "results": results,
        }