# -*- coding: utf-8 -*-
from __future__ import annotations

import json
from pathlib import Path
from typing import Any


class PolizaNomina212LocalSender:
    """
    Sender local temporal para integración 212.

    route ECC:
      guarda el TXT original en output/212/ecc

    route S4H:
      guarda el JSON OUT en output/212/s4h
    """

    def send(
        self,
        out_bytes: bytes,
        destination_config: dict[str, Any],
        **kwargs,
    ) -> dict[str, Any]:

        payload = json.loads(out_bytes.decode("utf-8"))

        route = payload.get("route")
        source_file = payload.get("source_file") or kwargs.get("output_filename")

        base_output_dir = Path(
            destination_config.get(
                "base_output_dir",
                "/opt/airflow/data/output/212",
            )
        )

        ecc_dir = Path(destination_config.get("ecc_dir", base_output_dir / "ecc"))
        s4h_dir = Path(destination_config.get("s4h_dir", base_output_dir / "s4h"))

        ecc_dir.mkdir(parents=True, exist_ok=True)
        s4h_dir.mkdir(parents=True, exist_ok=True)

        if route == "ECC":
            original_text = payload.get("original_text")

            if not original_text:
                raise ValueError(
                    f"Route ECC pero no viene original_text. source_file={source_file}"
                )

            ecc_path = ecc_dir / source_file
            ecc_path.write_text(original_text, encoding="utf-8")

            return {
                "route": "ECC",
                "status": "SUCCEEDED",
                "target": str(ecc_path),
                "source_file": source_file,
            }

        if route == "S4H":
            safe_source = str(source_file).replace("/", "_").replace("\\", "_")
            out_path = s4h_dir / f"{safe_source}.json"

            out_path.write_bytes(out_bytes)

            return {
                "route": "S4H",
                "status": "SUCCEEDED",
                "target": str(out_path),
                "source_file": source_file,
                "polizas_count": payload.get("polizas_count", 0),
            }

        raise ValueError(f"Route no soportada para 212 local sender: {route}")