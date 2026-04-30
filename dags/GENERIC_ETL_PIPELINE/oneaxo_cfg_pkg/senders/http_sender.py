# Archivo: GENERIC_ETL_PIPELINE/oneaxo_cfg_pkg/senders/http_sender.py

import requests
import logging
import json
from airflow.models import Variable
# Reutilizamos la clase ApiClient para la lógica de refresco de token
from GENERIC_ETL_PIPELINE.oneaxo_cfg_pkg.core.api_auth_client import ApiClient
# Importamos la excepción personalizada para un manejo de errores robusto
from GENERIC_ETL_PIPELINE.oneaxo_cfg_pkg.core.exceptions import HttpSenderError

class HttpApiSender:
    def send(self, payload: bytes, config: dict, **kwargs) -> dict:
        """
        Envía un payload a un endpoint HTTP, manejando diferentes estrategias
        de autenticación y obteniendo credenciales de Variables de Airflow.
        """
        auth_config = config.get("auth", {})
        auth_type = auth_config.get("type", "none")
        endpoint = config.get("http_endpoint")
        
        # --- ESTRATEGIA 1: Usar ApiClient para autenticación con refresco de token ---
        if auth_type == "bearer_refresh":
            variable_name = auth_config.get("airflow_variable_name")
            if not variable_name:
                raise ValueError("La auth 'bearer_refresh' requiere 'airflow_variable_name'.")
            
            try:
                creds = Variable.get(variable_name, deserialize_json=True)
                client = ApiClient(**creds)
                
                # El payload que espera el ApiClient podría ser JSON, lo decodificamos.
                json_payload = json.loads(payload.decode('utf-8'))
                
                # Delegamos la llamada al ApiClient, que gestiona el token.
                response = client.post(endpoint=endpoint, payload=json_payload)
                
                logging.info(f"Petición (ApiClient) exitosa con status: {response.status_code}")
                return {"status_code": response.status_code, "response_text": response.text}
                
            except Exception as e:
                raise HttpSenderError(
                    message=f"{e}",
                    status_code=e.status,
                    response_text=e.error_text,
                    target=e.target
                ) from e

        # --- ESTRATEGIA 2: Usar 'requests' para autenticación simple (basic, bearer estático, none) ---
        base_url = config.get("http_base_url")
        if not base_url or not endpoint:
            raise ValueError("La configuración para auth simple debe incluir 'http_base_url' y 'http_endpoint'.")

        full_url = f"{base_url.rstrip('/')}/{endpoint.lstrip('/')}"
        method = config.get("http_method", "POST")
        headers = config.get("headers", {})
        auth_param = None
        
        variable_name = auth_config.get("airflow_variable_name")
        if variable_name:
            creds = Variable.get(variable_name, deserialize_json=True)
            if auth_type == "basic":
                auth_param = (creds.get("username"), creds.get("password"))
                logging.info(f"Usando autenticación Básica para el usuario: {creds.get('username')}")
            elif auth_type == "bearer":
                headers["Authorization"] = f"Bearer {creds.get('token')}"
                logging.info("Usando autenticación por Token Bearer estático.")

        if "Content-Type" not in headers:
            headers["Content-Type"] = "application/json"

        try:
            logging.info(f"Enviando petición {method} a {full_url}")
            response = requests.request(
                method=method,
                url=full_url,
                data=payload,
                headers=headers,
                auth=auth_param,
                timeout=180
            )
            response.raise_for_status()
            
            logging.info(f"Petición (requests) exitosa con status: {response.status_code}")
            return {"url": full_url, "status_code": response.status_code, "response_text": response.text}
            
        except requests.exceptions.HTTPError as http_err:
            raise HttpSenderError(
                message=f"Error HTTP {http_err.response.status_code}",
                status_code=http_err.response.status_code,
                response_text=http_err.response.text
            ) from http_err
        except requests.exceptions.RequestException as e:
            raise HttpSenderError(message=f"Error de red al enviar a {full_url}: {e}") from e
