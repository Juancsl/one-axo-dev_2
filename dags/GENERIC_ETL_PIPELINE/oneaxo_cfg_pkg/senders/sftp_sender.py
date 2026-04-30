# Archivo: GENERIC_ETL_PIPELINE/oneaxo_cfg_pkg/senders/sftp_sender.py
import logging
from io import BytesIO
from airflow.providers.sftp.hooks.sftp import SFTPHook

class SftpSender:
    def send(self, payload: bytes, config: dict, **kwargs) -> dict:
        """
        Envía un payload a un destino SFTP, creando el directorio de destino si no existe.
        """
        sftp_conn_id = config["sftp_conn_id"]
        output_path = config["sftp_output_path"]
        output_filename = kwargs["output_filename"]
        remote_path = f"{output_path.rstrip('/')}/{output_filename}"

        logging.info(f"Iniciando envío a SFTP. Destino: {remote_path}")
        
        hook = SFTPHook(ssh_conn_id=sftp_conn_id)
        with hook.get_conn() as sftp_client:
            try:
                # 1. Intentamos obtener el estado del directorio de destino.
                logging.info(f"Verificando si el directorio '{output_path}' existe...")
                sftp_client.stat(output_path)
                logging.info("El directorio ya existe.")
            except IOError:
                # 2. Si stat falla con IOError, significa que el directorio no existe.
                logging.warning(f"El directorio '{output_path}' no existe. Creándolo...")
                sftp_client.mkdir(output_path)
                logging.info(f"Directorio '{output_path}' creado con éxito.")
            
            # 3. Procedemos con la subida del archivo.
            logging.info(f"Subiendo archivo a {remote_path}...")
            sftp_client.putfo(BytesIO(payload), remote_path)
            logging.info("Archivo subido con éxito.")
        
        return {"remote_output_path": remote_path}