from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional


@dataclass
class OracleSettings:
    user: str
    password: str
    host: Optional[str] = None
    port: int = 1521
    service_name: Optional[str] = None
    dsn: Optional[str] = None
    thick_mode: bool = False
    client_lib_dir: Optional[str] = None

    @staticmethod
    def from_env() -> "OracleSettings":
        user = os.environ.get("ORACLE_USER", "").strip()
        password = os.environ.get("ORACLE_PASSWORD", "").strip()
        host = os.environ.get("ORACLE_HOST")
        service_name = os.environ.get("ORACLE_SERVICE_NAME")
        port_str = os.environ.get("ORACLE_PORT", "1521")
        dsn = os.environ.get("ORACLE_DSN")
        thick_mode = os.environ.get("ORACLE_THICK_MODE", "false").lower() in {"1", "true", "yes"}
        client_lib_dir = os.environ.get("ORACLE_CLIENT_LIB_DIR")

        try:
            port = int(port_str)
        except ValueError:
            port = 1521

        return OracleSettings(
            user=user,
            password=password,
            host=host,
            port=port,
            service_name=service_name,
            dsn=dsn,
            thick_mode=thick_mode,
            client_lib_dir=client_lib_dir,
        )

    def build_dsn(self) -> str:
        if self.dsn:
            return self.dsn
        if not self.host or not self.service_name:
            raise ValueError("Either ORACLE_DSN or ORACLE_HOST and ORACLE_SERVICE_NAME must be set")
        return f"{self.host}:{self.port}/{self.service_name}"

