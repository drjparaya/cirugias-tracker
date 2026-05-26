#!/usr/bin/env python3
"""
NEUROCIRUGIA_2025_DATOS_CRUDOS_TIEMPOS_HOSPITALIZACION.py

Construye una base cruda y auditable para todas las cirugias de
NEUROCIRUGIA realizadas en 2025, combinando:

1. /pabellon/printXlspabellon como fuente quirurgica principal.
2. Ficha Digital (/registroclinico/*) para hospitalizacion,
   ingreso/alta, diagnosticos y trazabilidad documental.

El objetivo es dejar tablas listas para analisis posterior, sin generar
graficos ni estadisticas interpretativas.
"""
from __future__ import annotations

from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import importlib.util
import json
import logging
import os
import re
import sys
import time
import unicodedata
from datetime import date, datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from bs4 import BeautifulSoup

try:
    import pdfplumber
except Exception:  # pragma: no cover - optional dependency
    pdfplumber = None


TEAM_NAME = "NEUROCIRUGIA"
START_DATE = date(2025, 1, 1)
END_DATE = date(2025, 12, 31)
END_DATE_STR = END_DATE.strftime("%d/%m/%Y")

LOGIN_URL = "http://10.6.84.181/login"
COOKIE_REFRESH_URL = "http://10.6.84.191/proyectos/gestion_clinica/index.php?id_sector=166"
SISTEMAS_URL = "http://10.6.84.181/sistemas"
SISTEMA_REDIRECT_URL = "http://10.6.84.181/sistema_redirect"
PRODUCCION_XLS_URL = "http://10.6.84.181/pabellon/printXlspabellon"
FICHA_BUSCAR_URL = "http://10.6.84.181/registroclinico/buscar"
TRAE_CUENTAS_URL = "http://10.6.84.181/registroclinico/traeCuentas"
LISTAR_PROCEDIMIENTOS_URL = "http://10.6.84.181/registroclinico/listarProcedimientos"
LISTAR_PATOLOGIAS_URL = "http://10.6.84.181/registroclinico/listarPatologiasActuales"
BASE_URL = "http://10.6.84.181"

ROLE_COLUMNS = [
    "CIRUJANO",
    "AYUDANTE CIRUJANO 1",
    "AYUDANTE CIRUJANO 2",
    "AYUDANTE CIRUJANO 3",
    "AYUDANTE CIRUJANO 4",
]

SOURCE_KEYS = [
    "CTA CTE",
    "FECHA Y HORA INICIO INTERVENCION",
    "INTERVENCION PROPUESTA",
    "PROTOCOLO QX",
]

BASE_DIR = Path(__file__).resolve().parent
OUTPUT_PREFIX = os.environ.get("NEURO_RAW_OUTPUT_PREFIX", "").strip()
SOURCE_NEURO_CSV = BASE_DIR / "neurocirugia_2025_estadistica.partial.csv"

MAX_PARALLEL_SOURCE_CHUNKS = 2
REQUEST_TIMEOUT_SECONDS = 120
MIN_SPLIT_RANGE_DAYS = 1
SAVE_EVERY_N_HOSPITALIZATIONS = 5
FETCH_PROTOCOL_PDF_TEXT = os.environ.get("NEURO_RAW_DISABLE_PROTOCOL_PDF", "0") not in {"1", "true", "TRUE"}
LIMIT_HOSPITALIZATIONS = int(os.environ.get("NEURO_RAW_LIMIT_HOSPITALIZATIONS", "0") or 0)
FORCE_SOURCE_DOWNLOAD = os.environ.get("NEURO_RAW_FORCE_SOURCE_DOWNLOAD", "0") in {"1", "true", "TRUE"}


def _prefixed_path(filename: str) -> Path:
    return BASE_DIR / f"{OUTPUT_PREFIX}{filename}"


LOG_FILE = _prefixed_path("neurocirugia_2025_datos_crudos_tiempos_hospitalizacion.log")
FINAL_XLSX = _prefixed_path("neurocirugia_2025_datos_crudos_tiempos_hospitalizacion.xlsx")
PROGRESS_JSON = _prefixed_path("neurocirugia_2025_datos_crudos_tiempos_hospitalizacion.progress.json")
FAILED_RANGES_JSON = _prefixed_path("neurocirugia_2025_datos_crudos_tiempos_hospitalizacion.failed_ranges.json")


CIRUGIAS_COLUMNS = [
    "id_registro",
    "id_hospitalizacion",
    "rut_paciente",
    "nombre_paciente",
    "fecha_nacimiento",
    "edad_al_momento_cirugia",
    "sexo",
    "fecha_ingreso_hospitalario",
    "hora_ingreso_hospitalario",
    "datetime_ingreso_hospitalario",
    "fuente_ingreso_hospitalario",
    "fecha_alta_hospitalaria",
    "hora_alta_hospitalaria",
    "datetime_alta_hospitalaria",
    "fuente_alta_hospitalaria",
    "estado_egreso",
    "fecha_cirugia",
    "hora_ingreso_pabellon",
    "hora_inicio_anestesia",
    "hora_incision",
    "hora_termino_cirugia",
    "hora_salida_pabellon",
    "datetime_referencia_inicio_cirugia",
    "campo_usado_como_inicio_cirugia",
    "duracion_ingreso_a_cirugia_horas",
    "duracion_ingreso_a_cirugia_dias",
    "duracion_cirugia_minutos",
    "duracion_pabellon_minutos",
    "tipo_cirugia_urgencia_electiva_original",
    "prestacion_codigo",
    "prestacion_nombre",
    "procedimiento_texto_original",
    "diagnostico_ingreso_original",
    "diagnostico_quirurgico_original",
    "diagnostico_egreso_original",
    "cirujano_principal_original",
    "cirujano_principal_normalizado",
    "segundo_cirujano_original",
    "ayudantes_original",
    "anestesista_original",
    "pabellon",
    "unidad_origen",
    "servicio_origen",
    "unidad_destino_postoperatorio",
    "numero_cirugia_en_hospitalizacion",
    "es_primera_cirugia_de_hospitalizacion",
    "hubo_intervenciones_posteriores_en_misma_hospitalizacion",
    "numero_total_cirugias_neuroqx_en_hospitalizacion",
    "observaciones_extraccion",
    "url_o_referencia_ficha",
    "fecha_hora_extraccion",
]

HOSPITALIZACIONES_COLUMNS = [
    "id_hospitalizacion",
    "rut_paciente",
    "nombre_paciente",
    "fecha_ingreso_hospitalario",
    "hora_ingreso_hospitalario",
    "datetime_ingreso_hospitalario",
    "fuente_ingreso_hospitalario",
    "fecha_alta_hospitalaria",
    "hora_alta_hospitalaria",
    "datetime_alta_hospitalaria",
    "fuente_alta_hospitalaria",
    "estado_egreso",
    "servicio_ingreso",
    "unidad_ingreso",
    "servicio_egreso",
    "unidad_egreso",
    "diagnostico_ingreso_original",
    "diagnostico_egreso_original",
    "fecha_primera_cirugia_neuroqx",
    "datetime_primera_cirugia_neuroqx",
    "cirujano_principal_primera_cirugia",
    "diagnostico_quirurgico_primera_cirugia",
    "procedimiento_primera_cirugia",
    "tiempo_ingreso_a_primera_cirugia_horas",
    "tiempo_ingreso_a_primera_cirugia_dias",
    "tiempo_primera_cirugia_a_alta_horas",
    "tiempo_primera_cirugia_a_alta_dias",
    "tiempo_total_hospitalizacion_horas",
    "tiempo_total_hospitalizacion_dias",
    "numero_total_cirugias_neuroqx",
    "tuvo_mas_de_una_cirugia_neuroqx",
    "fechas_cirugias_neuroqx",
    "procedimientos_cirugias_neuroqx",
    "cirujanos_principales_cirugias_neuroqx",
    "observaciones_extraccion",
    "fecha_hora_extraccion",
]

REINTERVENCIONES_COLUMNS = [
    "id_hospitalizacion",
    "rut_paciente",
    "nombre_paciente",
    "numero_reintervencion",
    "fecha_primera_cirugia",
    "datetime_primera_cirugia",
    "procedimiento_primera_cirugia",
    "cirujano_principal_primera_cirugia",
    "diagnostico_primera_cirugia",
    "fecha_reintervencion",
    "datetime_reintervencion",
    "procedimiento_reintervencion",
    "diagnostico_reintervencion",
    "cirujano_principal_reintervencion",
    "ayudantes_reintervencion",
    "anestesista_reintervencion",
    "tiempo_desde_primera_cirugia_horas",
    "tiempo_desde_primera_cirugia_dias",
    "tiempo_desde_cirugia_previa_horas",
    "tiempo_desde_cirugia_previa_dias",
    "motivo_reintervencion_texto_original",
    "resumen_breve_protocolo_original",
    "url_o_referencia_ficha",
    "observaciones_extraccion",
    "fecha_hora_extraccion",
]

PROTOCOLOS_COLUMNS = [
    "id_protocolo",
    "id_hospitalizacion",
    "rut_paciente",
    "fecha_cirugia",
    "hora_cirugia",
    "procedimiento_original",
    "diagnostico_original",
    "cirujano_principal_original",
    "equipo_quirurgico_original",
    "anestesista_original",
    "texto_protocolo_completo_o_fragmento_relevante",
    "hallazgos_operatorios_original",
    "tecnica_operatoria_original",
    "complicaciones_intraoperatorias_original",
    "fallecido_en_pabellon_original",
    "destino_postoperatorio_original",
    "url_o_referencia_ficha",
    "fecha_hora_extraccion",
]

FALLECIMIENTOS_COLUMNS = [
    "id_registro",
    "rut_paciente",
    "nombre_paciente",
    "fecha_cirugia",
    "procedimiento_original",
    "diagnostico_original",
    "cirujano_principal_original",
    "anestesista_original",
    "texto_original_donde_se_menciona_fallecimiento",
    "campo_origen",
    "fuente",
    "url_o_referencia_ficha",
    "observaciones_extraccion",
    "fecha_hora_extraccion",
]

PROBLEMAS_COLUMNS = [
    "id_registro",
    "rut_paciente",
    "tipo_problema",
    "campo_afectado",
    "valor_original",
    "descripcion_problema",
    "accion_realizada",
    "requiere_revision_manual",
    "url_o_referencia_ficha",
    "fecha_hora_extraccion",
]

DICCIONARIO_COLUMNS = [
    "nombre_hoja",
    "nombre_variable",
    "descripcion",
    "tipo_dato",
    "fuente_preferente",
    "regla_de_extraccion",
    "regla_de_calculo_si_aplica",
    "valores_posibles_si_aplica",
    "observaciones",
]

SHEET_ORDER = [
    "cirugias_2025_raw",
    "hospitalizaciones_2025_raw",
    "reintervenciones_raw",
    "protocolos_operatorios_raw",
    "fallecimientos_pabellon_raw",
    "problemas_datos_raw",
    "diccionario_variables",
]

SHEET_COLUMNS: dict[str, list[str]] = {
    "cirugias_2025_raw": CIRUGIAS_COLUMNS,
    "hospitalizaciones_2025_raw": HOSPITALIZACIONES_COLUMNS,
    "reintervenciones_raw": REINTERVENCIONES_COLUMNS,
    "protocolos_operatorios_raw": PROTOCOLOS_COLUMNS,
    "fallecimientos_pabellon_raw": FALLECIMIENTOS_COLUMNS,
    "problemas_datos_raw": PROBLEMAS_COLUMNS,
    "diccionario_variables": DICCIONARIO_COLUMNS,
}

CSV_OUTPUTS = {
    sheet_name: _prefixed_path(f"{sheet_name}.csv")
    for sheet_name in SHEET_ORDER
    if sheet_name != "diccionario_variables"
}
CSV_OUTPUTS["diccionario_variables"] = _prefixed_path("diccionario_variables.csv")


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(LOG_FILE, encoding="utf-8"),
        ],
    )


def _announce(message: str) -> None:
    print(message)
    logging.info(message)


def _load_credentials() -> tuple[str, str]:
    try:
        censo_path = BASE_DIR / "CENSO AUTOMATICO 6.0.py"
        spec = importlib.util.spec_from_file_location("censo_automatico_mod", censo_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        cfg = module.load_config()
        logging.info("Credentials loaded from CENSO AUTOMATICO 6.0.py (user: %s)", cfg.username)
        return cfg.username, cfg.password
    except Exception as exc:
        logging.warning("Could not import CENSO config (%s) — reading .env/defaults", exc)

    dotenv: dict[str, str] = {}
    env_file = BASE_DIR / ".env"
    if env_file.exists():
        for raw in env_file.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            dotenv[key.strip()] = value.strip().strip('"').strip("'")

    username = os.environ.get("CENSO_USERNAME") or dotenv.get("CENSO_USERNAME")
    password = os.environ.get("CENSO_PASSWORD") or dotenv.get("CENSO_PASSWORD")
    if not username or not password:
        raise RuntimeError(
            "Missing credentials. Define CENSO_USERNAME and CENSO_PASSWORD in the environment or .env"
        )
    return username, password


def login(username: str, password: str) -> requests.Session:
    session = requests.Session()

    resp = session.get(LOGIN_URL, timeout=30)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.content, "html.parser")
    csrf_input = soup.find("input", {"name": "_token"})
    if not csrf_input or not csrf_input.get("value"):
        raise RuntimeError("Login failed — could not find CSRF token")

    payload = {
        "usu_login": username,
        "usu_password": password,
        "_token": csrf_input["value"],
    }
    login_resp = session.post(LOGIN_URL, data=payload, allow_redirects=True, timeout=30)
    login_resp.raise_for_status()
    if "/login" in login_resp.url:
        raise RuntimeError("Login failed — check credentials")

    logging.info("Login successful")
    session.get(COOKIE_REFRESH_URL, timeout=30)
    logging.info("Session cookie refreshed")
    return session


def enter_ficha_digital(session: requests.Session) -> None:
    resp = session.get(SISTEMAS_URL, timeout=30)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    csrf_input = soup.find("input", {"name": "_token"})
    if not csrf_input or not csrf_input.get("value"):
        raise RuntimeError("Could not find CSRF token on /sistemas for Ficha Digital redirect")

    payload = {
        "_token": csrf_input["value"],
        "link": "/registroclinico/buscar",
        "rol": "312",
    }
    redirect_resp = session.post(SISTEMA_REDIRECT_URL, data=payload, timeout=30)
    redirect_resp.raise_for_status()
    search_page = session.get(FICHA_BUSCAR_URL, timeout=30)
    search_page.raise_for_status()
    logging.info("Ficha Digital ready")


def _norm_text(value: object) -> str:
    text = "" if value is None else str(value)
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"\s+", " ", text.strip().upper())
    return text


def _norm_text_keep_accents(value: object) -> str:
    text = "" if value is None else str(value)
    return re.sub(r"\s+", " ", text.strip())


def _norm_rut(value: object) -> str:
    return _norm_text(value).replace(".", "").replace("-", "")


def _safe_str(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    text = str(value).strip()
    return "" if text.lower() == "nan" else text


def _join_nonempty(values: list[object], sep: str = " | ") -> str:
    parts = []
    for value in values:
        text = _safe_str(value)
        if text:
            parts.append(text)
    return sep.join(parts)


def _bool_label(flag: bool) -> str:
    return "SI" if flag else "NO"


def _hash_id(prefix: str, *parts: object) -> str:
    raw = "|".join(_safe_str(part) for part in parts)
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:12].upper()
    return f"{prefix}-{digest}"


def _parse_dt(value: object) -> datetime | None:
    text = _safe_str(value)
    if not text:
        return None
    for fmt in (
        "%d/%m/%Y %H:%M:%S",
        "%d/%m/%Y %H:%M",
        "%d-%m-%Y %H:%M:%S",
        "%d-%m-%Y %H:%M",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
        "%d/%m/%Y",
        "%d-%m-%Y",
    ):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    parsed = pd.to_datetime(text, dayfirst=True, errors="coerce")
    if pd.isna(parsed):
        return None
    return parsed.to_pydatetime()


def _parse_date_only(value: object) -> date | None:
    dt = _parse_dt(value)
    return dt.date() if dt else None


def _iso_date(value: datetime | date | None) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    return value.strftime("%Y-%m-%d")


def _iso_time(value: datetime | None) -> str:
    if value is None:
        return ""
    return value.strftime("%H:%M")


def _iso_dt(value: datetime | None) -> str:
    if value is None:
        return ""
    return value.strftime("%Y-%m-%d %H:%M")


def _round_hours(delta_hours: float | None) -> float | None:
    if delta_hours is None:
        return None
    return round(delta_hours, 2)


def _round_days(delta_days: float | None) -> float | None:
    if delta_days is None:
        return None
    return round(delta_days, 3)


def _hours_between(start: datetime | None, end: datetime | None) -> float | None:
    if start is None or end is None:
        return None
    return (end - start).total_seconds() / 3600


def _days_between(start: datetime | None, end: datetime | None) -> float | None:
    hours = _hours_between(start, end)
    if hours is None:
        return None
    return hours / 24


def _minutes_between(start: datetime | None, end: datetime | None) -> float | None:
    if start is None or end is None:
        return None
    return round((end - start).total_seconds() / 60, 1)


def _parse_age_years(age_text: object) -> float | None:
    text = _safe_str(age_text)
    if not text:
        return None
    match = re.search(r"(\d+)", text)
    if match:
        return float(match.group(1))
    return None


def _compute_age_at_surgery(birth_date: date | None, surgery_dt: datetime | None, source_age_text: object) -> float | None:
    if birth_date and surgery_dt:
        return round((surgery_dt.date() - birth_date).days / 365.25, 2)
    return _parse_age_years(source_age_text)


def _month_chunks(start: date, end: date) -> list[tuple[date, date]]:
    chunks: list[tuple[date, date]] = []
    cur = start.replace(day=1)
    while cur <= end:
        next_month = (cur.replace(day=28) + timedelta(days=4)).replace(day=1)
        chunk_end = min(next_month - timedelta(days=1), end)
        chunk_start = start if cur.year == start.year and cur.month == start.month else cur
        chunks.append((chunk_start, chunk_end))
        cur = next_month
    return chunks


def _range_label(start: date, end: date) -> str:
    return f"{start.strftime('%d/%m/%Y')}–{end.strftime('%d/%m/%Y')}"


def _range_days(start: date, end: date) -> int:
    return (end - start).days + 1


def _split_range(start: date, end: date) -> tuple[tuple[date, date], tuple[date, date]]:
    span_days = _range_days(start, end)
    left_days = span_days // 2
    left_end = start + timedelta(days=left_days - 1)
    right_start = left_end + timedelta(days=1)
    return (start, left_end), (right_start, end)


def _clone_session(session: requests.Session) -> requests.Session:
    cloned = requests.Session()
    cloned.headers.update(session.headers)
    cloned.cookies.update(session.cookies.get_dict())
    return cloned


def _record_failed_range(start: date, end: date, exc: Exception) -> None:
    payload = []
    if FAILED_RANGES_JSON.exists():
        try:
            payload = json.loads(FAILED_RANGES_JSON.read_text(encoding="utf-8"))
        except Exception:
            payload = []
    payload.append(
        {
            "start": start.isoformat(),
            "end": end.isoformat(),
            "label": _range_label(start, end),
            "error": str(exc),
        }
    )
    FAILED_RANGES_JSON.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2),
        encoding="utf-8",
    )


def _download_chunk(session: requests.Session, start: date, end: date) -> pd.DataFrame:
    params = {
        "inicio": start.strftime("%d/%m/%Y"),
        "fin": end.strftime("%d/%m/%Y"),
        "rut": "",
    }
    label = _range_label(start, end)
    last_exc: Exception | None = None
    try:
        resp = session.get(PRODUCCION_XLS_URL, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
        resp.raise_for_status()
        content_type = resp.headers.get("Content-Type", "")
        if "excel" not in content_type and not resp.content.startswith(b"PK"):
            raise ValueError(f"Unexpected response for {label}: {content_type}")
        df = pd.read_excel(BytesIO(resp.content))
        logging.info("Source chunk %s downloaded: %d rows", label, len(df))
        print(f"Source chunk {label}: {len(df)} rows downloaded")
        return df
    except Exception as exc:
        last_exc = exc
        logging.warning("Source chunk %s failed: %s", label, exc)

    assert last_exc is not None
    if _range_days(start, end) > MIN_SPLIT_RANGE_DAYS:
        (left_start, left_end), (right_start, right_end) = _split_range(start, end)
        _announce(
            f"Source chunk {label} was slow; splitting into "
            f"{_range_label(left_start, left_end)} and {_range_label(right_start, right_end)}"
        )
        left_df = _download_chunk(session, left_start, left_end)
        right_df = _download_chunk(session, right_start, right_end)
        return pd.concat([left_df, right_df], ignore_index=True)

    logging.error("Skipping irrecoverable source chunk %s: %s", label, last_exc)
    _record_failed_range(start, end, last_exc)
    return pd.DataFrame()


def _prepare_source_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    work = df.copy()
    work.columns = [str(col).strip() for col in work.columns]
    if "EQUIPO QUIRURGICO" not in work.columns:
        work["EQUIPO QUIRURGICO"] = ""
    for col in ROLE_COLUMNS:
        if col not in work.columns:
            work[col] = ""
    return work


def _filter_neurocirugia(df: pd.DataFrame) -> pd.DataFrame:
    work = _prepare_source_dataframe(df)
    mask = work["EQUIPO QUIRURGICO"].fillna("").map(_norm_text).str.contains(TEAM_NAME, na=False)
    return work.loc[mask].copy()


def _dedupe_source(df: pd.DataFrame) -> pd.DataFrame:
    work = _prepare_source_dataframe(df)
    available = [key for key in SOURCE_KEYS if key in work.columns]
    if not available:
        return work.drop_duplicates().reset_index(drop=True)
    return work.drop_duplicates(subset=available).reset_index(drop=True)


def _source_is_complete(df: pd.DataFrame) -> bool:
    if df.empty or "MES" not in df.columns:
        return False
    months = sorted({str(value) for value in df["MES"].dropna().astype(str)})
    expected = [
        f"2025-{month:02d}"
        for month in range(1, 13)
    ]
    return months == expected


def _download_neuro_source(session: requests.Session) -> pd.DataFrame:
    _announce("No source CSV completo detectado; descargando cirugias neuro 2025 desde printXlspabellon...")
    chunks = _month_chunks(START_DATE, END_DATE)
    frames: list[pd.DataFrame] = []
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_SOURCE_CHUNKS) as executor:
        futures = {
            executor.submit(_download_chunk, _clone_session(session), chunk_start, chunk_end): (chunk_start, chunk_end)
            for chunk_start, chunk_end in chunks
        }
        for idx, future in enumerate(as_completed(futures), start=1):
            raw_df = future.result()
            if raw_df.empty:
                continue
            filtered = _filter_neurocirugia(raw_df)
            if not filtered.empty:
                frames.append(filtered)
            logging.info(
                "Downloaded source month %d/%d; neuro rows so far: %d",
                idx, len(chunks), sum(len(frame) for frame in frames),
            )
    if not frames:
        return pd.DataFrame()
    source_df = _dedupe_source(pd.concat(frames, ignore_index=True))
    if "FECHA Y HORA INICIO INTERVENCION" in source_df.columns:
        parsed = pd.to_datetime(source_df["FECHA Y HORA INICIO INTERVENCION"], dayfirst=True, errors="coerce")
        source_df.insert(0, "MES", parsed.dt.strftime("%Y-%m"))
    source_df.to_csv(SOURCE_NEURO_CSV, index=False)
    logging.info("Source CSV saved → %s", SOURCE_NEURO_CSV)
    return source_df


def load_neuro_source(session: requests.Session) -> pd.DataFrame:
    if not FORCE_SOURCE_DOWNLOAD and SOURCE_NEURO_CSV.exists():
        try:
            source_df = pd.read_csv(SOURCE_NEURO_CSV)
            source_df = _dedupe_source(source_df)
            if _source_is_complete(source_df):
                logging.info("Using existing source CSV → %s (%d rows)", SOURCE_NEURO_CSV, len(source_df))
                return source_df
            logging.warning("Existing source CSV is incomplete; forcing fresh download.")
        except Exception as exc:
            logging.warning("Could not read source CSV (%s); forcing fresh download.", exc)
    return _download_neuro_source(session)


def _absolute_url(path_or_url: str) -> str:
    if path_or_url.startswith("http://") or path_or_url.startswith("https://"):
        return path_or_url
    if path_or_url.startswith("/"):
        return f"{BASE_URL}{path_or_url}"
    return f"{BASE_URL}/{path_or_url}"


def _fetch_soup(session: requests.Session, path_or_url: str) -> BeautifulSoup:
    resp = session.get(_absolute_url(path_or_url), timeout=30)
    resp.raise_for_status()
    return BeautifulSoup(resp.text, "html.parser")


def _fetch_json(session: requests.Session, path_or_url: str, params: dict[str, object] | None = None) -> Any:
    resp = session.get(_absolute_url(path_or_url), params=params, timeout=30)
    resp.raise_for_status()
    text = resp.text.strip()
    if not text:
        return {}
    return resp.json()


def _extract_form_values(soup: BeautifulSoup) -> dict[str, str]:
    values: dict[str, str] = {}
    for tag in soup.find_all(["input", "textarea", "select"]):
        key = tag.get("name") or tag.get("id")
        if not key:
            continue
        if tag.name == "textarea":
            value = tag.get_text(" ", strip=True)
        elif tag.name == "select":
            selected = tag.find("option", selected=True)
            value = selected.get_text(" ", strip=True) if selected else ""
        else:
            value = tag.get("value") or ""
        values.setdefault(key, _safe_str(value))
    return values


def _extract_tables(soup: BeautifulSoup) -> list[dict[str, Any]]:
    tables: list[dict[str, Any]] = []
    for table in soup.find_all("table"):
        headers = [_norm_text_keep_accents(th.get_text(" ", strip=True)) for th in table.find_all("th")]
        rows = []
        for tr in table.find_all("tr"):
            tds = tr.find_all("td")
            if not tds:
                continue
            cells = [_norm_text_keep_accents(td.get_text(" ", strip=True)) for td in tds]
            links = [a.get("href") for a in tr.find_all("a") if a.get("href")]
            input_values = [inp.get("value") for inp in tr.find_all("input") if inp.get("value")]
            rows.append(
                {
                    "cells": cells,
                    "links": links,
                    "input_values": input_values,
                    "html": str(tr),
                }
            )
        tables.append({"headers": headers, "rows": rows})
    return tables


def _find_table(tables: list[dict[str, Any]], headers: list[str]) -> dict[str, Any] | None:
    expected = [_norm_text_keep_accents(header) for header in headers]
    for table in tables:
        if table["headers"] == expected:
            return table
    return None


def _parse_service_stays(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    table = _find_table(tables, ["SERVICIO", "FECHA ENTRADA", "ESTADA", "FECHA SALIDA"])
    if not table:
        return []
    stays = []
    for row in table["rows"]:
        cells = row["cells"]
        if len(cells) < 4:
            continue
        entry_dt = _parse_dt(cells[1])
        exit_dt = _parse_dt(cells[3])
        stays.append(
            {
                "servicio": cells[0],
                "fecha_entrada_texto": cells[1],
                "fecha_salida_texto": cells[3],
                "entry_dt": entry_dt,
                "exit_dt": exit_dt,
                "estada_texto": cells[2],
            }
        )
    stays.sort(key=lambda item: item["entry_dt"] or datetime.max)
    return stays


def _parse_history_accounts(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    table = _find_table(
        tables,
        ["Cuenta corriente", "Tipo atencion", "Fecha Ingreso/Egreso", "Servicio Ingreso", "Servicio Egreso", "Acción"],
    )
    if not table:
        return []
    accounts = []
    for row in table["rows"]:
        cells = row["cells"]
        if len(cells) < 5:
            continue
        fecha_ingreso = ""
        fecha_egreso = ""
        if "/" in cells[2]:
            ingreso, egreso = cells[2].split("/", 1)
            fecha_ingreso = ingreso.strip()
            fecha_egreso = egreso.strip()
        accounts.append(
            {
                "cuenta_corriente": cells[0],
                "tipo_atencion": cells[1],
                "fecha_ingreso_texto": fecha_ingreso,
                "fecha_egreso_texto": fecha_egreso,
                "servicio_ingreso": cells[3],
                "servicio_egreso": cells[4],
            }
        )
    return accounts


def _parse_history_evolutions(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    table = _find_table(
        tables,
        ["Fecha", "Nombre del profesional", "Tipo de documento", "Servicio", "PDF", "Hora documento"],
    )
    if not table:
        return []
    rows = []
    for row in table["rows"]:
        cells = row["cells"]
        if len(cells) < 6:
            continue
        dt = _parse_dt(f"{cells[0]} {cells[5]}")
        rows.append(
            {
                "fecha_texto": cells[0],
                "profesional": cells[1],
                "tipo_documento": cells[2],
                "servicio": cells[3],
                "hora_texto": cells[5],
                "documento_dt": dt,
                "pdf_url": row["links"][0] if row["links"] else "",
            }
        )
    rows.sort(key=lambda item: item["documento_dt"] or datetime.max)
    return rows


def _parse_epicrisis_protocol_table(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    table = _find_table(
        tables,
        ["PDF", "#", "Numero de UAD", "Fecha", "Intervencion", "Diagnóstico", "Tipo Cirugia", "Cirujano", "Segundo Cirujano"],
    )
    if not table:
        return []
    rows = []
    for row in table["rows"]:
        cells = row["cells"]
        if len(cells) < 9:
            continue
        rows.append(
            {
                "uad": cells[2],
                "fecha_texto": cells[3],
                "fecha_dt": _parse_dt(cells[3]),
                "intervencion": cells[4],
                "diagnostico": cells[5],
                "tipo_cirugia": cells[6],
                "cirujano": cells[7],
                "segundo_cirujano": cells[8],
                "pdf_url": row["links"][0] if row["links"] else "",
            }
        )
    rows.sort(key=lambda item: item["fecha_dt"] or datetime.max)
    return rows


def _parse_historico_protocol_table(tables: list[dict[str, Any]]) -> list[dict[str, Any]]:
    table = _find_table(tables, ["Fecha", "Intervención", "PDF"])
    if not table:
        return []
    rows = []
    for row in table["rows"]:
        cells = row["cells"]
        if len(cells) < 2:
            continue
        rows.append(
            {
                "fecha_texto": cells[0],
                "fecha_dt": _parse_dt(cells[0]),
                "intervencion": cells[1],
                "pdf_url": row["links"][0] if row["links"] else "",
            }
        )
    rows.sort(key=lambda item: item["fecha_dt"] or datetime.max)
    return rows


def _parse_diagnosis_table_rows(tables: list[dict[str, Any]]) -> list[dict[str, str]]:
    table = _find_table(tables, ["Diagnóstico", "Fecha", "Estado", "Eliminar"])
    if not table:
        return []
    rows = []
    for row in table["rows"]:
        cells = row["cells"]
        if len(cells) < 3:
            continue
        rows.append(
            {
                "diagnostico": cells[0],
                "fecha_texto": cells[1],
                "estado": cells[2],
            }
        )
    return rows


def _search_cuentas(session: requests.Session, cuenta_corriente: str = "", rut: str = "") -> list[dict[str, Any]]:
    params = {
        "cuentaCorriente": cuenta_corriente,
        "rut": rut,
    }
    resp = session.get(TRAE_CUENTAS_URL, params=params, timeout=30)
    resp.raise_for_status()
    text = resp.text.strip()
    if not text:
        return []
    payload = resp.json()
    return list(payload.get("cct", []))


def _choose_best_cct_entry(entries: list[dict[str, Any]], cta: str, rut: str) -> dict[str, Any] | None:
    if not entries:
        return None
    cta_norm = _safe_str(cta)
    rut_norm = _norm_rut(rut)

    def score(entry: dict[str, Any]) -> tuple[int, int]:
        obj_cct = entry.get("obj_cct") or {}
        tat = _norm_text(obj_cct.get("tat_denominacion") or obj_cct.get("cct_tat_id") or "")
        entry_cta = _safe_str(obj_cct.get("cct_cuenta_corriente"))
        entry_rut = _norm_rut(entry.get("pcp_rut"))
        exact_cta = 1 if entry_cta == cta_norm and cta_norm else 0
        exact_rut = 1 if entry_rut == rut_norm and rut_norm else 0
        is_hosp = 1 if "HOSPITALIZADO" in tat else 0
        return (exact_cta * 10 + exact_rut * 3 + is_hosp, int(entry.get("cct_id") or 0))

    return max(entries, key=score)


def _fetch_patologias(session: requests.Session, cct_id: str) -> list[dict[str, Any]]:
    try:
        payload = _fetch_json(session, LISTAR_PATOLOGIAS_URL, params={"cct_id": cct_id})
    except Exception:
        return []
    if isinstance(payload, list):
        return payload
    return []


def _fetch_procedimientos(session: requests.Session, cct_id: str) -> list[dict[str, Any]]:
    try:
        payload = _fetch_json(session, LISTAR_PROCEDIMIENTOS_URL, params={"cct_id": cct_id})
    except Exception:
        return []
    if isinstance(payload, list):
        return payload
    return []


def _extract_protocol_text_from_pdf(pdf_text: str) -> str:
    if not pdf_text:
        return ""
    match = re.search(r"PROTOCOLO QX.*?\n(.*?)RESPONSABLE DEL PROTOCOLO", pdf_text, flags=re.S | re.I)
    if match:
        return re.sub(r"\s+", " ", match.group(1)).strip()
    return ""


def _extract_pdf_field(pdf_text: str, pattern: str) -> str:
    if not pdf_text:
        return ""
    match = re.search(pattern, pdf_text, flags=re.S | re.I)
    if not match:
        return ""
    return re.sub(r"\s+", " ", match.group(1)).strip()


def _extract_complications_text(pdf_text: str) -> str:
    if not pdf_text:
        return ""
    for line in pdf_text.splitlines():
        upper = _norm_text(line)
        if "SIN INCIDENTES" in upper or "SIN COMPLICACIONES" in upper:
            return _norm_text_keep_accents(line)
        if "COMPLIC" in upper or "INCIDENT" in upper:
            return _norm_text_keep_accents(line)
    return ""


def _download_protocol_pdf_text(
    session: requests.Session,
    pdf_url: str,
    pdf_cache: dict[str, dict[str, str]],
) -> dict[str, str]:
    if not pdf_url or not FETCH_PROTOCOL_PDF_TEXT or pdfplumber is None:
        return {
            "pdf_text": "",
            "protocol_text": "",
            "diagnostico_pdf": "",
            "condicion_egreso_pdf": "",
            "destino_postoperatorio_pdf": "",
            "complicaciones_pdf": "",
        }

    absolute = _absolute_url(pdf_url)
    if absolute in pdf_cache:
        return pdf_cache[absolute]

    try:
        resp = session.get(absolute, timeout=60)
        resp.raise_for_status()
        with pdfplumber.open(BytesIO(resp.content)) as pdf:
            pdf_text = "\n".join((page.extract_text() or "") for page in pdf.pages[:3])
        payload = {
            "pdf_text": pdf_text.strip(),
            "protocol_text": _extract_protocol_text_from_pdf(pdf_text),
            "diagnostico_pdf": _extract_pdf_field(pdf_text, r"CIE10:\s*(.*?)(?:\n|Página)"),
            "condicion_egreso_pdf": _extract_pdf_field(pdf_text, r"CONDICIÓN DE EGRESO\s+([A-ZÁÉÍÓÚÑ ]+)"),
            "destino_postoperatorio_pdf": _extract_pdf_field(pdf_text, r"REQUERIMIENTO CAMA\s+([A-Z0-9ÁÉÍÓÚÑ /-]+)"),
            "complicaciones_pdf": _extract_complications_text(pdf_text),
        }
        pdf_cache[absolute] = payload
        return payload
    except Exception as exc:
        logging.warning("Could not extract protocol PDF %s: %s", absolute, exc)
        payload = {
            "pdf_text": "",
            "protocol_text": "",
            "diagnostico_pdf": "",
            "condicion_egreso_pdf": "",
            "destino_postoperatorio_pdf": "",
            "complicaciones_pdf": "",
        }
        pdf_cache[absolute] = payload
        return payload


def _choose_reference_start(row: pd.Series) -> tuple[datetime | None, str]:
    options = [
        ("FECHA Y HORA INICIO INTERVENCION", "hora_incision"),
        ("FECHA Y HORA INICIO ANESTESIA", "hora_inicio_anestesia"),
        ("FECHA Y HORA DE INGRESO PAB QX", "hora_ingreso_pabellon_qx"),
        ("FECHA Y HORA DE INGRESO PAB/RECEPCION", "hora_ingreso_pabellon_recepcion"),
        ("FECHA CREACION REGISTRO PABELLON", "fecha_creacion_registro_pabellon"),
    ]
    for column, label in options:
        if column not in row.index:
            continue
        parsed = _parse_dt(row.get(column))
        if parsed:
            return parsed, label
    return None, ""


def _parse_prestacion(text: object) -> tuple[str, str]:
    raw = _safe_str(text)
    if not raw:
        return "", ""
    match = re.match(r"^\s*([0-9.]+)\s*-\s*(.+?)\s*-\s*[0-9]+%.*$", raw)
    if match:
        return match.group(1).strip(), match.group(2).strip()
    if "-" in raw:
        code, rest = raw.split("-", 1)
        return code.strip(), rest.strip()
    return "", raw


def _normalize_name(value: object) -> str:
    return _norm_text(value)


def _make_problem(
    id_registro: str,
    rut_paciente: str,
    tipo_problema: str,
    campo_afectado: str,
    valor_original: object,
    descripcion_problema: str,
    accion_realizada: str,
    requiere_revision_manual: bool,
    url_o_referencia_ficha: str,
    extraction_timestamp: str,
) -> dict[str, object]:
    return {
        "id_registro": id_registro,
        "rut_paciente": rut_paciente,
        "tipo_problema": tipo_problema,
        "campo_afectado": campo_afectado,
        "valor_original": _safe_str(valor_original),
        "descripcion_problema": descripcion_problema,
        "accion_realizada": accion_realizada,
        "requiere_revision_manual": _bool_label(requiere_revision_manual),
        "url_o_referencia_ficha": url_o_referencia_ficha,
        "fecha_hora_extraccion": extraction_timestamp,
    }


def _resolve_ficha_context(
    session: requests.Session,
    cta: str,
    rut: str,
    extraction_timestamp: str,
) -> tuple[dict[str, Any], list[dict[str, object]]]:
    problems: list[dict[str, object]] = []
    entries: list[dict[str, Any]] = []
    try:
        if cta:
            entries = _search_cuentas(session, cuenta_corriente=cta)
        if not entries and rut:
            entries = _search_cuentas(session, rut=rut)
    except Exception as exc:
        problems.append(
            _make_problem(
                id_registro=f"CTA-{cta}",
                rut_paciente=rut,
                tipo_problema="ficha_busqueda_error",
                campo_afectado="cta_cte",
                valor_original=cta,
                descripcion_problema=f"Error al buscar la cuenta en Ficha Digital: {exc}",
                accion_realizada="Se deja hospitalizacion con campos de ficha vacios y se continua.",
                requiere_revision_manual=True,
                url_o_referencia_ficha=FICHA_BUSCAR_URL,
                extraction_timestamp=extraction_timestamp,
            )
        )
        return {}, problems

    entry = _choose_best_cct_entry(entries, cta, rut)
    if not entry:
        problems.append(
            _make_problem(
                id_registro=f"CTA-{cta}",
                rut_paciente=rut,
                tipo_problema="ficha_sin_resultados",
                campo_afectado="cta_cte",
                valor_original=cta or rut,
                descripcion_problema="No se encontro una cuenta correspondiente en Ficha Digital.",
                accion_realizada="Se mantiene la cirugia desde printXlspabellon con campos de hospitalizacion vacios.",
                requiere_revision_manual=True,
                url_o_referencia_ficha=FICHA_BUSCAR_URL,
                extraction_timestamp=extraction_timestamp,
            )
        )
        return {}, problems

    cct_id = _safe_str(entry.get("cct_id"))
    ficha_base_url = _absolute_url(f"/registroclinico/registro/{cct_id}/consultaHistorico") if cct_id else FICHA_BUSCAR_URL
    context: dict[str, Any] = {
        "entry": entry,
        "cct_id": cct_id,
        "ficha_base_url": ficha_base_url,
        "anamnesis_values": {},
        "epicrisis_values": {},
        "service_stays": [],
        "history_accounts": [],
        "history_evolutions": [],
        "epicrisis_protocols": [],
        "historico_protocols": [],
        "patologias": [],
        "procedimientos": [],
        "diagnosis_rows": [],
    }

    if not cct_id:
        return context, problems

    try:
        anamnesis_soup = _fetch_soup(session, f"/registroclinico/registro/{cct_id}/anamnesis")
        epicrisis_soup = _fetch_soup(session, f"/registroclinico/registro/{cct_id}/epicrisis")
        historico_soup = _fetch_soup(session, f"/registroclinico/registro/{cct_id}/consultaHistorico")
    except Exception as exc:
        problems.append(
            _make_problem(
                id_registro=f"CTA-{cta}",
                rut_paciente=rut,
                tipo_problema="ficha_carga_error",
                campo_afectado="cct_id",
                valor_original=cct_id,
                descripcion_problema=f"No se pudieron cargar las paginas de ficha: {exc}",
                accion_realizada="Se continua con datos del registro quirurgico y trazabilidad parcial.",
                requiere_revision_manual=True,
                url_o_referencia_ficha=ficha_base_url,
                extraction_timestamp=extraction_timestamp,
            )
        )
        return context, problems

    anamnesis_tables = _extract_tables(anamnesis_soup)
    epicrisis_tables = _extract_tables(epicrisis_soup)
    historico_tables = _extract_tables(historico_soup)

    context["anamnesis_values"] = _extract_form_values(anamnesis_soup)
    context["epicrisis_values"] = _extract_form_values(epicrisis_soup)
    context["service_stays"] = _parse_service_stays(epicrisis_tables) or _parse_service_stays(anamnesis_tables)
    context["history_accounts"] = _parse_history_accounts(historico_tables)
    context["history_evolutions"] = _parse_history_evolutions(historico_tables)
    context["epicrisis_protocols"] = _parse_epicrisis_protocol_table(epicrisis_tables)
    context["historico_protocols"] = _parse_historico_protocol_table(historico_tables)
    context["diagnosis_rows"] = _parse_diagnosis_table_rows(epicrisis_tables) or _parse_diagnosis_table_rows(anamnesis_tables)
    context["patologias"] = _fetch_patologias(session, cct_id)
    context["procedimientos"] = _fetch_procedimientos(session, cct_id)
    return context, problems


def _select_admission(context: dict[str, Any]) -> tuple[date | None, str, datetime | None, str]:
    values = context.get("anamnesis_values", {})
    fecha_texto = _safe_str(values.get("fecha_ingreso"))
    hora_texto = _safe_str(values.get("hora_ingreso"))
    if fecha_texto:
        if hora_texto:
            dt = _parse_dt(f"{fecha_texto} {hora_texto}")
            if dt:
                return dt.date(), dt.strftime("%H:%M"), dt, "anamnesis.fecha_ingreso/hora_ingreso"
        dt = _parse_dt(fecha_texto)
        if dt:
            return dt.date(), "", None, "anamnesis.fecha_ingreso"

    service_stays = context.get("service_stays") or []
    if service_stays and service_stays[0].get("entry_dt"):
        dt = service_stays[0]["entry_dt"]
        return dt.date(), dt.strftime("%H:%M"), dt, "epicrisis.tabla_servicios.fecha_entrada_inicial"

    entry = context.get("entry") or {}
    obj_cct = entry.get("obj_cct") or {}
    apertura = _parse_dt(obj_cct.get("fecha_apertura"))
    if apertura:
        return apertura.date(), apertura.strftime("%H:%M"), apertura, "traeCuentas.obj_cct.fecha_apertura"

    history_evolutions = context.get("history_evolutions") or []
    for row in history_evolutions:
        if _norm_text(row.get("tipo_documento")) == "INGRESO" and row.get("documento_dt"):
            dt = row["documento_dt"]
            return dt.date(), dt.strftime("%H:%M"), dt, "consultaHistorico.historial_evolucion.INGRESO"

    return None, "", None, ""


def _select_discharge(context: dict[str, Any]) -> tuple[date | None, str, datetime | None, str, str]:
    values = context.get("epicrisis_values", {})
    fecha_fallecimiento = _safe_str(values.get("fechaFallecimiento"))
    hora_fallecimiento = _safe_str(values.get("horaFallecimiento"))
    if fecha_fallecimiento:
        if hora_fallecimiento:
            dt = _parse_dt(f"{fecha_fallecimiento} {hora_fallecimiento}")
            if dt:
                return dt.date(), dt.strftime("%H:%M"), dt, "epicrisis.fechaFallecimiento/horaFallecimiento", "FALLECIDO"
        dt = _parse_dt(fecha_fallecimiento)
        if dt:
            return dt.date(), "", None, "epicrisis.fechaFallecimiento", "FALLECIDO"

    service_stays = context.get("service_stays") or []
    valid_exits = [stay for stay in service_stays if stay.get("exit_dt")]
    if valid_exits:
        last = max(valid_exits, key=lambda item: item["exit_dt"])
        dt = last["exit_dt"]
        state = _safe_str(values.get("destinoAlta")) or "ALTA_REGISTRADA"
        return dt.date(), dt.strftime("%H:%M"), dt, "epicrisis.tabla_servicios.fecha_salida_final", state

    fecha_alta = _safe_str(values.get("fechaAlta"))
    if fecha_alta:
        dt = _parse_dt(fecha_alta)
        if dt:
            state = _safe_str(values.get("destinoAlta")) or "ALTA_REGISTRADA"
            return dt.date(), "", None, "epicrisis.fechaAlta", state

    return None, "", None, "", _safe_str(values.get("destinoAlta"))


def _select_service_info(context: dict[str, Any]) -> tuple[str, str]:
    service_stays = context.get("service_stays") or []
    if service_stays:
        return _safe_str(service_stays[0].get("servicio")), _safe_str(service_stays[-1].get("servicio"))
    history_accounts = context.get("history_accounts") or []
    cta = _safe_str((context.get("entry") or {}).get("obj_cct", {}).get("cct_cuenta_corriente"))
    for account in history_accounts:
        if _safe_str(account.get("cuenta_corriente")) == cta:
            return _safe_str(account.get("servicio_ingreso")), _safe_str(account.get("servicio_egreso"))
    if history_accounts:
        return _safe_str(history_accounts[0].get("servicio_ingreso")), _safe_str(history_accounts[0].get("servicio_egreso"))
    return "", ""


def _select_diagnostico_egreso(context: dict[str, Any]) -> str:
    values = context.get("epicrisis_values", {})
    candidates = [
        values.get("diagnosticoManual"),
        values.get("txt_diagnostico"),
        values.get("hd_diag_mox"),
    ]
    for candidate in candidates:
        text = _safe_str(candidate)
        if text:
            return text

    diagnosis_rows = context.get("diagnosis_rows") or []
    if diagnosis_rows:
        return _join_nonempty([row.get("diagnostico") for row in diagnosis_rows])
    return ""


def _select_diagnostico_ingreso(context: dict[str, Any]) -> str:
    values = context.get("anamnesis_values", {})
    candidate = _safe_str(values.get("hd_diag_mox"))
    if candidate:
        return candidate

    patologias = context.get("patologias") or []
    if len(patologias) == 1:
        return _safe_str(patologias[0].get("rdi_diagnostico"))
    return ""


def _match_protocol_summaries(
    surgery_records: list[dict[str, Any]],
    epicrisis_protocols: list[dict[str, Any]],
    problems: list[dict[str, object]],
    extraction_timestamp: str,
) -> dict[int, dict[str, Any]]:
    if not epicrisis_protocols:
        return {}

    by_date: defaultdict[str, list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for idx, item in enumerate(epicrisis_protocols):
        fecha_key = _iso_date(item.get("fecha_dt")) if item.get("fecha_dt") else ""
        if fecha_key:
            by_date[fecha_key].append((idx, item))

    used: set[int] = set()
    mapping: dict[int, dict[str, Any]] = {}
    for pos, record in enumerate(surgery_records):
        fecha_key = _safe_str(record.get("fecha_cirugia"))
        candidates = [pair for pair in by_date.get(fecha_key, []) if pair[0] not in used]
        if not candidates:
            continue

        if len(candidates) == 1:
            chosen_idx, chosen = candidates[0]
        else:
            source_surgeon = _normalize_name(record.get("cirujano_principal_original"))
            source_second = _normalize_name(record.get("segundo_cirujano_original"))

            def _score(item: tuple[int, dict[str, Any]]) -> tuple[int, int]:
                idx, data = item
                score = 0
                if source_surgeon and _normalize_name(data.get("cirujano")) == source_surgeon:
                    score += 2
                if source_second and _normalize_name(data.get("segundo_cirujano")) == source_second:
                    score += 1
                return (score, -idx)

            chosen_idx, chosen = max(candidates, key=_score)
            if _score((chosen_idx, chosen))[0] == 0:
                problems.append(
                    _make_problem(
                        id_registro=_safe_str(record.get("id_registro")),
                        rut_paciente=_safe_str(record.get("rut_paciente")),
                        tipo_problema="protocolo_epicrisis_ambiguo",
                        campo_afectado="id_protocolo",
                        valor_original=fecha_key,
                        descripcion_problema="Mas de un protocolo candidato en epicrisis para la misma fecha; se asigno por orden de aparicion.",
                        accion_realizada="Se usa el primer protocolo disponible de esa fecha para mantener trazabilidad.",
                        requiere_revision_manual=True,
                        url_o_referencia_ficha=_safe_str(record.get("url_o_referencia_ficha")),
                        extraction_timestamp=extraction_timestamp,
                    )
                )

        mapping[pos] = chosen
        used.add(chosen_idx)
    return mapping


def _build_protocol_roster(
    cirujano: str,
    segundo: str,
    ayudantes: str,
) -> str:
    parts = []
    if cirujano:
        parts.append(f"CIRUJANO: {cirujano}")
    if segundo:
        parts.append(f"SEGUNDO CIRUJANO: {segundo}")
    if ayudantes:
        parts.append(f"AYUDANTES: {ayudantes}")
    return " | ".join(parts)


def _dedupe_sheet(df: pd.DataFrame, id_columns: list[str]) -> pd.DataFrame:
    available = [column for column in id_columns if column in df.columns]
    if not available:
        return df.drop_duplicates().reset_index(drop=True)
    return df.drop_duplicates(subset=available).reset_index(drop=True)


def _empty_df(sheet_name: str) -> pd.DataFrame:
    return pd.DataFrame(columns=SHEET_COLUMNS[sheet_name])


def _load_sheet_csv(sheet_name: str) -> pd.DataFrame:
    path = CSV_OUTPUTS[sheet_name]
    if not path.exists():
        return _empty_df(sheet_name)
    try:
        df = pd.read_csv(path)
    except pd.errors.EmptyDataError:
        return _empty_df(sheet_name)
    missing_columns = [column for column in SHEET_COLUMNS[sheet_name] if column not in df.columns]
    for column in missing_columns:
        df[column] = ""
    return df[SHEET_COLUMNS[sheet_name]]


def _load_resume_state() -> tuple[dict[str, pd.DataFrame], set[str]]:
    dataframes = {sheet_name: _load_sheet_csv(sheet_name) for sheet_name in SHEET_ORDER}
    if not PROGRESS_JSON.exists():
        return dataframes, set()
    try:
        payload = json.loads(PROGRESS_JSON.read_text(encoding="utf-8"))
        processed = {str(item) for item in payload.get("processed_hospitalization_keys", [])}
        return dataframes, processed
    except Exception:
        return dataframes, set()


def _save_outputs(dataframes: dict[str, pd.DataFrame], processed_hospitalization_keys: set[str]) -> None:
    for sheet_name in SHEET_ORDER:
        df = dataframes[sheet_name].copy()
        export_df = df.where(pd.notna(df), "")
        export_df.to_csv(CSV_OUTPUTS[sheet_name], index=False)

    with pd.ExcelWriter(FINAL_XLSX) as writer:
        for sheet_name in SHEET_ORDER:
            export_df = dataframes[sheet_name].copy().where(pd.notna(dataframes[sheet_name]), "")
            export_df.to_excel(writer, sheet_name=sheet_name, index=False)

    payload = {
        "processed_hospitalization_keys": sorted(processed_hospitalization_keys),
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "counts": {sheet_name: int(len(df)) for sheet_name, df in dataframes.items()},
        "output_prefix": OUTPUT_PREFIX,
    }
    PROGRESS_JSON.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2),
        encoding="utf-8",
    )
    logging.info("Partial outputs saved → %s", FINAL_XLSX)


def _infer_type_for_dictionary(column_name: str) -> str:
    if column_name.startswith("fecha_"):
        return "date"
    if column_name.startswith("hora_"):
        return "time"
    if column_name.startswith("datetime_") or column_name.endswith("_dt"):
        return "datetime"
    if any(token in column_name for token in ["duracion_", "tiempo_", "edad_", "numero_"]):
        return "numeric"
    if column_name.startswith("es_") or column_name.startswith("hubo_") or column_name.startswith("tuvo_") or column_name.startswith("requiere_"):
        return "boolean_text"
    return "text"


def _infer_source_for_dictionary(sheet_name: str, column_name: str) -> str:
    if sheet_name == "diccionario_variables":
        return "script"
    if column_name in {
        "fecha_ingreso_hospitalario",
        "hora_ingreso_hospitalario",
        "datetime_ingreso_hospitalario",
        "fuente_ingreso_hospitalario",
        "fecha_alta_hospitalaria",
        "hora_alta_hospitalaria",
        "datetime_alta_hospitalaria",
        "fuente_alta_hospitalaria",
        "estado_egreso",
        "servicio_ingreso",
        "unidad_ingreso",
        "servicio_egreso",
        "unidad_egreso",
        "diagnostico_egreso_original",
    }:
        return "registroclinico/anamnesis/epicrisis/consultaHistorico"
    if "protocolo" in column_name or "fallecido" in column_name:
        return "printXlspabellon + PDF protocolo operatorio"
    return "printXlspabellon"


def _build_dictionary_sheet() -> pd.DataFrame:
    rows: list[dict[str, str]] = []
    for sheet_name in SHEET_ORDER:
        for column_name in SHEET_COLUMNS[sheet_name]:
            pretty = column_name.replace("_", " ")
            rows.append(
                {
                    "nombre_hoja": sheet_name,
                    "nombre_variable": column_name,
                    "descripcion": pretty,
                    "tipo_dato": _infer_type_for_dictionary(column_name),
                    "fuente_preferente": _infer_source_for_dictionary(sheet_name, column_name),
                    "regla_de_extraccion": "Extraccion directa del modulo fuente cuando existe; si no, queda vacio y se registra en problemas_datos_raw.",
                    "regla_de_calculo_si_aplica": (
                        "Variable derivada calculada desde fechas/horas fuente."
                        if any(token in column_name for token in ["duracion_", "tiempo_", "numero_cirugia_en_hospitalizacion", "edad_al_momento_cirugia"])
                        else ""
                    ),
                    "valores_posibles_si_aplica": (
                        "SI / NO"
                        if column_name.startswith(("es_", "hubo_", "tuvo_", "requiere_"))
                        else ""
                    ),
                    "observaciones": "Texto original se conserva sin normalizar cuando la columna termina en _original.",
                }
            )
    return pd.DataFrame(rows, columns=DICCIONARIO_COLUMNS)


def _validate_unique_ids(dataframes: dict[str, pd.DataFrame]) -> None:
    rules = {
        "cirugias_2025_raw": ["id_registro"],
        "hospitalizaciones_2025_raw": ["id_hospitalizacion"],
        "reintervenciones_raw": ["id_hospitalizacion", "numero_reintervencion", "datetime_reintervencion"],
        "protocolos_operatorios_raw": ["id_protocolo"],
        "fallecimientos_pabellon_raw": ["id_registro", "fecha_cirugia"],
    }
    for sheet_name, columns in rules.items():
        df = dataframes[sheet_name]
        before = len(df)
        dataframes[sheet_name] = _dedupe_sheet(df, columns)
        after = len(dataframes[sheet_name])
        if after != before:
            logging.warning("Removed %d duplicate rows from %s during validation.", before - after, sheet_name)


def _build_hospitalization_row(
    id_hospitalizacion: str,
    rut_paciente: str,
    nombre_paciente: str,
    diagnostico_ingreso_original: str,
    diagnostico_egreso_original: str,
    service_ingreso: str,
    service_egreso: str,
    admission_date: date | None,
    admission_time: str,
    admission_dt: datetime | None,
    admission_source: str,
    discharge_date: date | None,
    discharge_time: str,
    discharge_dt: datetime | None,
    discharge_source: str,
    estado_egreso: str,
    surgery_rows: list[dict[str, Any]],
    extraction_timestamp: str,
    observations: list[str],
) -> dict[str, object]:
    first = surgery_rows[0]
    first_surgery_dt = _parse_dt(first.get("datetime_referencia_inicio_cirugia"))
    fechas = _join_nonempty([row.get("datetime_referencia_inicio_cirugia") for row in surgery_rows], sep=" || ")
    procedimientos = _join_nonempty([row.get("procedimiento_texto_original") for row in surgery_rows], sep=" || ")
    cirujanos = _join_nonempty([row.get("cirujano_principal_original") for row in surgery_rows], sep=" || ")

    return {
        "id_hospitalizacion": id_hospitalizacion,
        "rut_paciente": rut_paciente,
        "nombre_paciente": nombre_paciente,
        "fecha_ingreso_hospitalario": _iso_date(admission_date),
        "hora_ingreso_hospitalario": admission_time,
        "datetime_ingreso_hospitalario": _iso_dt(admission_dt),
        "fuente_ingreso_hospitalario": admission_source,
        "fecha_alta_hospitalaria": _iso_date(discharge_date),
        "hora_alta_hospitalaria": discharge_time,
        "datetime_alta_hospitalaria": _iso_dt(discharge_dt),
        "fuente_alta_hospitalaria": discharge_source,
        "estado_egreso": estado_egreso,
        "servicio_ingreso": service_ingreso,
        "unidad_ingreso": "",
        "servicio_egreso": service_egreso,
        "unidad_egreso": "",
        "diagnostico_ingreso_original": diagnostico_ingreso_original,
        "diagnostico_egreso_original": diagnostico_egreso_original,
        "fecha_primera_cirugia_neuroqx": _safe_str(first.get("fecha_cirugia")),
        "datetime_primera_cirugia_neuroqx": _safe_str(first.get("datetime_referencia_inicio_cirugia")),
        "cirujano_principal_primera_cirugia": _safe_str(first.get("cirujano_principal_original")),
        "diagnostico_quirurgico_primera_cirugia": _safe_str(first.get("diagnostico_quirurgico_original")),
        "procedimiento_primera_cirugia": _safe_str(first.get("procedimiento_texto_original")),
        "tiempo_ingreso_a_primera_cirugia_horas": first.get("duracion_ingreso_a_cirugia_horas"),
        "tiempo_ingreso_a_primera_cirugia_dias": first.get("duracion_ingreso_a_cirugia_dias"),
        "tiempo_primera_cirugia_a_alta_horas": _round_hours(_hours_between(first_surgery_dt, discharge_dt)),
        "tiempo_primera_cirugia_a_alta_dias": _round_days(_days_between(first_surgery_dt, discharge_dt)),
        "tiempo_total_hospitalizacion_horas": _round_hours(_hours_between(admission_dt, discharge_dt)),
        "tiempo_total_hospitalizacion_dias": _round_days(_days_between(admission_dt, discharge_dt)),
        "numero_total_cirugias_neuroqx": len(surgery_rows),
        "tuvo_mas_de_una_cirugia_neuroqx": _bool_label(len(surgery_rows) > 1),
        "fechas_cirugias_neuroqx": fechas,
        "procedimientos_cirugias_neuroqx": procedimientos,
        "cirujanos_principales_cirugias_neuroqx": cirujanos,
        "observaciones_extraccion": _join_nonempty(observations, sep="; "),
        "fecha_hora_extraccion": extraction_timestamp,
    }


def _process_hospitalization(
    session: requests.Session,
    cta: str,
    surg_group: pd.DataFrame,
    pdf_cache: dict[str, dict[str, str]],
) -> dict[str, list[dict[str, object]]]:
    extraction_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M")
    first_row = surg_group.iloc[0]
    rut = _safe_str(first_row.get("RUN PACIENTE / DNI PASAPORTE"))
    nombre = _safe_str(first_row.get("NOMBRE PACIENTE"))
    logging.info("Reviewing hospitalization CTA %s | %s | %s surgeries", cta, nombre or rut, len(surg_group))

    context, problems = _resolve_ficha_context(session, cta, rut, extraction_timestamp)
    entry = context.get("entry") or {}
    cct_id = _safe_str(context.get("cct_id"))
    id_hospitalizacion = f"CCT-{cct_id}" if cct_id else f"CTA-{cta}"
    ficha_url = _safe_str(context.get("ficha_base_url")) or FICHA_BUSCAR_URL

    admission_date, admission_time, admission_dt, admission_source = _select_admission(context)
    discharge_date, discharge_time, discharge_dt, discharge_source, estado_egreso = _select_discharge(context)
    service_ingreso, service_egreso = _select_service_info(context)
    diagnostico_egreso_original = _select_diagnostico_egreso(context)
    diagnostico_ingreso_original = _select_diagnostico_ingreso(context)

    observations_global: list[str] = []
    if admission_source:
        observations_global.append(f"Ingreso desde {admission_source}")
    if discharge_source:
        observations_global.append(f"Alta desde {discharge_source}")
    if not diagnostico_ingreso_original:
        problems.append(
            _make_problem(
                id_registro=id_hospitalizacion,
                rut_paciente=rut,
                tipo_problema="dato_faltante",
                campo_afectado="diagnostico_ingreso_original",
                valor_original="",
                descripcion_problema="No se encontro un diagnostico de ingreso estructurado y confiable en la ficha.",
                accion_realizada="Se deja vacio para no inferir manualmente.",
                requiere_revision_manual=False,
                url_o_referencia_ficha=ficha_url,
                extraction_timestamp=extraction_timestamp,
            )
        )
    if not discharge_dt and discharge_date:
        problems.append(
            _make_problem(
                id_registro=id_hospitalizacion,
                rut_paciente=rut,
                tipo_problema="hora_faltante",
                campo_afectado="hora_alta_hospitalaria",
                valor_original=discharge_date,
                descripcion_problema="La ficha mostro fecha de alta sin hora explicita.",
                accion_realizada="Se conserva la fecha y se deja datetime_alta_hospitalaria vacio.",
                requiere_revision_manual=False,
                url_o_referencia_ficha=ficha_url,
                extraction_timestamp=extraction_timestamp,
            )
        )
    if admission_date and not admission_dt and admission_time == "":
        problems.append(
            _make_problem(
                id_registro=id_hospitalizacion,
                rut_paciente=rut,
                tipo_problema="hora_faltante",
                campo_afectado="hora_ingreso_hospitalario",
                valor_original=admission_date,
                descripcion_problema="La ficha mostro fecha de ingreso sin hora explicita.",
                accion_realizada="Se conserva la fecha y se deja datetime_ingreso_hospitalario vacio.",
                requiere_revision_manual=False,
                url_o_referencia_ficha=ficha_url,
                extraction_timestamp=extraction_timestamp,
            )
        )

    surgery_records: list[dict[str, Any]] = []
    sorted_group = surg_group.copy()
    sorted_group["_sort_dt"] = sorted_group["FECHA Y HORA INICIO INTERVENCION"].map(_parse_dt)
    sorted_group = sorted_group.sort_values(by="_sort_dt", kind="stable")

    birth_date = _parse_date_only(first_row.get("FECHA NACIMIENTO"))
    epicrisis_protocols = context.get("epicrisis_protocols") or []

    for _, row in sorted_group.iterrows():
        reference_dt, reference_field = _choose_reference_start(row)
        fecha_cirugia = reference_dt.date() if reference_dt else _parse_date_only(row.get("FECHA CREACION REGISTRO PABELLON"))
        hora_ingreso_pab = _parse_dt(row.get("FECHA Y HORA DE INGRESO PAB QX")) or _parse_dt(row.get("FECHA Y HORA DE INGRESO PAB/RECEPCION"))
        hora_inicio_anestesia = _parse_dt(row.get("FECHA Y HORA INICIO ANESTESIA"))
        hora_incision = _parse_dt(row.get("FECHA Y HORA INICIO INTERVENCION"))
        hora_termino = _parse_dt(row.get("FECHA Y HORA TERMINO INTERVENCION"))
        hora_salida = _parse_dt(row.get("FECHA Y HORA SALIDA PABELLON"))
        hora_recepcion = _parse_dt(row.get("FECHA Y HORA DE INGRESO PAB/RECEPCION"))

        prestacion_codigo, prestacion_nombre = _parse_prestacion(row.get("PRESTACION - PORCENTAJE"))
        cirujano = _safe_str(row.get("CIRUJANO"))
        segundo = _safe_str(row.get("AYUDANTE CIRUJANO 1"))
        ayudantes = _join_nonempty(
            [
                row.get("AYUDANTE CIRUJANO 2"),
                row.get("AYUDANTE CIRUJANO 3"),
                row.get("AYUDANTE CIRUJANO 4"),
            ]
        )
        diagnostico_quirurgico = _join_nonempty(
            [
                row.get("DIAGNOSTICO PROTOCOLO MANUAL"),
                row.get("DIAGNOSTICO PROTOCOLO CIE10"),
                row.get("DIAGNOSTICO MANUAL PRE OPERATORIO"),
            ],
            sep=" || ",
        )
        id_registro = _hash_id(
            "NEUROQX",
            cta,
            rut,
            _safe_str(row.get("FECHA Y HORA INICIO INTERVENCION")),
            _safe_str(row.get("INTERVENCION PROPUESTA")),
            _safe_str(row.get("PROTOCOLO QX")),
        )

        observations = list(observations_global)
        if reference_field:
            observations.append(f"Inicio cirugia desde {reference_field}")
        if not diagnostico_quirurgico:
            problems.append(
                _make_problem(
                    id_registro=id_registro,
                    rut_paciente=rut,
                    tipo_problema="dato_faltante",
                    campo_afectado="diagnostico_quirurgico_original",
                    valor_original="",
                    descripcion_problema="No se encontro diagnostico quirurgico en el registro operatorio exportado.",
                    accion_realizada="Se deja vacio.",
                    requiere_revision_manual=False,
                    url_o_referencia_ficha=ficha_url,
                    extraction_timestamp=extraction_timestamp,
                )
            )

        surgery_records.append(
            {
                "id_registro": id_registro,
                "id_hospitalizacion": id_hospitalizacion,
                "rut_paciente": rut,
                "nombre_paciente": nombre,
                "fecha_nacimiento": _iso_date(birth_date),
                "edad_al_momento_cirugia": _compute_age_at_surgery(birth_date, reference_dt, row.get("EDAD")),
                "sexo": _safe_str(row.get("SEXO")),
                "fecha_ingreso_hospitalario": _iso_date(admission_date),
                "hora_ingreso_hospitalario": admission_time,
                "datetime_ingreso_hospitalario": _iso_dt(admission_dt),
                "fuente_ingreso_hospitalario": admission_source,
                "fecha_alta_hospitalaria": _iso_date(discharge_date),
                "hora_alta_hospitalaria": discharge_time,
                "datetime_alta_hospitalaria": _iso_dt(discharge_dt),
                "fuente_alta_hospitalaria": discharge_source,
                "estado_egreso": estado_egreso,
                "fecha_cirugia": _iso_date(fecha_cirugia),
                "hora_ingreso_pabellon": _iso_time(hora_ingreso_pab),
                "hora_inicio_anestesia": _iso_time(hora_inicio_anestesia),
                "hora_incision": _iso_time(hora_incision),
                "hora_termino_cirugia": _iso_time(hora_termino),
                "hora_salida_pabellon": _iso_time(hora_salida),
                "datetime_referencia_inicio_cirugia": _iso_dt(reference_dt),
                "campo_usado_como_inicio_cirugia": reference_field,
                "duracion_ingreso_a_cirugia_horas": _round_hours(_hours_between(admission_dt, reference_dt)),
                "duracion_ingreso_a_cirugia_dias": _round_days(_days_between(admission_dt, reference_dt)),
                "duracion_cirugia_minutos": _minutes_between(hora_incision or reference_dt, hora_termino),
                "duracion_pabellon_minutos": _minutes_between(hora_recepcion or hora_ingreso_pab, hora_salida),
                "tipo_cirugia_urgencia_electiva_original": _safe_str(row.get("TIPO INTERVENCION")),
                "prestacion_codigo": prestacion_codigo,
                "prestacion_nombre": prestacion_nombre or _safe_str(row.get("PRESTACION MANUAL")),
                "procedimiento_texto_original": _safe_str(row.get("INTERVENCION PROPUESTA")),
                "diagnostico_ingreso_original": diagnostico_ingreso_original,
                "diagnostico_quirurgico_original": diagnostico_quirurgico,
                "diagnostico_egreso_original": diagnostico_egreso_original,
                "cirujano_principal_original": cirujano,
                "cirujano_principal_normalizado": _normalize_name(cirujano),
                "segundo_cirujano_original": segundo,
                "ayudantes_original": ayudantes,
                "anestesista_original": _safe_str(row.get("ANESTESISTA")),
                "pabellon": _safe_str(row.get("PABELLON")),
                "unidad_origen": "",
                "servicio_origen": service_ingreso,
                "unidad_destino_postoperatorio": _safe_str(row.get("REQUERIMIENTO CAMA")),
                "numero_cirugia_en_hospitalizacion": None,
                "es_primera_cirugia_de_hospitalizacion": "",
                "hubo_intervenciones_posteriores_en_misma_hospitalizacion": "",
                "numero_total_cirugias_neuroqx_en_hospitalizacion": None,
                "observaciones_extraccion": _join_nonempty(observations, sep="; "),
                "url_o_referencia_ficha": ficha_url,
                "fecha_hora_extraccion": extraction_timestamp,
                "_protocol_text_source": _safe_str(row.get("PROTOCOLO QX")),
                "_reoperacion_original": _safe_str(row.get("REOPERACION")),
                "_pdf_url": "",
                "_protocol_pdf_uad": "",
                "_protocol_pdf_diagnostico": "",
                "_protocol_pdf_type": "",
                "_protocol_pdf_second": "",
                "_protocol_pdf_cirujano": "",
                "_protocol_pdf_payload": {},
            }
        )

    protocol_matches = _match_protocol_summaries(surgery_records, epicrisis_protocols, problems, extraction_timestamp)
    if epicrisis_protocols and len(protocol_matches) != len(surgery_records):
        problems.append(
            _make_problem(
                id_registro=id_hospitalizacion,
                rut_paciente=rut,
                tipo_problema="protocolo_no_mapeado",
                campo_afectado="id_protocolo",
                valor_original=len(protocol_matches),
                descripcion_problema="No todas las cirugias pudieron mapearse de forma directa a la tabla de protocolos de epicrisis.",
                accion_realizada="Se conserva referencia a la ficha y se usa PROTOCOLO QX del export cuando falta PDF.",
                requiere_revision_manual=True,
                url_o_referencia_ficha=ficha_url,
                extraction_timestamp=extraction_timestamp,
            )
        )

    for idx, record in enumerate(surgery_records):
        matched = protocol_matches.get(idx) or {}
        pdf_url = _safe_str(matched.get("pdf_url"))
        pdf_payload = _download_protocol_pdf_text(session, pdf_url, pdf_cache) if pdf_url else {
            "pdf_text": "",
            "protocol_text": "",
            "diagnostico_pdf": "",
            "condicion_egreso_pdf": "",
            "destino_postoperatorio_pdf": "",
            "complicaciones_pdf": "",
        }
        if matched.get("tipo_cirugia") and not record["tipo_cirugia_urgencia_electiva_original"]:
            record["tipo_cirugia_urgencia_electiva_original"] = _safe_str(matched.get("tipo_cirugia"))
        if matched.get("cirujano") and not record["cirujano_principal_original"]:
            record["cirujano_principal_original"] = _safe_str(matched.get("cirujano"))
            record["cirujano_principal_normalizado"] = _normalize_name(record["cirujano_principal_original"])
        if matched.get("segundo_cirujano") and not record["segundo_cirujano_original"]:
            record["segundo_cirujano_original"] = _safe_str(matched.get("segundo_cirujano"))
        if not record["diagnostico_quirurgico_original"] and pdf_payload.get("diagnostico_pdf"):
            record["diagnostico_quirurgico_original"] = pdf_payload["diagnostico_pdf"]
        if pdf_payload.get("destino_postoperatorio_pdf") and not record["unidad_destino_postoperatorio"]:
            record["unidad_destino_postoperatorio"] = pdf_payload["destino_postoperatorio_pdf"]
        if pdf_url:
            record["url_o_referencia_ficha"] = _absolute_url(pdf_url)
        record["_pdf_url"] = pdf_url
        record["_protocol_pdf_uad"] = _safe_str(matched.get("uad"))
        record["_protocol_pdf_diagnostico"] = _safe_str(matched.get("diagnostico"))
        record["_protocol_pdf_type"] = _safe_str(matched.get("tipo_cirugia"))
        record["_protocol_pdf_second"] = _safe_str(matched.get("segundo_cirujano"))
        record["_protocol_pdf_cirujano"] = _safe_str(matched.get("cirujano"))
        record["_protocol_pdf_payload"] = pdf_payload

    surgery_records.sort(key=lambda item: (_parse_dt(item.get("datetime_referencia_inicio_cirugia")) or datetime.max, item["id_registro"]))
    total_surgeries = len(surgery_records)
    for index, record in enumerate(surgery_records, start=1):
        record["numero_cirugia_en_hospitalizacion"] = index
        record["es_primera_cirugia_de_hospitalizacion"] = _bool_label(index == 1)
        record["hubo_intervenciones_posteriores_en_misma_hospitalizacion"] = _bool_label(index < total_surgeries)
        record["numero_total_cirugias_neuroqx_en_hospitalizacion"] = total_surgeries
        if record.get("duracion_ingreso_a_cirugia_horas") is None:
            problems.append(
                _make_problem(
                    id_registro=_safe_str(record.get("id_registro")),
                    rut_paciente=rut,
                    tipo_problema="calculo_no_posible",
                    campo_afectado="duracion_ingreso_a_cirugia_horas",
                    valor_original=_safe_str(record.get("datetime_ingreso_hospitalario")),
                    descripcion_problema="No fue posible calcular tiempo ingreso-cirugia por falta de ingreso o referencia horaria quirurgica.",
                    accion_realizada="Se deja vacio.",
                    requiere_revision_manual=False,
                    url_o_referencia_ficha=_safe_str(record.get("url_o_referencia_ficha")),
                    extraction_timestamp=extraction_timestamp,
                )
            )

    hospital_row = _build_hospitalization_row(
        id_hospitalizacion=id_hospitalizacion,
        rut_paciente=rut,
        nombre_paciente=nombre,
        diagnostico_ingreso_original=diagnostico_ingreso_original,
        diagnostico_egreso_original=diagnostico_egreso_original,
        service_ingreso=service_ingreso,
        service_egreso=service_egreso,
        admission_date=admission_date,
        admission_time=admission_time,
        admission_dt=admission_dt,
        admission_source=admission_source,
        discharge_date=discharge_date,
        discharge_time=discharge_time,
        discharge_dt=discharge_dt,
        discharge_source=discharge_source,
        estado_egreso=estado_egreso,
        surgery_rows=surgery_records,
        extraction_timestamp=extraction_timestamp,
        observations=observations_global,
    )

    reintervenciones_rows: list[dict[str, object]] = []
    protocol_rows: list[dict[str, object]] = []
    fallecimiento_rows: list[dict[str, object]] = []

    first_surgery = surgery_records[0]
    first_dt = _parse_dt(first_surgery.get("datetime_referencia_inicio_cirugia"))
    for idx, record in enumerate(surgery_records):
        record_dt = _parse_dt(record.get("datetime_referencia_inicio_cirugia"))
        protocol_payload = record.get("_protocol_pdf_payload") or {}
        protocol_text_source = _safe_str(record.get("_protocol_text_source"))
        protocol_text = _safe_str(protocol_payload.get("protocol_text")) or protocol_text_source
        full_protocol_text = _safe_str(protocol_payload.get("pdf_text")) or protocol_text_source
        complications = _safe_str(protocol_payload.get("complicaciones_pdf"))
        condition_egress = _safe_str(protocol_payload.get("condicion_egreso_pdf"))
        destination_postop = _safe_str(protocol_payload.get("destino_postoperatorio_pdf")) or _safe_str(record.get("unidad_destino_postoperatorio"))
        id_protocolo = (
            f"UAD-{_safe_str(record.get('_protocol_pdf_uad'))}"
            if _safe_str(record.get("_protocol_pdf_uad"))
            else _safe_str(record.get("id_registro"))
        )

        protocol_row = {
            "id_protocolo": id_protocolo,
            "id_hospitalizacion": id_hospitalizacion,
            "rut_paciente": rut,
            "fecha_cirugia": _safe_str(record.get("fecha_cirugia")),
            "hora_cirugia": _safe_str(_iso_time(record_dt)),
            "procedimiento_original": _safe_str(record.get("procedimiento_texto_original")),
            "diagnostico_original": _safe_str(record.get("diagnostico_quirurgico_original")),
            "cirujano_principal_original": _safe_str(record.get("cirujano_principal_original")),
            "equipo_quirurgico_original": _build_protocol_roster(
                _safe_str(record.get("cirujano_principal_original")),
                _safe_str(record.get("segundo_cirujano_original")),
                _safe_str(record.get("ayudantes_original")),
            ),
            "anestesista_original": _safe_str(record.get("anestesista_original")),
            "texto_protocolo_completo_o_fragmento_relevante": full_protocol_text,
            "hallazgos_operatorios_original": "",
            "tecnica_operatoria_original": protocol_text,
            "complicaciones_intraoperatorias_original": complications,
            "fallecido_en_pabellon_original": condition_egress,
            "destino_postoperatorio_original": destination_postop,
            "url_o_referencia_ficha": _safe_str(record.get("url_o_referencia_ficha")),
            "fecha_hora_extraccion": extraction_timestamp,
        }
        protocol_rows.append(protocol_row)

        death_source_text = ""
        death_field = ""
        death_upper = _norm_text(condition_egress)
        if death_upper and "VIVO" not in death_upper:
            death_source_text = condition_egress
            death_field = "fallecido_en_pabellon_original"
        elif re.search(r"\bFALLEC\w*\b|\bMUER\w*\b", full_protocol_text, flags=re.I):
            match = re.search(r".{0,80}(FALLEC\w*|MUER\w*).{0,80}", full_protocol_text, flags=re.I | re.S)
            death_source_text = re.sub(r"\s+", " ", match.group(0)).strip() if match else full_protocol_text[:200]
            death_field = "texto_protocolo_completo_o_fragmento_relevante"

        if death_source_text:
            fallecimiento_rows.append(
                {
                    "id_registro": _safe_str(record.get("id_registro")),
                    "rut_paciente": rut,
                    "nombre_paciente": nombre,
                    "fecha_cirugia": _safe_str(record.get("fecha_cirugia")),
                    "procedimiento_original": _safe_str(record.get("procedimiento_texto_original")),
                    "diagnostico_original": _safe_str(record.get("diagnostico_quirurgico_original")),
                    "cirujano_principal_original": _safe_str(record.get("cirujano_principal_original")),
                    "anestesista_original": _safe_str(record.get("anestesista_original")),
                    "texto_original_donde_se_menciona_fallecimiento": death_source_text,
                    "campo_origen": death_field,
                    "fuente": "protocolo_pdf" if _safe_str(record.get("_pdf_url")) else "printXlspabellon.PROTOCOLO_QX",
                    "url_o_referencia_ficha": _safe_str(record.get("url_o_referencia_ficha")),
                    "observaciones_extraccion": "",
                    "fecha_hora_extraccion": extraction_timestamp,
                }
            )

        if idx >= 1:
            prev = surgery_records[idx - 1]
            prev_dt = _parse_dt(prev.get("datetime_referencia_inicio_cirugia"))
            motivo_texto = ""
            if _norm_text(record.get("_reoperacion_original")) not in {"", "NO ES UNA REINTERVENCION"}:
                motivo_texto = _safe_str(record.get("_reoperacion_original"))
            reintervenciones_rows.append(
                {
                    "id_hospitalizacion": id_hospitalizacion,
                    "rut_paciente": rut,
                    "nombre_paciente": nombre,
                    "numero_reintervencion": idx,
                    "fecha_primera_cirugia": _safe_str(first_surgery.get("fecha_cirugia")),
                    "datetime_primera_cirugia": _safe_str(first_surgery.get("datetime_referencia_inicio_cirugia")),
                    "procedimiento_primera_cirugia": _safe_str(first_surgery.get("procedimiento_texto_original")),
                    "cirujano_principal_primera_cirugia": _safe_str(first_surgery.get("cirujano_principal_original")),
                    "diagnostico_primera_cirugia": _safe_str(first_surgery.get("diagnostico_quirurgico_original")),
                    "fecha_reintervencion": _safe_str(record.get("fecha_cirugia")),
                    "datetime_reintervencion": _safe_str(record.get("datetime_referencia_inicio_cirugia")),
                    "procedimiento_reintervencion": _safe_str(record.get("procedimiento_texto_original")),
                    "diagnostico_reintervencion": _safe_str(record.get("diagnostico_quirurgico_original")),
                    "cirujano_principal_reintervencion": _safe_str(record.get("cirujano_principal_original")),
                    "ayudantes_reintervencion": _join_nonempty([record.get("segundo_cirujano_original"), record.get("ayudantes_original")], sep=" | "),
                    "anestesista_reintervencion": _safe_str(record.get("anestesista_original")),
                    "tiempo_desde_primera_cirugia_horas": _round_hours(_hours_between(first_dt, record_dt)),
                    "tiempo_desde_primera_cirugia_dias": _round_days(_days_between(first_dt, record_dt)),
                    "tiempo_desde_cirugia_previa_horas": _round_hours(_hours_between(prev_dt, record_dt)),
                    "tiempo_desde_cirugia_previa_dias": _round_days(_days_between(prev_dt, record_dt)),
                    "motivo_reintervencion_texto_original": motivo_texto,
                    "resumen_breve_protocolo_original": protocol_text[:500],
                    "url_o_referencia_ficha": _safe_str(record.get("url_o_referencia_ficha")),
                    "observaciones_extraccion": "",
                    "fecha_hora_extraccion": extraction_timestamp,
                }
            )

    clean_surgery_rows = [{column: record.get(column, "") for column in CIRUGIAS_COLUMNS} for record in surgery_records]
    return {
        "cirugias_2025_raw": clean_surgery_rows,
        "hospitalizaciones_2025_raw": [hospital_row],
        "reintervenciones_raw": reintervenciones_rows,
        "protocolos_operatorios_raw": protocol_rows,
        "fallecimientos_pabellon_raw": fallecimiento_rows,
        "problemas_datos_raw": problems,
    }


def _merge_rows(existing: pd.DataFrame, rows: list[dict[str, object]], sheet_name: str) -> pd.DataFrame:
    if not rows:
        return existing
    new_df = pd.DataFrame(rows, columns=SHEET_COLUMNS[sheet_name])
    if existing.empty:
        return new_df
    combined = pd.concat([existing, new_df], ignore_index=True)
    id_rules = {
        "cirugias_2025_raw": ["id_registro"],
        "hospitalizaciones_2025_raw": ["id_hospitalizacion"],
        "reintervenciones_raw": ["id_hospitalizacion", "numero_reintervencion", "datetime_reintervencion"],
        "protocolos_operatorios_raw": ["id_protocolo"],
        "fallecimientos_pabellon_raw": ["id_registro", "fecha_cirugia"],
        "problemas_datos_raw": PROBLEMAS_COLUMNS,
    }
    return _dedupe_sheet(combined, id_rules.get(sheet_name, []))


def run_extraction(session: requests.Session) -> dict[str, pd.DataFrame]:
    dataframes, processed_hospitalization_keys = _load_resume_state()
    dataframes["diccionario_variables"] = _build_dictionary_sheet()

    source_df = load_neuro_source(session)
    source_df = _filter_neurocirugia(source_df)
    source_df = _dedupe_source(source_df)
    source_df["CTA CTE"] = source_df["CTA CTE"].map(_safe_str)

    grouped = {cta: group.copy() for cta, group in source_df.groupby("CTA CTE", dropna=False)}
    pending_keys = [key for key in grouped if key not in processed_hospitalization_keys]

    if LIMIT_HOSPITALIZATIONS > 0:
        pending_keys = pending_keys[:LIMIT_HOSPITALIZATIONS]
        _announce(f"Test limit enabled: processing only {len(pending_keys)} hospitalizations in this run.")

    logging.info(
        "Starting raw extraction for %d source surgeries across %d hospitalizations (%d pending).",
        len(source_df),
        len(grouped),
        len(pending_keys),
    )
    _announce(
        f"Procesando {len(pending_keys)} hospitalizaciones pendientes de un total de {len(grouped)} "
        f"(cirugias neuro 2025 fuente: {len(source_df)})."
    )

    pdf_cache: dict[str, dict[str, str]] = {}
    processed_now = 0
    started = time.time()
    recent_durations: deque[float] = deque(maxlen=5)

    for idx, cta in enumerate(pending_keys, start=1):
        group = grouped[cta]
        step_start = time.time()
        try:
            bundle = _process_hospitalization(session, cta, group, pdf_cache)
            for sheet_name in [
                "cirugias_2025_raw",
                "hospitalizaciones_2025_raw",
                "reintervenciones_raw",
                "protocolos_operatorios_raw",
                "fallecimientos_pabellon_raw",
                "problemas_datos_raw",
            ]:
                dataframes[sheet_name] = _merge_rows(dataframes[sheet_name], bundle.get(sheet_name, []), sheet_name)
        except Exception as exc:
            extraction_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M")
            first_row = group.iloc[0]
            rut = _safe_str(first_row.get("RUN PACIENTE / DNI PASAPORTE"))
            dataframes["problemas_datos_raw"] = _merge_rows(
                dataframes["problemas_datos_raw"],
                [
                    _make_problem(
                        id_registro=f"CTA-{cta}",
                        rut_paciente=rut,
                        tipo_problema="hospitalizacion_error_no_controlado",
                        campo_afectado="cta_cte",
                        valor_original=cta,
                        descripcion_problema=f"Error no controlado al procesar la hospitalizacion: {exc}",
                        accion_realizada="Se registra el problema y se continua con la siguiente hospitalizacion.",
                        requiere_revision_manual=True,
                        url_o_referencia_ficha=FICHA_BUSCAR_URL,
                        extraction_timestamp=extraction_timestamp,
                    )
                ],
                "problemas_datos_raw",
            )
            logging.exception("Error processing hospitalization %s: %s", cta, exc)

        processed_hospitalization_keys.add(cta)
        processed_now += 1

        elapsed_chunk = time.time() - step_start
        recent_durations.append(elapsed_chunk)
        remaining = len(pending_keys) - idx
        avg_chunk = sum(recent_durations) / len(recent_durations) if recent_durations else 0
        eta_minutes = (avg_chunk * remaining) / 60 if remaining else 0

        logging.info(
            "Completed hospitalization %d/%d (%s). Surgeries rows: %d. Hospital rows: %d. ETA %.1f min",
            idx,
            len(pending_keys),
            cta,
            len(dataframes["cirugias_2025_raw"]),
            len(dataframes["hospitalizaciones_2025_raw"]),
            eta_minutes,
        )
        _announce(
            f"[{idx}/{len(pending_keys)}] CTA {cta}: acumulado {len(dataframes['cirugias_2025_raw'])} cirugias, "
            f"{len(dataframes['hospitalizaciones_2025_raw'])} hospitalizaciones, "
            f"{len(dataframes['reintervenciones_raw'])} reintervenciones. ETA ~{eta_minutes:.1f} min"
        )

        if processed_now % SAVE_EVERY_N_HOSPITALIZATIONS == 0:
            dataframes["diccionario_variables"] = _build_dictionary_sheet()
            _validate_unique_ids(dataframes)
            _save_outputs(dataframes, processed_hospitalization_keys)

    dataframes["diccionario_variables"] = _build_dictionary_sheet()
    _validate_unique_ids(dataframes)
    _save_outputs(dataframes, processed_hospitalization_keys)

    elapsed_total = (time.time() - started) / 60
    logging.info("Raw extraction finished in %.1f min.", elapsed_total)
    return dataframes


def print_summary(dataframes: dict[str, pd.DataFrame]) -> None:
    print("\n" + "=" * 72)
    print("NEUROCIRUGIA 2025 DATOS CRUDOS")
    print("=" * 72)
    print(f"Cirugias               : {len(dataframes['cirugias_2025_raw'])}")
    print(f"Hospitalizaciones      : {len(dataframes['hospitalizaciones_2025_raw'])}")
    print(f"Reintervenciones       : {len(dataframes['reintervenciones_raw'])}")
    print(f"Protocolos operatorios : {len(dataframes['protocolos_operatorios_raw'])}")
    print(f"Fallecimientos pabellon: {len(dataframes['fallecimientos_pabellon_raw'])}")
    print(f"Problemas registrados  : {len(dataframes['problemas_datos_raw'])}")
    print("=" * 72)


def main() -> None:
    setup_logging()
    print(f"Starting NEUROCIRUGIA 2025 raw hospitalization dataset — corte {END_DATE_STR}")
    logging.info("Starting NEUROCIRUGIA 2025 raw hospitalization dataset — corte %s", END_DATE_STR)
    if pdfplumber is None and FETCH_PROTOCOL_PDF_TEXT:
        logging.warning("pdfplumber is not available; protocol PDF text extraction will be skipped.")

    username, password = _load_credentials()
    session = login(username, password)
    enter_ficha_digital(session)

    dataframes = run_extraction(session)
    print_summary(dataframes)
    print(f"\nDONE. Archivo principal: {FINAL_XLSX.name}")
    logging.info("DONE. Raw workbook exported to %s", FINAL_XLSX)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        logging.exception("Script failed: %s", exc)
        raise
