#!/usr/bin/env python3
"""
NEURORRADIOLOGIA_INTERVENCIONAL_2025_COHORTE_HOSPITALARIA.py

Construye una cohorte hospitalaria 2025 basada en tres fuentes web:

1. Gestion de cama (/gestioncama/reportes) para movimientos de ingreso y
   egreso por servicio de todo el hospital.
2. Produccion quirurgica de Neurorradiologia Intervencional 2025 desde el
   Excel consolidado `neurorradiologia_intervencional_2025_estadistica.xlsx`
   (hoja `cirugias_neurorradiologia_intervencional_2025`).
3. Ficha Digital (/registroclinico/*) para resolver RUT, trayectoria real de
   hospitalizacion, servicio inicial/final y desenlace.

Salida principal:
  - Un Excel con una sola hoja
    (`cohorte_neurorradiologia_intervencional_2025`) con una fila por
    hospitalizacion (CTA CTE / CCT) incluida en la cohorte del equipo.

La cohorte incluye hospitalizaciones que cumplan al menos una de estas reglas:
  - tuvieron ingreso del equipo,
  - tuvieron egreso del equipo,
  - tuvieron especialidad del equipo en algun movimiento hospitalario,
  - tuvieron una cirugia del equipo en 2025.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup
import pandas as pd
import requests

from NEUROCIRUGIA_2025_DATOS_CRUDOS_TIEMPOS_HOSPITALIZACION import (
    _bool_label,
    _clone_session,
    _fetch_json,
    _fetch_soup,
    _hours_between,
    _iso_date,
    _iso_dt,
    _iso_time,
    _join_nonempty,
    _load_credentials,
    _minutes_between,
    _norm_rut,
    _norm_text,
    _parse_age_years,
    _parse_date_only,
    _parse_dt,
    _resolve_ficha_context,
    _safe_str,
    enter_ficha_digital,
    login,
)

TEAM_NAME = "NEURORRADIOLOGIA INTERVENCIONAL"
TEAM_ALIASES = (
    "NEURORRADIOLOGIA INTERVENCIONAL",
    "NEURORRADIOLOGIA",
    "RADIOLOGIA INTERVENCIONAL",
)
TEAM_SHEET_NAME = "cirugias_neurorradiologia_intervencional_2025"
COHORT_SHEET_NAME = "cohorte_neurorradiologia_intervencional_2025"

BASE_URL = "http://10.6.84.181"
GESTIONCAMA_REPORTES_URL = f"{BASE_URL}/gestioncama/reportes"
GESTIONCAMA_SERVICIOS_URL = f"{BASE_URL}/gestioncama/listarServiciosReportes"
GESTIONCAMA_INGRESOS_URL = f"{BASE_URL}/gestioncama/exportarExcelIngresoServicios"
GESTIONCAMA_EGRESOS_URL = f"{BASE_URL}/gestioncama/exportarExcelEgresoServicios"

START_DATE = date(2025, 1, 1)
END_DATE = date(2025, 12, 31)

BASE_DIR = Path(__file__).resolve().parent
OUTPUT_PREFIX = os.environ.get("NEURORRADIOLOGIA_INTERV_OUTPUT_PREFIX", "").strip()
SURGERY_SOURCE_XLSX = Path(
    os.environ.get(
        "NEURORRADIOLOGIA_INTERV_SURGERY_XLSX",
        str(BASE_DIR / "neurorradiologia_intervencional_2025_estadistica.xlsx"),
    )
)
SURGERY_SOURCE_SHEET = os.environ.get("NEURORRADIOLOGIA_INTERV_SURGERY_SHEET", TEAM_SHEET_NAME)
SURGERY_SOURCE_FALLBACK_CSV = BASE_DIR / "neurorradiologia_intervencional_2025_estadistica.partial.csv"

REPORT_WORKERS = int(os.environ.get("NEURORRADIOLOGIA_INTERV_REPORT_WORKERS", "3") or 3)
FICHA_WORKERS = int(os.environ.get("NEURORRADIOLOGIA_INTERV_FICHA_WORKERS", "2") or 2)
SAVE_EVERY = int(os.environ.get("NEURORRADIOLOGIA_INTERV_SAVE_EVERY", "1") or 1)
REQUEST_TIMEOUT_SECONDS = int(os.environ.get("NEURORRADIOLOGIA_INTERV_TIMEOUT", "180") or 180)
LIMIT_CCTS = int(os.environ.get("NEURORRADIOLOGIA_INTERV_LIMIT_CCTS", "0") or 0)
FORCE_REDOWNLOAD_REPORTS = os.environ.get("NEURORRADIOLOGIA_INTERV_FORCE_REPORTS", "0") in {"1", "true", "TRUE"}

SERVICE_FILTER_RAW = os.environ.get("NEURORRADIOLOGIA_INTERV_SERVICE_IDS", "").strip()
SERVICE_FILTER = {
    token.strip()
    for token in SERVICE_FILTER_RAW.split(",")
    if token.strip()
}

NEURO_KEYWORDS = (
    "TUMOR",
    "NEOPLAS",
    "ONCO",
    "CANCER",
    "GLIOMA",
    "ADENOMA",
    "METAST",
    "CARCIN",
    "SCHWANN",
    "MENINGI",
)

FINAL_XLSX = BASE_DIR / f"{OUTPUT_PREFIX}neurorradiologia_intervencional_2025_cohorte_hospitalaria.xlsx"
FINAL_CSV = BASE_DIR / f"{OUTPUT_PREFIX}neurorradiologia_intervencional_2025_cohorte_hospitalaria.csv"
LOG_FILE = BASE_DIR / f"{OUTPUT_PREFIX}neurorradiologia_intervencional_2025_cohorte_hospitalaria.log"
PROGRESS_JSON = BASE_DIR / f"{OUTPUT_PREFIX}neurorradiologia_intervencional_2025_cohorte_hospitalaria.progress.json"
PROBLEMS_CSV = BASE_DIR / f"{OUTPUT_PREFIX}neurorradiologia_intervencional_2025_cohorte_hospitalaria.problemas.csv"
FAILED_CHUNKS_JSON = BASE_DIR / f"{OUTPUT_PREFIX}neurorradiologia_intervencional_2025_cohorte_hospitalaria.failed_chunks.json"
FAILED_CCTS_JSON = BASE_DIR / f"{OUTPUT_PREFIX}neurorradiologia_intervencional_2025_cohorte_hospitalaria.failed_ccts.json"
SERVICES_CSV = BASE_DIR / "gestioncama_servicios_2025.csv"
RAW_INGRESOS_CSV = BASE_DIR / "gestioncama_ingresos_2025_todo_hospital.csv"
RAW_EGRESOS_CSV = BASE_DIR / "gestioncama_egresos_2025_todo_hospital.csv"
CHUNK_CACHE_DIR = BASE_DIR / "gestioncama_2025_chunks"

GESTIONCAMA_INGRESO_BASE_COLUMNS = [
    "N",
    "Nombre Paciente",
    "CCT",
    "Servicio",
    "Especialidad",
    "Profesional",
    "Fecha Ingreso",
    "Edificio",
    "Piso",
    "Sector",
    "Sala",
    "Cama",
    "Funcionario",
    "Forma Pago",
]

GESTIONCAMA_EGRESO_BASE_COLUMNS = [
    "N",
    "Nombre Paciente",
    "CCT",
    "Servicio",
    "Especialidad",
    "Profesional",
    "Diagnóstico",
    "Fecha Ingreso",
    "Edificio",
    "Piso",
    "Sector",
    "Sala",
    "Cama",
    "Funcionario Ingreso",
    "Fecha Egreso",
    "Destino",
    "Funcionario Egreso",
]

FINAL_COLUMNS = [
    "rut_paciente",
    "nombre_paciente",
    "cct_hospitalizacion",
    "cct_id_ficha",
    "motivos_inclusion_equipo",
    "incluido_por_ingreso_equipo",
    "incluido_por_egreso_equipo",
    "incluido_por_cirugia_equipo",
    "incluido_por_especialidad_equipo",
    "fecha_ingreso_hospitalizacion",
    "hora_ingreso_hospitalizacion",
    "datetime_ingreso_hospitalizacion",
    "fuente_ingreso_hospitalizacion",
    "fecha_egreso_hospitalizacion",
    "hora_egreso_hospitalizacion",
    "datetime_egreso_hospitalizacion",
    "fuente_egreso_hospitalizacion",
    "estado_egreso_final",
    "servicio_ingreso_hospitalizacion",
    "servicio_egreso_hospitalizacion",
    "duracion_hospitalizacion_horas",
    "duracion_hospitalizacion_dias",
    "paso_por_equipo",
    "numero_ingresos_equipo_gestioncama",
    "numero_egresos_equipo_gestioncama",
    "fecha_primer_ingreso_equipo",
    "fecha_ultimo_egreso_equipo",
    "destinos_desde_equipo",
    "servicios_distintos_hospitalizacion",
    "numero_servicios_distintos",
    "estadia_en_cada_servicio",
    "numero_movimientos_hospital_2025_registrados",
    "paso_por_uci_uti",
    "fue_operado_equipo",
    "numero_cirugias_equipo",
    "fechas_cirugias_equipo",
    "cirugias_equipo",
    "cirujanos_principales_equipo",
    "diagnosticos_quirurgicos_equipo",
    "detalle_cirugias_equipo",
    "fallecio_durante_hospitalizacion",
    "fecha_hora_fallecimiento",
    "fue_oncologico",
    "fuente_oncologico",
    "ingreso_por_lista_espera_posible",
    "ids_lista_espera_qx",
    "tipos_lista_espera",
    "lista_espera_fonasa",
    "intervenciones_lista_espera",
    "forma_pago_equipo",
    "especialidades_registradas_2025",
    "profesionales_equipo_registrados_2025",
    "observaciones_extraccion",
    "url_referencia_ficha",
    "fecha_hora_extraccion",
    "hospitalizaciones_rut_en_cohorte_2025",
    "orden_hospitalizacion_rut_2025",
]

PROBLEM_COLUMNS = [
    "cct_hospitalizacion",
    "rut_paciente",
    "tipo_problema",
    "descripcion",
    "accion",
    "requiere_revision_manual",
    "url_referencia",
    "fecha_hora_extraccion",
]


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


def _format_eta(seconds: float | None) -> str:
    if seconds is None or seconds < 0:
        return "ETA ?"
    if seconds < 60:
        return f"ETA ~{int(round(seconds))} s"
    if seconds < 3600:
        return f"ETA ~{round(seconds / 60, 1)} min"
    return f"ETA ~{round(seconds / 3600, 2)} h"


def _eta_from_progress(start_monotonic: float, completed: int, total: int) -> float | None:
    if completed <= 0 or total <= 0:
        return None
    elapsed = max(time.monotonic() - start_monotonic, 0.001)
    avg_seconds = elapsed / completed
    remaining = max(total - completed, 0)
    return avg_seconds * remaining


def _format_iso_date(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    return _iso_date(value)


def _format_iso_time(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    return _iso_time(value)


def _format_iso_dt(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    return _iso_dt(value)


def _month_chunks(start: date, end: date) -> list[tuple[date, date]]:
    chunks: list[tuple[date, date]] = []
    cursor = start.replace(day=1)
    while cursor <= end:
        next_month = (cursor.replace(day=28) + timedelta(days=4)).replace(day=1)
        chunk_end = min(next_month - timedelta(days=1), end)
        chunk_start = start if cursor.year == start.year and cursor.month == start.month else cursor
        chunks.append((chunk_start, chunk_end))
        cursor = next_month
    return chunks


def _report_label(report_type: str, service_desc: str, start: date, end: date) -> str:
    return f"{report_type}:{service_desc}:{start.strftime('%Y-%m-%d')}->{end.strftime('%Y-%m-%d')}"


def _chunk_cache_path(report_type: str, ser_id: str, start: date, end: date) -> Path:
    CHUNK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    return CHUNK_CACHE_DIR / f"{report_type.lower()}_ser{ser_id}_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.csv"


def _get_csrf_from_reportes(session: requests.Session) -> str:
    soup = _fetch_soup(session, GESTIONCAMA_REPORTES_URL)
    meta = soup.find("meta", attrs={"name": "csrf-token"})
    csrf = meta.get("content") if meta else ""
    if not csrf:
        raise RuntimeError("No se encontro CSRF token en /gestioncama/reportes")
    return csrf


def _load_services(session: requests.Session) -> pd.DataFrame:
    payload = _fetch_json(session, GESTIONCAMA_SERVICIOS_URL)
    data = list(payload.get("data", [])) if isinstance(payload, dict) else []
    df = pd.DataFrame(data)
    if df.empty:
        raise RuntimeError("No se pudieron listar servicios desde gestioncama")
    if SERVICE_FILTER:
        df = df[df["ser_id"].astype(str).isin(SERVICE_FILTER)].copy()
    df = df.rename(
        columns={
            "ser_id": "ser_id",
            "ser_codigo": "ser_codigo",
            "ser_descripcion": "ser_descripcion",
            "ser_padre_id": "ser_padre_id",
        }
    )
    df = df.sort_values(["ser_descripcion", "ser_id"]).reset_index(drop=True)
    df.to_csv(SERVICES_CSV, index=False)
    return df


def _find_header_row(raw_df: pd.DataFrame) -> int:
    for idx in range(min(len(raw_df), 15)):
        values = [_safe_str(value) for value in raw_df.iloc[idx].tolist()]
        if "CCT" in values and "Nombre Paciente" in values:
            return idx
    raise RuntimeError("No se encontro fila de encabezados en el Excel de gestioncama")


def _is_empty_export(raw_df: pd.DataFrame) -> bool:
    text_cells = []
    for _, row in raw_df.iterrows():
        for value in row.tolist():
            text = _safe_str(value)
            if text:
                text_cells.append(text)
    if not text_cells:
        return True
    if any(text in {"CCT", "Nombre Paciente"} for text in text_cells):
        return False
    normalized = " | ".join(text_cells)
    return (
        ("Ingresos de pacientes a servicios" in normalized or "Egresos por servicio" in normalized)
        and len(text_cells) <= 3
    )


def _empty_report_df(report_type: str) -> pd.DataFrame:
    base_columns = (
        GESTIONCAMA_INGRESO_BASE_COLUMNS
        if report_type == "INGRESO"
        else GESTIONCAMA_EGRESO_BASE_COLUMNS
    )
    return pd.DataFrame(columns=base_columns)


def _download_report_chunk(
    session: requests.Session,
    csrf_token: str,
    report_type: str,
    service_row: dict[str, Any],
    start: date,
    end: date,
) -> pd.DataFrame:
    label = _report_label(report_type, _safe_str(service_row.get("ser_descripcion")), start, end)
    url = GESTIONCAMA_INGRESOS_URL if report_type == "INGRESO" else GESTIONCAMA_EGRESOS_URL
    payload = {
        "fecha_ini": start.strftime("%d/%m/%Y"),
        "fecha_fin": end.strftime("%d/%m/%Y"),
        "ser_id": _safe_str(service_row.get("ser_id")),
    }
    headers = {
        "X-CSRF-TOKEN": csrf_token,
        "X-Requested-With": "XMLHttpRequest",
        "Referer": GESTIONCAMA_REPORTES_URL,
    }
    resp = session.post(url, data=payload, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS)
    resp.raise_for_status()
    raw = pd.read_excel(BytesIO(resp.content), header=None)
    if _is_empty_export(raw):
        df = _empty_report_df(report_type)
        logging.info("Chunk %s has no rows in gestioncama export", label)
    else:
        header_idx = _find_header_row(raw)
        headers_row = [_safe_str(value) for value in raw.iloc[header_idx].tolist()]
        df = raw.iloc[header_idx + 1 :].copy()
        df.columns = headers_row
        df = df.dropna(how="all").reset_index(drop=True)
        for column in list(df.columns):
            if not column:
                df = df.drop(columns=[column])
    df["REPORTE_TIPO"] = report_type
    df["REPORTE_SERVICIO_ID"] = _safe_str(service_row.get("ser_id"))
    df["REPORTE_SERVICIO_CODIGO"] = _safe_str(service_row.get("ser_codigo"))
    df["REPORTE_SERVICIO_DESCRIPCION"] = _safe_str(service_row.get("ser_descripcion"))
    df["REPORTE_FECHA_DESDE"] = start.strftime("%Y-%m-%d")
    df["REPORTE_FECHA_HASTA"] = end.strftime("%Y-%m-%d")
    return df


def _download_chunk_with_retry(
    base_session: requests.Session,
    csrf_token: str,
    report_type: str,
    service_row: dict[str, Any],
    start: date,
    end: date,
) -> Path:
    cache_path = _chunk_cache_path(report_type, _safe_str(service_row.get("ser_id")), start, end)
    if cache_path.exists() and not FORCE_REDOWNLOAD_REPORTS:
        return cache_path

    label = _report_label(report_type, _safe_str(service_row.get("ser_descripcion")), start, end)
    last_exc: Exception | None = None
    for attempt in range(1, 3):
        try:
            session = _clone_session(base_session)
            df = _download_report_chunk(session, csrf_token, report_type, service_row, start, end)
            df.to_csv(cache_path, index=False)
            logging.info("Chunk saved → %s (%d rows)", label, len(df))
            return cache_path
        except Exception as exc:
            last_exc = exc
            logging.warning("Chunk %s attempt %d/2 failed: %s", label, attempt, exc)

    assert last_exc is not None
    raise RuntimeError(f"{label}: {last_exc}")


def _read_chunk_csv(path: Path) -> pd.DataFrame:
    try:
        return pd.read_csv(path, dtype=str)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()


def _load_or_download_hospital_reports(session: requests.Session) -> tuple[pd.DataFrame, pd.DataFrame]:
    if RAW_INGRESOS_CSV.exists() and RAW_EGRESOS_CSV.exists() and not FORCE_REDOWNLOAD_REPORTS:
        logging.info("Using cached raw gestioncama exports")
        return (
            pd.read_csv(RAW_INGRESOS_CSV, dtype=str),
            pd.read_csv(RAW_EGRESOS_CSV, dtype=str),
        )

    csrf_token = _get_csrf_from_reportes(session)
    services_df = _load_services(session)
    month_ranges = _month_chunks(START_DATE, END_DATE)

    tasks: list[tuple[str, dict[str, Any], date, date]] = []
    for service_row in services_df.to_dict(orient="records"):
        for start, end in month_ranges:
            for report_type in ("INGRESO", "EGRESO"):
                cache_path = _chunk_cache_path(report_type, _safe_str(service_row.get("ser_id")), start, end)
                if cache_path.exists() and not FORCE_REDOWNLOAD_REPORTS:
                    continue
                tasks.append((report_type, service_row, start, end))

    failed_chunks: list[dict[str, str]] = []
    if tasks:
        _announce(
            f"Downloading gestioncama raw chunks for {len(services_df)} services "
            f"({len(tasks)} missing month chunks)"
        )
        download_start = time.monotonic()
        downloaded_ok = 0
        with ThreadPoolExecutor(max_workers=max(1, REPORT_WORKERS)) as executor:
            future_map = {
                executor.submit(
                    _download_chunk_with_retry,
                    session,
                    csrf_token,
                    report_type,
                    service_row,
                    start,
                    end,
                ): (report_type, service_row, start, end)
                for report_type, service_row, start, end in tasks
            }
            for future in as_completed(future_map):
                report_type, service_row, start, end = future_map[future]
                try:
                    future.result()
                    downloaded_ok += 1
                    percent = round((downloaded_ok / len(tasks)) * 100, 1) if tasks else 100.0
                    eta_seconds = _eta_from_progress(download_start, downloaded_ok, len(tasks))
                    _announce(
                        f"[gestioncama {downloaded_ok}/{len(tasks)} | {percent}%] "
                        f"{report_type} {service_row.get('ser_descripcion')} "
                        f"{start.strftime('%Y-%m')} listo. {_format_eta(eta_seconds)}"
                    )
                except Exception as exc:
                    failed_chunks.append(
                        {
                            "report_type": report_type,
                            "ser_id": _safe_str(service_row.get("ser_id")),
                            "ser_descripcion": _safe_str(service_row.get("ser_descripcion")),
                            "fecha_desde": start.isoformat(),
                            "fecha_hasta": end.isoformat(),
                            "error": str(exc),
                        }
                    )

    if failed_chunks:
        FAILED_CHUNKS_JSON.write_text(
            json.dumps(failed_chunks, ensure_ascii=True, indent=2),
            encoding="utf-8",
        )
        raise RuntimeError(
            f"Faltaron {len(failed_chunks)} chunks de gestioncama. "
            "Reejecuta el script; reutilizara los chunks ya guardados."
        )
    elif FAILED_CHUNKS_JSON.exists():
        FAILED_CHUNKS_JSON.unlink()

    ingreso_frames = []
    egreso_frames = []
    for service_row in services_df.to_dict(orient="records"):
        ser_id = _safe_str(service_row.get("ser_id"))
        for start, end in month_ranges:
            ing_path = _chunk_cache_path("INGRESO", ser_id, start, end)
            egr_path = _chunk_cache_path("EGRESO", ser_id, start, end)
            if ing_path.exists():
                ingreso_frames.append(_read_chunk_csv(ing_path))
            if egr_path.exists():
                egreso_frames.append(_read_chunk_csv(egr_path))

    ingresos_df = pd.concat(ingreso_frames, ignore_index=True) if ingreso_frames else pd.DataFrame()
    egresos_df = pd.concat(egreso_frames, ignore_index=True) if egreso_frames else pd.DataFrame()

    if not ingresos_df.empty:
        ingresos_df = ingresos_df.drop_duplicates().reset_index(drop=True)
    if not egresos_df.empty:
        egresos_df = egresos_df.drop_duplicates().reset_index(drop=True)

    ingresos_df.to_csv(RAW_INGRESOS_CSV, index=False)
    egresos_df.to_csv(RAW_EGRESOS_CSV, index=False)
    logging.info("Raw gestioncama CSVs saved")
    return ingresos_df, egresos_df


def _load_surgery_source() -> pd.DataFrame:
    if SURGERY_SOURCE_XLSX.exists():
        df = pd.read_excel(SURGERY_SOURCE_XLSX, sheet_name=SURGERY_SOURCE_SHEET)
        logging.info("Using surgery source XLSX → %s [%s]", SURGERY_SOURCE_XLSX, SURGERY_SOURCE_SHEET)
        return df
    if SURGERY_SOURCE_FALLBACK_CSV.exists():
        df = pd.read_csv(SURGERY_SOURCE_FALLBACK_CSV)
        logging.info("Using surgery source CSV → %s", SURGERY_SOURCE_FALLBACK_CSV)
        return df
    raise FileNotFoundError(
        "No se encontro fuente quirurgica del equipo 2025. "
        f"Busque en {SURGERY_SOURCE_XLSX} y {SURGERY_SOURCE_FALLBACK_CSV}"
    )


def _prepare_surgery_source(df: pd.DataFrame) -> pd.DataFrame:
    prepared = df.copy()
    prepared["CTA CTE"] = prepared.get("CTA CTE", "").map(_safe_str)
    prepared["RUN PACIENTE / DNI PASAPORTE"] = prepared.get("RUN PACIENTE / DNI PASAPORTE", "").map(_safe_str)
    prepared["NOMBRE PACIENTE"] = prepared.get("NOMBRE PACIENTE", "").map(_safe_str)
    prepared["FECHA_CIRUGIA_DT"] = prepared.get("FECHA Y HORA INICIO INTERVENCION", "").map(_parse_dt)
    prepared["FECHA_CIRUGIA_ISO"] = prepared["FECHA_CIRUGIA_DT"].map(_format_iso_dt)
    prepared["INTERVENCION PROPUESTA"] = prepared.get("INTERVENCION PROPUESTA", "").map(_safe_str)
    prepared["INTERVENCION ONCOLOGICA"] = prepared.get("INTERVENCION ONCOLOGICA", "").map(_safe_str)
    prepared["ID LISTA ESPERA QX"] = prepared.get("ID LISTA ESPERA QX", "").map(_safe_str)
    prepared["TIPO LISTA ESPERA"] = prepared.get("TIPO LISTA ESPERA", "").map(_safe_str)
    prepared["LISTA DE ESPERA FONASA"] = prepared.get("LISTA DE ESPERA FONASA", "").map(_safe_str)
    prepared["INTERVENCION PROPUESTA LISTA ESPERA"] = prepared.get("INTERVENCION PROPUESTA LISTA ESPERA", "").map(_safe_str)
    prepared["CIRUJANO"] = prepared.get("CIRUJANO", "").map(_safe_str)
    prepared["DIAGNOSTICO_PROCEDIMIENTO_MIX"] = (
        prepared.get("DIAGNOSTICO MANUAL PRE OPERATORIO", "").map(_safe_str)
        + " || "
        + prepared.get("DIAGNOSTICO PROTOCOLO MANUAL", "").map(_safe_str)
        + " || "
        + prepared.get("DIAGNOSTICO PROTOCOLO CIE10", "").map(_safe_str)
    )
    prepared = prepared.drop_duplicates(
        subset=["CTA CTE", "FECHA_CIRUGIA_ISO", "INTERVENCION PROPUESTA", "CIRUJANO"]
    ).reset_index(drop=True)
    return prepared


def _prepare_movements(df: pd.DataFrame, report_type: str) -> pd.DataFrame:
    prepared = df.copy()
    prepared["CCT"] = prepared.get("CCT", "").map(_safe_str)
    prepared["Nombre Paciente"] = prepared.get("Nombre Paciente", "").map(_safe_str)
    prepared["Servicio"] = prepared.get("Servicio", "").map(_safe_str)
    prepared["Especialidad"] = prepared.get("Especialidad", "").map(_safe_str)
    prepared["Profesional"] = prepared.get("Profesional", "").map(_safe_str)
    if report_type == "INGRESO":
        prepared["FECHA_MOVIMIENTO_TEXTO"] = prepared.get("Fecha Ingreso", "").map(_safe_str)
    else:
        prepared["FECHA_MOVIMIENTO_TEXTO"] = prepared.get("Fecha Egreso", "").map(_safe_str)
    prepared["MOVIMIENTO_DT"] = prepared["FECHA_MOVIMIENTO_TEXTO"].map(_parse_dt)
    prepared["REPORTE_TIPO"] = report_type
    return prepared


def _contains_team(text: object) -> bool:
    normalized = _norm_text(text)
    return any(_norm_text(alias) in normalized for alias in TEAM_ALIASES)


def _load_resume_state() -> tuple[pd.DataFrame, pd.DataFrame, set[str]]:
    main_df = pd.DataFrame(columns=FINAL_COLUMNS)
    problems_df = pd.DataFrame(columns=PROBLEM_COLUMNS)
    processed: set[str] = set()

    if FINAL_CSV.exists():
        try:
            main_df = pd.read_csv(FINAL_CSV, dtype=str)
            for column in FINAL_COLUMNS:
                if column not in main_df.columns:
                    main_df[column] = ""
            main_df = main_df[FINAL_COLUMNS]
        except Exception:
            main_df = pd.DataFrame(columns=FINAL_COLUMNS)

    if PROBLEMS_CSV.exists():
        try:
            problems_df = pd.read_csv(PROBLEMS_CSV, dtype=str)
            for column in PROBLEM_COLUMNS:
                if column not in problems_df.columns:
                    problems_df[column] = ""
            problems_df = problems_df[PROBLEM_COLUMNS]
        except Exception:
            problems_df = pd.DataFrame(columns=PROBLEM_COLUMNS)

    if PROGRESS_JSON.exists():
        try:
            payload = json.loads(PROGRESS_JSON.read_text(encoding="utf-8"))
            processed = {str(item) for item in payload.get("processed_ccts", [])}
        except Exception:
            processed = set()

    if not main_df.empty and "cct_hospitalizacion" in main_df.columns:
        processed |= {
            _safe_str(value)
            for value in main_df["cct_hospitalizacion"].tolist()
            if _safe_str(value)
        }

    return main_df, problems_df, processed


def _save_outputs(main_df: pd.DataFrame, problems_df: pd.DataFrame, processed_ccts: set[str]) -> None:
    export_main = main_df.copy()
    if not export_main.empty and "cct_hospitalizacion" in export_main.columns:
        export_main = export_main.drop_duplicates(subset=["cct_hospitalizacion"], keep="last").reset_index(drop=True)
    export_main = export_main.where(pd.notna(export_main), "")
    export_main.to_csv(FINAL_CSV, index=False)

    export_problems = problems_df.copy().drop_duplicates().where(pd.notna(problems_df), "")
    export_problems.to_csv(PROBLEMS_CSV, index=False)

    with pd.ExcelWriter(FINAL_XLSX) as writer:
        export_main.to_excel(writer, sheet_name=COHORT_SHEET_NAME, index=False)

    payload = {
        "processed_ccts": sorted(processed_ccts),
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "rows_main": int(len(main_df)),
        "rows_problems": int(len(problems_df)),
    }
    PROGRESS_JSON.write_text(json.dumps(payload, ensure_ascii=True, indent=2), encoding="utf-8")
    logging.info("Partial cohort outputs saved → %s", FINAL_XLSX)


def _build_problem(
    cct: str,
    rut: str,
    problem_type: str,
    description: str,
    action: str,
    manual: bool,
    reference_url: str,
    extraction_ts: str,
) -> dict[str, str]:
    return {
        "cct_hospitalizacion": cct,
        "rut_paciente": rut,
        "tipo_problema": problem_type,
        "descripcion": description,
        "accion": action,
        "requiere_revision_manual": _bool_label(manual),
        "url_referencia": reference_url,
        "fecha_hora_extraccion": extraction_ts,
    }


def _choose_current_account_row(history_accounts: list[dict[str, Any]], cct: str) -> dict[str, Any]:
    matches = [row for row in history_accounts if _safe_str(row.get("cuenta_corriente")) == _safe_str(cct)]
    if not matches:
        return {}

    def score(row: dict[str, Any]) -> tuple[int, datetime]:
        tipo = _norm_text(row.get("tipo_atencion"))
        priority = 0
        if "HOSPITALIZ" in tipo:
            priority = 3
        elif "AMBULATOR" in tipo:
            priority = 2
        elif "URGEN" in tipo:
            priority = 1
        ingreso = _parse_dt(row.get("fecha_ingreso_texto")) or datetime.min
        return (priority, ingreso)

    return max(matches, key=score)


def _build_service_stays_from_context(
    context: dict[str, Any],
    movement_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    service_stays = list(context.get("service_stays") or [])
    if service_stays:
        return service_stays

    # Fallback conservador desde gestioncama: parear por servicio y orden.
    ingreso_rows = [row for row in movement_rows if row.get("REPORTE_TIPO") == "INGRESO"]
    egreso_rows = [row for row in movement_rows if row.get("REPORTE_TIPO") == "EGRESO"]
    stays: list[dict[str, Any]] = []
    services = sorted(
        {
            _safe_str(row.get("Servicio"))
            for row in movement_rows
            if _safe_str(row.get("Servicio"))
        }
    )
    for service in services:
        ing_times = sorted(
            [_parse_dt(row.get("Fecha Ingreso")) for row in ingreso_rows if _safe_str(row.get("Servicio")) == service]
        )
        egr_times = sorted(
            [_parse_dt(row.get("Fecha Egreso")) for row in egreso_rows if _safe_str(row.get("Servicio")) == service]
        )
        ing_times = [item for item in ing_times if item]
        egr_times = [item for item in egr_times if item]
        for idx, entry_dt in enumerate(ing_times):
            exit_dt = egr_times[idx] if idx < len(egr_times) else None
            stays.append(
                {
                    "servicio": service,
                    "fecha_entrada_texto": _format_iso_dt(entry_dt),
                    "fecha_salida_texto": _format_iso_dt(exit_dt),
                    "entry_dt": entry_dt,
                    "exit_dt": exit_dt,
                    "estada_texto": "",
                }
            )
    stays.sort(key=lambda item: item.get("entry_dt") or datetime.max)
    return stays


def _summarize_service_stays(service_stays: list[dict[str, Any]]) -> tuple[str, str, str, int, bool]:
    if not service_stays:
        return "", "", "", 0, False

    parts = []
    distinct_services: list[str] = []
    passed_critical = False
    for stay in service_stays:
        service = _safe_str(stay.get("servicio"))
        if service and service not in distinct_services:
            distinct_services.append(service)
        if "UCI" in _norm_text(service) or "UTI" in _norm_text(service):
            passed_critical = True
        entry = stay.get("entry_dt")
        exit_ = stay.get("exit_dt")
        if entry and exit_:
            hours = _hours_between(entry, exit_)
            hours_text = f"{round(hours, 1)} h" if hours is not None else ""
            parts.append(f"{service} [{_format_iso_dt(entry)} -> {_format_iso_dt(exit_)}] ({hours_text})")
        elif entry:
            parts.append(f"{service} [{_format_iso_dt(entry)} -> ?]")
        else:
            parts.append(service)

    first_service = _safe_str(service_stays[0].get("servicio"))
    last_service = _safe_str(service_stays[-1].get("servicio"))
    return " | ".join(parts), first_service, last_service, len(distinct_services), passed_critical


def _build_admission_discharge(
    cct: str,
    context: dict[str, Any],
    service_stays: list[dict[str, Any]],
) -> tuple[datetime | None, str, datetime | None, str, str]:
    account_row = _choose_current_account_row(context.get("history_accounts") or [], cct)

    admission_dt = service_stays[0].get("entry_dt") if service_stays else None
    admission_source = "epicrisis.tabla_servicios.fecha_entrada_inicial" if admission_dt else ""
    if admission_dt is None and account_row:
        date_only = _parse_dt(account_row.get("fecha_ingreso_texto"))
        admission_dt = date_only
        admission_source = "consultaHistorico.historial_cuentas.fecha_ingreso"

    epicrisis_values = context.get("epicrisis_values") or {}
    fallecimiento_dt = None
    if _safe_str(epicrisis_values.get("fechaFallecimiento")):
        fallecimiento_dt = _parse_dt(
            f"{_safe_str(epicrisis_values.get('fechaFallecimiento'))} "
            f"{_safe_str(epicrisis_values.get('horaFallecimiento'))}".strip()
        ) or _parse_dt(epicrisis_values.get("fechaFallecimiento"))

    discharge_dt = fallecimiento_dt
    discharge_source = "epicrisis.fechaFallecimiento/horaFallecimiento" if fallecimiento_dt else ""
    state = "FALLECIDO" if fallecimiento_dt else ""

    if discharge_dt is None and service_stays:
        valid_exits = [stay.get("exit_dt") for stay in service_stays if stay.get("exit_dt")]
        if valid_exits:
            discharge_dt = max(valid_exits)
            discharge_source = "epicrisis.tabla_servicios.fecha_salida_final"

    if discharge_dt is None and account_row:
        date_only = _parse_dt(account_row.get("fecha_egreso_texto"))
        discharge_dt = date_only
        discharge_source = "consultaHistorico.historial_cuentas.fecha_egreso"

    if not state:
        state = _safe_str(epicrisis_values.get("destinoAlta")) or _safe_str(account_row.get("servicio_egreso"))

    return admission_dt, admission_source, discharge_dt, discharge_source, state


def _normalize_rut_prefer_dash(value: object) -> str:
    raw = _safe_str(value).replace(".", "").upper()
    if not raw:
        return ""
    if "-" in raw:
        return raw
    if len(raw) > 1:
        return f"{raw[:-1]}-{raw[-1]}"
    return raw


def _detect_oncologic(surgery_rows: list[dict[str, Any]], context: dict[str, Any]) -> tuple[str, str]:
    if any(_norm_text(row.get("INTERVENCION ONCOLOGICA")) == "SI" for row in surgery_rows):
        return "SI", "pabellon.INTERVENCION ONCOLOGICA"

    candidate_texts: list[str] = []
    for row in surgery_rows:
        candidate_texts.extend(
            [
                _safe_str(row.get("INTERVENCION PROPUESTA")),
                _safe_str(row.get("DIAGNOSTICO MANUAL PRE OPERATORIO")),
                _safe_str(row.get("DIAGNOSTICO PROTOCOLO MANUAL")),
                _safe_str(row.get("DIAGNOSTICO PROTOCOLO CIE10")),
            ]
        )

    candidate_texts.extend(
        [
            _safe_str((context.get("epicrisis_values") or {}).get("diagnosticoManual")),
            _safe_str((context.get("anamnesis_values") or {}).get("hd_diag_mox")),
        ]
    )
    for pathology in context.get("patologias") or []:
        candidate_texts.append(_safe_str(pathology.get("rdi_diagnostico")))

    blob = " | ".join(candidate_texts)
    upper = _norm_text(blob)
    if any(keyword in upper for keyword in NEURO_KEYWORDS):
        return "SI", "heuristica_diagnostico_neoplasia"
    return "NO", ""


def _list_waitlist_values(surgery_rows: list[dict[str, Any]]) -> tuple[str, str, str, str, str]:
    ids = _join_nonempty([row.get("ID LISTA ESPERA QX") for row in surgery_rows])
    tipos = _join_nonempty([row.get("TIPO LISTA ESPERA") for row in surgery_rows])
    fonasa = _join_nonempty(sorted({row.get("LISTA DE ESPERA FONASA") for row in surgery_rows if _safe_str(row.get("LISTA DE ESPERA FONASA"))}))
    procedimientos = _join_nonempty([row.get("INTERVENCION PROPUESTA LISTA ESPERA") for row in surgery_rows])
    possible = "SI" if ids or tipos or "SI" in _norm_text(fonasa) else "NO"
    return possible, ids, tipos, fonasa, procedimientos


def _summarize_surgeries(surgery_rows: list[dict[str, Any]]) -> dict[str, str]:
    if not surgery_rows:
        return {
            "fue_operado_equipo": "NO",
            "numero_cirugias_equipo": "0",
            "fechas_cirugias_equipo": "",
            "cirugias_equipo": "",
            "cirujanos_principales_equipo": "",
            "diagnosticos_quirurgicos_equipo": "",
            "detalle_cirugias_equipo": "",
            "forma_pago_equipo": "",
            "profesionales_equipo_registrados_2025": "",
        }

    sorted_rows = sorted(
        surgery_rows,
        key=lambda row: _parse_dt(row.get("FECHA Y HORA INICIO INTERVENCION")) or datetime.max,
    )
    details = []
    for row in sorted_rows:
        details.append(
            " / ".join(
                part
                for part in [
                    _format_iso_dt(_parse_dt(row.get("FECHA Y HORA INICIO INTERVENCION"))),
                    _safe_str(row.get("INTERVENCION PROPUESTA")),
                    _safe_str(row.get("CIRUJANO")),
                ]
                if part
            )
        )

    return {
        "fue_operado_equipo": "SI",
        "numero_cirugias_equipo": str(len(sorted_rows)),
        "fechas_cirugias_equipo": _join_nonempty(
            [_format_iso_dt(_parse_dt(row.get("FECHA Y HORA INICIO INTERVENCION"))) for row in sorted_rows]
        ),
        "cirugias_equipo": _join_nonempty([row.get("INTERVENCION PROPUESTA") for row in sorted_rows]),
        "cirujanos_principales_equipo": _join_nonempty([row.get("CIRUJANO") for row in sorted_rows]),
        "diagnosticos_quirurgicos_equipo": _join_nonempty(
            [
                _join_nonempty(
                    [
                        row.get("DIAGNOSTICO MANUAL PRE OPERATORIO"),
                        row.get("DIAGNOSTICO PROTOCOLO MANUAL"),
                        row.get("DIAGNOSTICO PROTOCOLO CIE10"),
                    ],
                    sep=" || ",
                )
                for row in sorted_rows
            ]
        ),
        "detalle_cirugias_equipo": _join_nonempty(details),
        "forma_pago_equipo": _join_nonempty(
            sorted({_safe_str(row.get("CLASIFICACION FONASA")) for row in sorted_rows if _safe_str(row.get("CLASIFICACION FONASA"))})
        ),
        "profesionales_equipo_registrados_2025": _join_nonempty(
            sorted({_safe_str(row.get("CIRUJANO")) for row in sorted_rows if _safe_str(row.get("CIRUJANO"))})
        ),
    }


def _build_movement_summary(
    all_rows: list[dict[str, Any]],
    neuro_ing_rows: list[dict[str, Any]],
    neuro_egr_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    services = sorted({_safe_str(row.get("Servicio")) for row in all_rows if _safe_str(row.get("Servicio"))})
    specialties = sorted({_safe_str(row.get("Especialidad")) for row in all_rows if _safe_str(row.get("Especialidad"))})
    neuro_dests = _join_nonempty(sorted({_safe_str(row.get("Destino")) for row in neuro_egr_rows if _safe_str(row.get("Destino"))}))
    first_neuro_ing = min(
        [_parse_dt(row.get("Fecha Ingreso")) for row in neuro_ing_rows if _parse_dt(row.get("Fecha Ingreso"))],
        default=None,
    )
    last_neuro_egr = max(
        [_parse_dt(row.get("Fecha Egreso")) for row in neuro_egr_rows if _parse_dt(row.get("Fecha Egreso"))],
        default=None,
    )
    return {
        "servicios_distintos_hospitalizacion": " | ".join(services),
        "especialidades_registradas_2025": " | ".join(specialties),
        "numero_movimientos_hospital_2025_registrados": str(len(all_rows)),
        "numero_ingresos_equipo_gestioncama": str(len(neuro_ing_rows)),
        "numero_egresos_equipo_gestioncama": str(len(neuro_egr_rows)),
        "fecha_primer_ingreso_equipo": _format_iso_dt(first_neuro_ing),
        "fecha_ultimo_egreso_equipo": _format_iso_dt(last_neuro_egr),
        "destinos_desde_equipo": neuro_dests,
    }


def _build_row_for_cct(
    base_session: requests.Session,
    cct: str,
    surgery_rows: list[dict[str, Any]],
    movement_rows: list[dict[str, Any]],
    extraction_ts: str,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    problems: list[dict[str, str]] = []
    worker_session = _clone_session(base_session)

    neuro_ing_rows = [
        row
        for row in movement_rows
        if row.get("REPORTE_TIPO") == "INGRESO" and _contains_team(row.get("Servicio"))
    ]
    neuro_egr_rows = [
        row
        for row in movement_rows
        if row.get("REPORTE_TIPO") == "EGRESO" and _contains_team(row.get("Servicio"))
    ]
    specialty_neuro_rows = [
        row for row in movement_rows if _contains_team(row.get("Especialidad"))
    ]

    preferred_rut = ""
    preferred_name = ""
    if surgery_rows:
        preferred_rut = _normalize_rut_prefer_dash(surgery_rows[0].get("RUN PACIENTE / DNI PASAPORTE"))
        preferred_name = _safe_str(surgery_rows[0].get("NOMBRE PACIENTE"))
    if not preferred_name and movement_rows:
        preferred_name = _safe_str(movement_rows[0].get("Nombre Paciente"))

    context, ficha_problems = _resolve_ficha_context(worker_session, cct, preferred_rut, extraction_ts)
    for problem in ficha_problems:
        problems.append(
            _build_problem(
                cct,
                preferred_rut,
                _safe_str(problem.get("tipo_problema")),
                _safe_str(problem.get("descripcion_problema")),
                _safe_str(problem.get("accion_realizada")),
                _norm_text(problem.get("requiere_revision_manual")) == "SI",
                _safe_str(problem.get("url_o_referencia_ficha")),
                extraction_ts,
            )
        )

    entry = context.get("entry") or {}
    resolved_rut = _normalize_rut_prefer_dash(entry.get("pcp_rut")) or preferred_rut
    resolved_name = preferred_name or _safe_str(entry.get("pcp_nombre_completo"))

    service_stays = _build_service_stays_from_context(context, movement_rows)
    (
        service_stays_text,
        first_service,
        last_service,
        distinct_service_count,
        passed_critical,
    ) = _summarize_service_stays(service_stays)

    admission_dt, admission_source, discharge_dt, discharge_source, final_state = _build_admission_discharge(cct, context, service_stays)

    if admission_dt and discharge_dt and discharge_dt < admission_dt:
        problems.append(
            _build_problem(
                cct,
                resolved_rut,
                "rango_hospitalizacion_inconsistente",
                "La fecha de egreso calculada es anterior al ingreso.",
                "Se conserva el dato original para revision manual.",
                True,
                _safe_str(context.get("ficha_base_url")),
                extraction_ts,
            )
        )

    movement_summary = _build_movement_summary(movement_rows, neuro_ing_rows, neuro_egr_rows)
    surgery_summary = _summarize_surgeries(surgery_rows)
    wait_possible, wait_ids, wait_types, wait_fonasa, wait_procedures = _list_waitlist_values(surgery_rows)
    oncologic_flag, oncologic_source = _detect_oncologic(surgery_rows, context)

    epicrisis_values = context.get("epicrisis_values") or {}
    fallecimiento_dt = None
    if _safe_str(epicrisis_values.get("fechaFallecimiento")):
        fallecimiento_dt = _parse_dt(
            f"{_safe_str(epicrisis_values.get('fechaFallecimiento'))} "
            f"{_safe_str(epicrisis_values.get('horaFallecimiento'))}".strip()
        ) or _parse_dt(epicrisis_values.get("fechaFallecimiento"))
    fallecio = fallecimiento_dt is not None or "FALLEC" in _norm_text(final_state) or any(
        "FALLEC" in _norm_text(row.get("Destino")) for row in neuro_egr_rows
    )

    inclusion_flags = {
        "incluido_por_ingreso_equipo": _bool_label(bool(neuro_ing_rows)),
        "incluido_por_egreso_equipo": _bool_label(bool(neuro_egr_rows)),
        "incluido_por_cirugia_equipo": _bool_label(bool(surgery_rows)),
        "incluido_por_especialidad_equipo": _bool_label(bool(specialty_neuro_rows)),
    }
    inclusion_reasons = _join_nonempty(
        [
            "ingreso_equipo" if neuro_ing_rows else "",
            "egreso_equipo" if neuro_egr_rows else "",
            "cirugia_equipo" if surgery_rows else "",
            "especialidad_equipo" if specialty_neuro_rows else "",
        ]
    )

    age_text = ""
    if surgery_rows:
        age_text = _safe_str(surgery_rows[0].get("EDAD"))
    age_years = _parse_age_years(age_text)
    observation_bits = []
    if age_text and age_years is None:
        observation_bits.append(f"No se pudo parsear edad desde '{age_text}'")
    if not service_stays:
        observation_bits.append("Sin tabla de estadias de servicio en ficha; se uso fallback de gestioncama si fue posible")
    if not movement_rows:
        observation_bits.append("Sin movimientos gestioncama asociados al CCT")

    row = {
        "rut_paciente": resolved_rut,
        "nombre_paciente": resolved_name,
        "cct_hospitalizacion": _safe_str(cct),
        "cct_id_ficha": _safe_str(context.get("cct_id")),
        "motivos_inclusion_equipo": inclusion_reasons,
        **inclusion_flags,
        "fecha_ingreso_hospitalizacion": _format_iso_date(admission_dt),
        "hora_ingreso_hospitalizacion": _format_iso_time(admission_dt),
        "datetime_ingreso_hospitalizacion": _format_iso_dt(admission_dt),
        "fuente_ingreso_hospitalizacion": admission_source,
        "fecha_egreso_hospitalizacion": _format_iso_date(discharge_dt),
        "hora_egreso_hospitalizacion": _format_iso_time(discharge_dt),
        "datetime_egreso_hospitalizacion": _format_iso_dt(discharge_dt),
        "fuente_egreso_hospitalizacion": discharge_source,
        "estado_egreso_final": final_state,
        "servicio_ingreso_hospitalizacion": first_service,
        "servicio_egreso_hospitalizacion": last_service,
        "duracion_hospitalizacion_horas": _safe_str(round(_hours_between(admission_dt, discharge_dt), 2) if _hours_between(admission_dt, discharge_dt) is not None else ""),
        "duracion_hospitalizacion_dias": _safe_str(round((_hours_between(admission_dt, discharge_dt) or 0) / 24, 3) if _hours_between(admission_dt, discharge_dt) is not None else ""),
        "paso_por_equipo": _bool_label(
            any(_contains_team(stay.get("servicio")) for stay in service_stays) or bool(neuro_ing_rows) or bool(neuro_egr_rows)
        ),
        **movement_summary,
        "numero_servicios_distintos": str(distinct_service_count) if distinct_service_count else "0",
        "estadia_en_cada_servicio": service_stays_text,
        "paso_por_uci_uti": _bool_label(passed_critical),
        **surgery_summary,
        "fallecio_durante_hospitalizacion": _bool_label(fallecio),
        "fecha_hora_fallecimiento": _format_iso_dt(fallecimiento_dt),
        "fue_oncologico": oncologic_flag,
        "fuente_oncologico": oncologic_source,
        "ingreso_por_lista_espera_posible": wait_possible,
        "ids_lista_espera_qx": wait_ids,
        "tipos_lista_espera": wait_types,
        "lista_espera_fonasa": wait_fonasa,
        "intervenciones_lista_espera": wait_procedures,
        "forma_pago_equipo": surgery_summary["forma_pago_equipo"],
        "especialidades_registradas_2025": movement_summary["especialidades_registradas_2025"],
        "profesionales_equipo_registrados_2025": surgery_summary["profesionales_equipo_registrados_2025"],
        "observaciones_extraccion": _join_nonempty(observation_bits),
        "url_referencia_ficha": _safe_str(context.get("ficha_base_url")),
        "fecha_hora_extraccion": extraction_ts,
        "hospitalizaciones_rut_en_cohorte_2025": "",
        "orden_hospitalizacion_rut_2025": "",
    }

    return row, problems


def _sort_and_group_by_rut(df: pd.DataFrame) -> pd.DataFrame:
    prepared = df.copy()
    prepared["_sort_rut"] = prepared["rut_paciente"].fillna("").astype(str)
    prepared["_sort_dt"] = pd.to_datetime(prepared["datetime_ingreso_hospitalizacion"], errors="coerce")
    prepared = prepared.sort_values(["_sort_rut", "_sort_dt", "cct_hospitalizacion"]).reset_index(drop=True)

    counts = prepared.groupby("_sort_rut")["cct_hospitalizacion"].transform("count")
    order = prepared.groupby("_sort_rut").cumcount() + 1
    prepared["hospitalizaciones_rut_en_cohorte_2025"] = counts.astype(str)
    prepared["orden_hospitalizacion_rut_2025"] = order.astype(str)
    prepared = prepared.drop(columns=["_sort_rut", "_sort_dt"])
    return prepared


def run() -> None:
    setup_logging()
    extraction_ts = datetime.now().strftime("%Y-%m-%d %H:%M")
    _announce(f"Starting {TEAM_NAME} hospital cohort builder — {extraction_ts}")
    main_df, problems_df, processed_ccts = _load_resume_state()

    try:
        username, password = _load_credentials()
        session = login(username, password)
        enter_ficha_digital(session)

        surgery_df = _prepare_surgery_source(_load_surgery_source())
        ingresos_raw, egresos_raw = _load_or_download_hospital_reports(session)

        ingresos_df = _prepare_movements(ingresos_raw, "INGRESO")
        egresos_df = _prepare_movements(egresos_raw, "EGRESO")

        surgery_index: dict[str, list[dict[str, Any]]] = {
            cct: group.to_dict(orient="records")
            for cct, group in surgery_df.groupby(surgery_df["CTA CTE"].map(_safe_str))
            if _safe_str(cct)
        }
        all_movements_df = pd.concat([ingresos_df, egresos_df], ignore_index=True)
        movement_index: dict[str, list[dict[str, Any]]] = {
            cct: group.to_dict(orient="records")
            for cct, group in all_movements_df.groupby(all_movements_df["CCT"].map(_safe_str))
            if _safe_str(cct)
        }

        neuro_movement_mask = all_movements_df["Servicio"].map(_contains_team) | all_movements_df["Especialidad"].map(_contains_team)
        neuro_movement_ccts = {
            _safe_str(value)
            for value in all_movements_df.loc[neuro_movement_mask, "CCT"].tolist()
            if _safe_str(value)
        }
        surgery_ccts = {cct for cct in surgery_index if cct}
        cohort_ccts = sorted(neuro_movement_ccts | surgery_ccts)
        if LIMIT_CCTS:
            cohort_ccts = cohort_ccts[:LIMIT_CCTS]

        _announce(
            f"Cohort size: {len(cohort_ccts)} hospitalizations "
            f"({len(surgery_ccts)} with {TEAM_NAME} surgery source; "
            f"{len(neuro_movement_ccts)} with {TEAM_NAME} hospital movements)"
        )

        already_done = len([cct for cct in cohort_ccts if cct in processed_ccts])
        pending_ccts = [cct for cct in cohort_ccts if cct not in processed_ccts]
        if already_done:
            _announce(
                f"Resuming from saved progress: {already_done}/{len(cohort_ccts)} "
                f"({round((already_done / len(cohort_ccts)) * 100, 1)}%) already processed"
            )
        _announce(f"Pending hospitalizations to process: {len(pending_ccts)}")

        failed_ccts: list[dict[str, str]] = []
        if pending_ccts:
            phase_start = time.monotonic()
            with ThreadPoolExecutor(max_workers=max(1, FICHA_WORKERS)) as executor:
                future_map = {
                    executor.submit(
                        _build_row_for_cct,
                        session,
                        cct,
                        surgery_index.get(cct, []),
                        movement_index.get(cct, []),
                        extraction_ts,
                    ): cct
                    for cct in pending_ccts
                }

                completed_since_save = 0
                completed_this_run = 0
                for future in as_completed(future_map):
                    cct = future_map[future]
                    try:
                        row, problems = future.result()
                        main_df = pd.concat([main_df, pd.DataFrame([row], columns=FINAL_COLUMNS)], ignore_index=True)
                        if problems:
                            problems_df = pd.concat(
                                [problems_df, pd.DataFrame(problems, columns=PROBLEM_COLUMNS)],
                                ignore_index=True,
                            )
                        processed_ccts.add(cct)
                        completed_since_save += 1
                        completed_this_run += 1
                        overall_done = len([item for item in cohort_ccts if item in processed_ccts])
                        percent = round((overall_done / len(cohort_ccts)) * 100, 1) if cohort_ccts else 100.0
                        eta_seconds = _eta_from_progress(phase_start, completed_this_run, len(pending_ccts))
                        _announce(
                            f"[cohorte {overall_done}/{len(cohort_ccts)} | {percent}%] "
                            f"CCT {cct} procesado. {_format_eta(eta_seconds)}"
                        )
                        if completed_since_save >= SAVE_EVERY:
                            main_df = _sort_and_group_by_rut(main_df)
                            _save_outputs(main_df[FINAL_COLUMNS], problems_df[PROBLEM_COLUMNS], processed_ccts)
                            completed_since_save = 0
                    except Exception as exc:
                        failed_ccts.append({"cct": cct, "error": str(exc)})
                        problems_df = pd.concat(
                            [
                                problems_df,
                                pd.DataFrame(
                                    [
                                        _build_problem(
                                            cct,
                                            "",
                                            "cct_processing_error",
                                            f"Fallo al procesar hospitalizacion {cct}: {exc}",
                                            "Se registra el error y se continua con el siguiente CCT.",
                                            True,
                                            "",
                                            extraction_ts,
                                        )
                                    ],
                                    columns=PROBLEM_COLUMNS,
                                ),
                            ],
                            ignore_index=True,
                        )
                        main_df = _sort_and_group_by_rut(main_df)
                        _save_outputs(main_df[FINAL_COLUMNS], problems_df[PROBLEM_COLUMNS], processed_ccts)

        main_df = _sort_and_group_by_rut(main_df)
        _save_outputs(main_df[FINAL_COLUMNS], problems_df[PROBLEM_COLUMNS], processed_ccts)

        if failed_ccts:
            FAILED_CCTS_JSON.write_text(json.dumps(failed_ccts, ensure_ascii=True, indent=2), encoding="utf-8")
            _announce(
                f"Finished with {len(failed_ccts)} failed hospitalizations. "
                f"Review {FAILED_CCTS_JSON.name} and {PROBLEMS_CSV.name}."
            )
        else:
            _announce("Finished without CCT-level processing failures.")

        _announce(f"Final Excel: {FINAL_XLSX}")
        _announce(f"Final rows: {len(main_df)}")
    except Exception:
        if not main_df.empty or not problems_df.empty or processed_ccts:
            main_df = _sort_and_group_by_rut(main_df)
            _save_outputs(main_df[FINAL_COLUMNS], problems_df[PROBLEM_COLUMNS], processed_ccts)
            _announce("Crash guard: partial progress saved before exiting.")
        raise


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logging.exception("Script failed: %s", exc)
        raise
