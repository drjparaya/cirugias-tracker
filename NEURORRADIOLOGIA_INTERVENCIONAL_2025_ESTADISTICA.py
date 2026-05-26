#!/usr/bin/env python3
"""
NEURORRADIOLOGIA_INTERVENCIONAL_2025_ESTADISTICA.py
Descarga la produccion quirurgica real desde /pabellon/printXlspabellon
y genera una estadistica 2025 de todas las cirugias del equipo de
NEURORRADIOLOGIA INTERVENCIONAL.
"""
from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
import importlib.util
import json
import logging
import os
import re
import sys
import time
import unicodedata
from datetime import date, timedelta
from io import BytesIO
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup


TEAM_NAME = "NEURORRADIOLOGIA INTERVENCIONAL"
TEAM_ALIASES = (
    "NEURORRADIOLOGIA INTERVENCIONAL",
    "NEURORRADIOLOGIA",
    "RADIOLOGIA INTERVENCIONAL",
)
SURGERY_SHEET_NAME = "cirugias_neurorradiologia_intervencional_2025"
ROLE_COLUMNS = [
    "CIRUJANO",
    "AYUDANTE CIRUJANO 1",
    "AYUDANTE CIRUJANO 2",
    "AYUDANTE CIRUJANO 3",
    "AYUDANTE CIRUJANO 4",
]

LOGIN_URL = "http://10.6.84.181/login"
COOKIE_REFRESH_URL = "http://10.6.84.191/proyectos/gestion_clinica/index.php?id_sector=166"
PRODUCCION_XLS_URL = "http://10.6.84.181/pabellon/printXlspabellon"

START_DATE = date(2025, 1, 1)
END_DATE = date(2025, 12, 31)
END_DATE_STR = END_DATE.strftime("%d/%m/%Y")

BASE_DIR = Path(__file__).resolve().parent
LOG_FILE = BASE_DIR / "neurorradiologia_intervencional_2025_estadistica.log"
FINAL_XLSX = BASE_DIR / "neurorradiologia_intervencional_2025_estadistica.xlsx"
PARTIAL_CSV = BASE_DIR / "neurorradiologia_intervencional_2025_estadistica.partial.csv"
PROGRESS_JSON = BASE_DIR / "neurorradiologia_intervencional_2025_estadistica.progress.json"
FAILED_RANGES_JSON = BASE_DIR / "neurorradiologia_intervencional_2025_estadistica.failed_ranges.json"

MAX_PARALLEL_CHUNKS = 2
REQUEST_TIMEOUT_SECONDS = 120
MIN_SPLIT_RANGE_DAYS = 1
RECENT_ETA_WINDOW = 4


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


def _norm_text(value: object) -> str:
    text = "" if value is None else str(value)
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"\s+", " ", text.strip().upper())
    return text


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
        logging.info("Chunk %s downloaded: %d rows", label, len(df))
        print(f"Chunk {label}: {len(df)} rows downloaded")
        return df
    except Exception as exc:
        last_exc = exc
        logging.warning("Chunk %s failed: %s", label, exc)

    assert last_exc is not None
    if _range_days(start, end) > MIN_SPLIT_RANGE_DAYS:
        (left_start, left_end), (right_start, right_end) = _split_range(start, end)
        _announce(
            f"Chunk {label} was slow; splitting into "
            f"{_range_label(left_start, left_end)} and {_range_label(right_start, right_end)}"
        )
        left_df = _download_chunk(session, left_start, left_end)
        right_df = _download_chunk(session, right_start, right_end)
        return pd.concat([left_df, right_df], ignore_index=True)

    logging.error("Skipping irrecoverable chunk %s after final failure: %s", label, last_exc)
    _announce(f"Skipping irrecoverable chunk {label} after repeated failure: {last_exc}")
    _record_failed_range(start, end, last_exc)
    return pd.DataFrame()


def _prepare_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    work = df.copy()
    work.columns = [str(col).strip() for col in work.columns]
    if "EQUIPO QUIRURGICO" not in work.columns:
        work["EQUIPO QUIRURGICO"] = ""
    for col in ROLE_COLUMNS:
        if col not in work.columns:
            work[col] = ""
    return work


def _filter_neurocirugia(df: pd.DataFrame) -> pd.DataFrame:
    work = _prepare_dataframe(df)
    normalized_aliases = {_norm_text(alias) for alias in TEAM_ALIASES}
    team_mask = work["EQUIPO QUIRURGICO"].fillna("").map(_norm_text).isin(normalized_aliases)
    filtered = work.loc[team_mask].copy()
    return _dedupe_results(filtered)


def _dedupe_results(df: pd.DataFrame) -> pd.DataFrame:
    keys = []
    for col in [
        "FECHA Y HORA INICIO INTERVENCION",
        "CTA CTE",
        "NOMBRE PACIENTE",
        "INTERVENCION PROPUESTA",
    ]:
        if col in df.columns:
            keys.append(col)
    if not keys:
        return df.drop_duplicates().reset_index(drop=True)
    return df.drop_duplicates(subset=keys).reset_index(drop=True)


def _load_saved_results() -> pd.DataFrame:
    source: Path | None = None
    if PARTIAL_CSV.exists():
        source = PARTIAL_CSV
    elif FINAL_XLSX.exists():
        source = FINAL_XLSX

    if source is None:
        return pd.DataFrame()

    try:
        if source.suffix == ".csv":
            return _dedupe_results(pd.read_csv(source))
        return _dedupe_results(pd.read_excel(source, sheet_name=SURGERY_SHEET_NAME))
    except pd.errors.EmptyDataError:
        return pd.DataFrame()
    except ValueError:
        return _dedupe_results(pd.read_excel(source))


def _load_progress() -> tuple[set[str], int]:
    if not PROGRESS_JSON.exists():
        return set(), 0
    try:
        payload = json.loads(PROGRESS_JSON.read_text(encoding="utf-8"))
        labels = {str(label) for label in payload.get("saved_chunk_labels", [])}
        scanned_rows = int(payload.get("scanned_rows", 0))
        return labels, scanned_rows
    except Exception:
        return set(), 0


def _write_progress_file(saved_chunk_labels: set[str], saved_results: pd.DataFrame, scanned_rows: int) -> None:
    payload = {
        "saved_chunk_labels": sorted(saved_chunk_labels),
        "saved_matches": int(len(saved_results)),
        "scanned_rows": int(scanned_rows),
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    PROGRESS_JSON.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2),
        encoding="utf-8",
    )


def _resume_state(
    chunks: list[tuple[date, date]]
) -> tuple[pd.DataFrame, list[tuple[date, date]], set[str], int]:
    saved_results = _load_saved_results()
    saved_chunk_labels, scanned_rows = _load_progress()
    if not saved_chunk_labels:
        return saved_results, chunks, set(), scanned_rows

    pending_chunks = [
        (chunk_start, chunk_end)
        for chunk_start, chunk_end in chunks
        if _range_label(chunk_start, chunk_end) not in saved_chunk_labels
    ]
    if len(pending_chunks) == len(chunks):
        return saved_results, chunks, set(), scanned_rows

    return saved_results, pending_chunks, saved_chunk_labels, scanned_rows


def _build_resumen(df: pd.DataFrame, scanned_rows: int) -> pd.DataFrame:
    fechas = pd.to_datetime(
        df.get("FECHA Y HORA INICIO INTERVENCION", pd.Series(dtype="object")),
        dayfirst=True,
        errors="coerce",
    )
    metrics = [
        ("Equipo", TEAM_NAME),
        ("Periodo", "2025"),
        ("Cirugias equipo 2025", len(df)),
        ("Rows escaneadas en printXlspabellon", scanned_rows),
        ("Pacientes unicos", int(df.get("CTA CTE", pd.Series(dtype="object")).astype(str).nunique())),
        ("Cirujanos principales unicos", int(df.get("CIRUJANO", pd.Series(dtype="object")).fillna("").replace("", pd.NA).dropna().nunique())),
        ("Procedimientos unicos", int(df.get("INTERVENCION PROPUESTA", pd.Series(dtype="object")).fillna("").replace("", pd.NA).dropna().nunique())),
        ("Primer caso", fechas.min().strftime("%d/%m/%Y %H:%M") if not fechas.dropna().empty else ""),
        ("Ultimo caso", fechas.max().strftime("%d/%m/%Y %H:%M") if not fechas.dropna().empty else ""),
        ("Rangos omitidos por error", _failed_ranges_count()),
    ]
    return pd.DataFrame(metrics, columns=["METRICA", "VALOR"])


def _failed_ranges_count() -> int:
    if not FAILED_RANGES_JSON.exists():
        return 0
    try:
        return len(json.loads(FAILED_RANGES_JSON.read_text(encoding="utf-8")))
    except Exception:
        return 0


def _monthly_summary(df: pd.DataFrame) -> pd.DataFrame:
    fechas = pd.to_datetime(
        df.get("FECHA Y HORA INICIO INTERVENCION", pd.Series(dtype="object")),
        dayfirst=True,
        errors="coerce",
    )
    summary = (
        pd.DataFrame({"MES": fechas.dt.strftime("%Y-%m")})
        .dropna()
        .value_counts()
        .rename("CIRUGIAS")
        .reset_index()
        .sort_values("MES")
        .reset_index(drop=True)
    )
    return summary


def _lead_surgeon_summary(df: pd.DataFrame) -> pd.DataFrame:
    if "CIRUJANO" not in df.columns:
        return pd.DataFrame(columns=["CIRUJANO", "CIRUGIAS"])
    summary = (
        df["CIRUJANO"]
        .fillna("")
        .replace("", pd.NA)
        .dropna()
        .value_counts()
        .rename_axis("CIRUJANO")
        .reset_index(name="CIRUGIAS")
    )
    return summary


def _procedure_summary(df: pd.DataFrame) -> pd.DataFrame:
    if "INTERVENCION PROPUESTA" not in df.columns:
        return pd.DataFrame(columns=["INTERVENCION PROPUESTA", "CIRUGIAS"])
    summary = (
        df["INTERVENCION PROPUESTA"]
        .fillna("")
        .replace("", pd.NA)
        .dropna()
        .value_counts()
        .rename_axis("INTERVENCION PROPUESTA")
        .reset_index(name="CIRUGIAS")
    )
    return summary


def _team_participation_summary(df: pd.DataFrame) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    surgery_key = df.get("PROTOCOLO QX", pd.Series(range(len(df)), index=df.index)).fillna("").astype(str)
    for role_col in ROLE_COLUMNS:
        if role_col not in df.columns:
            continue
        role_values = df[role_col].fillna("").astype(str)
        for idx, value in role_values.items():
            name = value.strip()
            if not name:
                continue
            rows.append(
                {
                    "INTEGRANTE": name,
                    "ROL": role_col,
                    "SURGERY_KEY": surgery_key.loc[idx] if idx in surgery_key.index else str(idx),
                }
            )
    if not rows:
        return pd.DataFrame(columns=["INTEGRANTE", "PARTICIPACIONES", "CIRUGIAS_UNICAS"])

    expanded = pd.DataFrame(rows)
    summary = (
        expanded.groupby("INTEGRANTE")
        .agg(
            PARTICIPACIONES=("ROL", "count"),
            CIRUGIAS_UNICAS=("SURGERY_KEY", "nunique"),
            COMO_CIRUJANO=("ROL", lambda s: int((s == "CIRUJANO").sum())),
            COMO_AY1=("ROL", lambda s: int((s == "AYUDANTE CIRUJANO 1").sum())),
            COMO_AY2=("ROL", lambda s: int((s == "AYUDANTE CIRUJANO 2").sum())),
            COMO_AY3=("ROL", lambda s: int((s == "AYUDANTE CIRUJANO 3").sum())),
            COMO_AY4=("ROL", lambda s: int((s == "AYUDANTE CIRUJANO 4").sum())),
        )
        .reset_index()
        .sort_values(["PARTICIPACIONES", "INTEGRANTE"], ascending=[False, True])
        .reset_index(drop=True)
    )
    return summary


def _clean_export_df(df: pd.DataFrame) -> pd.DataFrame:
    export_df = df.copy()
    if "FECHA Y HORA INICIO INTERVENCION" in export_df.columns:
        parsed = pd.to_datetime(export_df["FECHA Y HORA INICIO INTERVENCION"], dayfirst=True, errors="coerce")
        export_df.insert(0, "MES", parsed.dt.strftime("%Y-%m").fillna(""))
    return export_df


def _export_workbook(df: pd.DataFrame, scanned_rows: int) -> None:
    cleaned = _clean_export_df(df)
    cleaned.to_csv(PARTIAL_CSV, index=False)
    logging.info("Partial CSV saved → %s", PARTIAL_CSV)

    resumen = _build_resumen(cleaned, scanned_rows)
    mensual = _monthly_summary(cleaned)
    cirujanos = _lead_surgeon_summary(cleaned)
    procedimientos = _procedure_summary(cleaned)
    equipo = _team_participation_summary(cleaned)

    with pd.ExcelWriter(FINAL_XLSX) as writer:
        resumen.to_excel(writer, sheet_name="resumen", index=False)
        cleaned.to_excel(writer, sheet_name=SURGERY_SHEET_NAME, index=False)
        mensual.to_excel(writer, sheet_name="mensual", index=False)
        cirujanos.to_excel(writer, sheet_name="cirujano_principal", index=False)
        procedimientos.to_excel(writer, sheet_name="procedimientos", index=False)
        equipo.to_excel(writer, sheet_name="participaciones_equipo", index=False)

    logging.info("Workbook saved → %s", FINAL_XLSX)


def _process_chunk(session: requests.Session, start: date, end: date) -> tuple[str, int, pd.DataFrame, float]:
    label = _range_label(start, end)
    worker_session = _clone_session(session)
    started = time.time()
    raw_df = _download_chunk(worker_session, start, end)
    filtered = _filter_neurocirugia(raw_df)
    return label, len(raw_df), filtered, time.time() - started


def run_report(session: requests.Session) -> tuple[pd.DataFrame, int]:
    chunks = _month_chunks(START_DATE, END_DATE)
    seed_results, chunks_to_run, saved_chunk_labels, saved_rows_scanned = _resume_state(chunks)
    if not chunks_to_run and not seed_results.empty:
        logging.info("Nothing left to download; using saved partial results.")
        return seed_results, saved_rows_scanned

    filtered_frames: list[pd.DataFrame] = [seed_results] if not seed_results.empty else []
    total_chunks = len(chunks)
    completed_base = len(saved_chunk_labels)
    completed_labels = set(saved_chunk_labels)
    total_rows_scanned = saved_rows_scanned
    started = time.time()
    recent_durations: deque[float] = deque(maxlen=RECENT_ETA_WINDOW)

    logging.info(
        "Downloading %s chunks from %s to %s with %d parallel workers",
        TEAM_NAME,
        START_DATE, END_DATE, MAX_PARALLEL_CHUNKS,
    )
    print(f"Running with {MAX_PARALLEL_CHUNKS} parallel workers...")
    if completed_base:
        _announce(
            f"Resuming from partial save: {len(seed_results)} cirugias ya guardadas, "
            f"saltando {completed_base} chunks ya consolidados."
        )

    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_CHUNKS) as executor:
        future_map = {
            executor.submit(_process_chunk, session, chunk_start, chunk_end): (chunk_start, chunk_end)
            for chunk_start, chunk_end in chunks_to_run
        }

        for completed, future in enumerate(as_completed(future_map), start=completed_base + 1):
            label, raw_count, filtered_df, chunk_duration = future.result()
            completed_labels.add(label)
            total_rows_scanned += raw_count
            if not filtered_df.empty:
                filtered_frames.append(filtered_df)
            recent_durations.append(chunk_duration)

            partial = _dedupe_results(pd.concat(filtered_frames, ignore_index=True)) if filtered_frames else pd.DataFrame()
            _write_progress_file(completed_labels, partial, total_rows_scanned)
            _export_workbook(partial, total_rows_scanned)

            elapsed = time.time() - started
            avg_per_chunk = (
                sum(recent_durations) / len(recent_durations)
                if recent_durations else
                elapsed / max(completed - completed_base, 1)
            )
            remaining = total_chunks - completed
            eta_min = (avg_per_chunk * remaining) / 60 if remaining else 0

            logging.info(
                "Completed %d/%d chunks (%s). %s surgeries so far: %d. ETA %.1f min",
                completed, total_chunks, label, TEAM_NAME, len(partial), eta_min,
            )
            _announce(
                f"[{completed}/{total_chunks}] {label}: +{len(filtered_df)} cirugias de {TEAM_NAME}. "
                f"Acumulado: {len(partial)}. ETA ~{eta_min:.1f} min"
            )

    if filtered_frames:
        final_df = _dedupe_results(pd.concat(filtered_frames, ignore_index=True))
    else:
        final_df = pd.DataFrame()

    _write_progress_file(completed_labels, final_df, total_rows_scanned)
    if not final_df.empty:
        _export_workbook(final_df, total_rows_scanned)
    return final_df, total_rows_scanned


def print_summary(results: pd.DataFrame, total_rows_scanned: int) -> None:
    print("\n" + "=" * 64)
    print(f"RESUMEN {TEAM_NAME} 2025")
    print("=" * 64)
    print(f"Rows scanned (printXlspabellon): {total_rows_scanned}")
    print(f"Total cirugias {TEAM_NAME:<24}: {len(results)}")

    if results.empty:
        print("=" * 64)
        return

    mensual = _monthly_summary(results)
    print("\nBy month:")
    for _, row in mensual.iterrows():
        print(f"  {row['MES']}: {row['CIRUGIAS']}")

    cirujanos = _lead_surgeon_summary(results).head(10)
    print("\nTop lead surgeons:")
    for _, row in cirujanos.iterrows():
        print(f"  {int(row['CIRUGIAS']):3d}  {row['CIRUJANO']}")

    print("=" * 64)


def main() -> None:
    setup_logging()
    print(f"Starting {TEAM_NAME} 2025 statistics — corte {END_DATE_STR}")
    logging.info("Starting %s 2025 statistics — corte %s", TEAM_NAME, END_DATE_STR)

    username, password = _load_credentials()
    session = login(username, password)
    results, total_rows_scanned = run_report(session)

    print_summary(results, total_rows_scanned)
    print(f"\nDONE. {len(results)} cirugias exportadas a {FINAL_XLSX.name}")
    logging.info("DONE. Exported %d %s surgeries.", len(results), TEAM_NAME)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        logging.exception("Script failed: %s", exc)
        raise
