#!/usr/bin/env python3
"""
CIRUGIAS_TRACKER.py
Downloads surgical production exports from /pabellon/printXlspabellon and
finds every surgery where a configured clinician appears as surgeon or
assistant from 01/04/2022 to today.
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

# ── Identity ───────────────────────────────────────────────────────────────────
MY_NAME = os.environ.get("CIRUGIAS_TRACKER_NAME", "").strip()
MY_RUT = os.environ.get("CIRUGIAS_TRACKER_RUT", "").strip()

ROLE_COLUMNS = [
    ("CIRUJANO", "CIRUJANO"),
    ("AYUDANTE CIRUJANO 1", "AYUDANTE CIRUJANO 1"),
    ("AYUDANTE CIRUJANO 2", "AYUDANTE CIRUJANO 2"),
    ("AYUDANTE CIRUJANO 3", "AYUDANTE CIRUJANO 3"),
    ("AYUDANTE CIRUJANO 4", "AYUDANTE CIRUJANO 4"),
]

# ── URLs ───────────────────────────────────────────────────────────────────────
LOGIN_URL = "http://10.6.84.181/login"
COOKIE_REFRESH_URL = "http://10.6.84.191/proyectos/gestion_clinica/index.php?id_sector=166"
PRODUCCION_XLS_URL = "http://10.6.84.181/pabellon/printXlspabellon"

# ── Dates ──────────────────────────────────────────────────────────────────────
START_DATE = date(2022, 4, 1)
TODAY = date.today()
TODAY_STR = TODAY.strftime("%d/%m/%Y")

# ── Output paths ───────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).resolve().parent
LOG_FILE = BASE_DIR / "cirugias_tracker.log"
RAW_CSV = BASE_DIR / "produccionqx_raw.csv"
FINAL_XLSX = BASE_DIR / "mis_cirugias_2022_2026.xlsx"
PARTIAL_CSV = BASE_DIR / "mis_cirugias_2022_2026.partial.csv"
PROGRESS_JSON = BASE_DIR / "cirugias_tracker_progress.json"
FAILED_RANGES_JSON = BASE_DIR / "cirugias_tracker_failed_ranges.json"
MAX_PARALLEL_CHUNKS = 3
SAVE_EVERY_N_CHUNKS = 5
REQUEST_TIMEOUT_SECONDS = 120
MIN_SPLIT_RANGE_DAYS = 1
RECENT_ETA_WINDOW = 5


# ── Logging ────────────────────────────────────────────────────────────────────
def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(LOG_FILE, encoding="utf-8"),
        ],
    )


# ── Credentials ────────────────────────────────────────────────────────────────
def _load_credentials() -> tuple[str, str]:
    """Load credentials from CENSO AUTOMATICO 6.0.py, then .env / env vars."""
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
            k, v = line.split("=", 1)
            dotenv[k.strip()] = v.strip().strip('"').strip("'")

    username = os.environ.get("CENSO_USERNAME") or dotenv.get("CENSO_USERNAME") or MY_RUT
    password = os.environ.get("CENSO_PASSWORD") or dotenv.get("CENSO_PASSWORD")
    if not username or not password:
        raise RuntimeError(
            "Missing credentials. Define CENSO_USERNAME and CENSO_PASSWORD in the environment or .env"
        )
    return username, password


# ── Authentication ─────────────────────────────────────────────────────────────
def login(username: str, password: str) -> requests.Session:
    session = requests.Session()

    resp = session.get(LOGIN_URL, timeout=30)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.content, "html.parser")
    csrf_input = soup.find("input", {"name": "_token"})
    if not csrf_input or not csrf_input.get("value"):
        raise Exception("Login failed — could not find CSRF token")

    payload = {
        "usu_login": username,
        "usu_password": password,
        "_token": csrf_input["value"],
    }
    login_resp = session.post(LOGIN_URL, data=payload, allow_redirects=True, timeout=30)
    login_resp.raise_for_status()
    if "/login" in login_resp.url:
        raise Exception("Login failed — check credentials")
    logging.info("Login successful")

    session.get(COOKIE_REFRESH_URL, timeout=30)
    logging.info("Session cookie refreshed")
    return session


# ── Helpers ────────────────────────────────────────────────────────────────────
def _norm_text(value: object) -> str:
    text = "" if value is None else str(value)
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"\s+", " ", text.strip().upper())
    return text


def _norm_rut(value: object) -> str:
    text = _norm_text(value).replace(".", "").replace("-", "")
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
    """Create a lightweight worker session with the same auth cookies/headers."""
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


def _download_chunk(session: requests.Session, start: date, end: date, retries: int = 1) -> pd.DataFrame:
    params = {
        "inicio": start.strftime("%d/%m/%Y"),
        "fin": end.strftime("%d/%m/%Y"),
        "rut": "",
    }
    label = _range_label(start, end)
    last_exc: Exception | None = None

    for attempt in range(1, retries + 1):
        try:
            resp = session.get(PRODUCCION_XLS_URL, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
            resp.raise_for_status()
            content_type = resp.headers.get("Content-Type", "")
            if "excel" not in content_type and not resp.content.startswith(b"PK"):
                raise ValueError(
                    f"Unexpected response for {params['inicio']}–{params['fin']}: {content_type}"
                )
            df = pd.read_excel(BytesIO(resp.content))
            logging.info(
                "Chunk %s–%s downloaded: %d rows",
                params["inicio"], params["fin"], len(df)
            )
            print(f"Chunk {params['inicio']}–{params['fin']}: {len(df)} rows downloaded")
            return df
        except Exception as exc:
            last_exc = exc
            logging.warning(
                "Chunk %s–%s attempt %d/%d failed: %s",
                params["inicio"], params["fin"], attempt, retries, exc
            )
            if attempt < retries:
                time.sleep(2)

    assert last_exc is not None
    if _range_days(start, end) > MIN_SPLIT_RANGE_DAYS:
        (left_start, left_end), (right_start, right_end) = _split_range(start, end)
        logging.info(
            "Splitting slow chunk %s into %s and %s",
            label,
            _range_label(left_start, left_end),
            _range_label(right_start, right_end),
        )
        print(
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

    for col, _ in ROLE_COLUMNS:
        if col not in work.columns:
            work[col] = ""

    if "RUN CIRUJANO" not in work.columns:
        work["RUN CIRUJANO"] = ""

    work["_MATCH_ROLE"] = ""
    work["_MATCH_FIELD"] = ""
    work["_MATCH_VALUE"] = ""

    target_name = _norm_text(MY_NAME)
    target_rut = _norm_rut(MY_RUT)

    cirujano_name = work["CIRUJANO"].fillna("").map(_norm_text)
    cirujano_rut = work["RUN CIRUJANO"].fillna("").map(_norm_rut)

    surgeon_name_mask = cirujano_name == target_name
    if surgeon_name_mask.any():
        work.loc[surgeon_name_mask, "_MATCH_ROLE"] = "CIRUJANO"
        work.loc[surgeon_name_mask, "_MATCH_FIELD"] = "CIRUJANO"
        work.loc[surgeon_name_mask, "_MATCH_VALUE"] = work.loc[surgeon_name_mask, "CIRUJANO"]

    surgeon_rut_mask = (work["_MATCH_ROLE"] == "") & (cirujano_rut == target_rut)
    if surgeon_rut_mask.any():
        work.loc[surgeon_rut_mask, "_MATCH_ROLE"] = "CIRUJANO"
        work.loc[surgeon_rut_mask, "_MATCH_FIELD"] = "RUN CIRUJANO"
        work.loc[surgeon_rut_mask, "_MATCH_VALUE"] = work.loc[surgeon_rut_mask, "RUN CIRUJANO"]

    for col, role in ROLE_COLUMNS[1:]:
        unmatched_mask = work["_MATCH_ROLE"] == ""
        if not unmatched_mask.any():
            break
        assistant_mask = unmatched_mask & (work[col].fillna("").map(_norm_text) == target_name)
        if assistant_mask.any():
            work.loc[assistant_mask, "_MATCH_ROLE"] = role
            work.loc[assistant_mask, "_MATCH_FIELD"] = col
            work.loc[assistant_mask, "_MATCH_VALUE"] = work.loc[assistant_mask, col]

    return work


def _dedupe_results(df: pd.DataFrame) -> pd.DataFrame:
    keys: list[str] = []
    for col in [
        "FECHA Y HORA INICIO INTERVENCION",
        "CTA CTE",
        "NOMBRE PACIENTE",
        "INTERVENCION PROPUESTA",
        "_MATCH_ROLE",
    ]:
        if col in df.columns:
            keys.append(col)

    if not keys:
        return df.drop_duplicates().reset_index(drop=True)
    return df.drop_duplicates(subset=keys).reset_index(drop=True)


def _role_summary(df: pd.DataFrame) -> dict[str, int]:
    if df.empty:
        return {}
    counts = df["_MATCH_ROLE"].value_counts().to_dict()
    return {str(role): int(count) for role, count in counts.items()}


def _didactic_progress_message(
    chunk_label: str,
    chunk_matches: pd.DataFrame,
    cumulative_matches: pd.DataFrame,
    completed: int,
    total_chunks: int,
    eta_min: float,
) -> str:
    chunk_total = len(chunk_matches)
    cumulative_total = len(cumulative_matches)
    chunk_roles = _role_summary(chunk_matches)
    cumulative_roles = _role_summary(cumulative_matches)

    chunk_cirujano = chunk_roles.get("CIRUJANO", 0)
    chunk_ayudante = chunk_total - chunk_cirujano
    total_cirujano = cumulative_roles.get("CIRUJANO", 0)
    total_ayudante = cumulative_total - total_cirujano

    return (
        f"[{completed}/{total_chunks}] {chunk_label}: +{chunk_total} cirugias tuyas "
        f"({chunk_cirujano} como CIRUJANO, {chunk_ayudante} como AYUDANTE). "
        f"Acumulado: {cumulative_total} "
        f"({total_cirujano} como CIRUJANO, {total_ayudante} como AYUDANTE). "
        f"ETA ~{eta_min:.1f} min"
    )


def _announce(message: str) -> None:
    print(message)
    logging.info(message)


def _load_saved_matches() -> pd.DataFrame:
    source: Path | None = None
    if PARTIAL_CSV.exists():
        source = PARTIAL_CSV
    elif FINAL_XLSX.exists():
        source = FINAL_XLSX

    if source is None:
        return pd.DataFrame()

    try:
        if source.suffix == ".csv":
            saved = pd.read_csv(source)
        else:
            saved = pd.read_excel(source)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()
    rename_map = {
        "ROL": "_MATCH_ROLE",
        "CAMPO_COINCIDENCIA": "_MATCH_FIELD",
        "VALOR_COINCIDENCIA": "_MATCH_VALUE",
    }
    saved = saved.rename(columns=rename_map)
    for internal_col in ["_MATCH_ROLE", "_MATCH_FIELD", "_MATCH_VALUE"]:
        if internal_col not in saved.columns:
            saved[internal_col] = ""
    return _dedupe_results(saved)


def _infer_saved_chunk_labels_from_log() -> set[str]:
    if PROGRESS_JSON.exists():
        try:
            payload = json.loads(PROGRESS_JSON.read_text(encoding="utf-8"))
            labels = payload.get("saved_chunk_labels", [])
            if labels:
                return {str(label) for label in labels}
        except Exception:
            pass

    if not LOG_FILE.exists():
        return set()

    lines = LOG_FILE.read_text(encoding="utf-8", errors="ignore").splitlines()
    start_indexes = [idx for idx, line in enumerate(lines) if "Starting surgery tracker for" in line]
    if not start_indexes:
        return set()

    run_lines = lines[start_indexes[-1]:]
    partial_indexes = [idx for idx, line in enumerate(run_lines) if "Partial results saved" in line]
    if not partial_indexes:
        return set()

    saved_labels: set[str] = set()
    pattern = re.compile(r"Completed \d+/\d+ chunks \((.+?)\)\. Matches so far:")
    for line in run_lines[:partial_indexes[-1] + 1]:
        match = pattern.search(line)
        if match:
            saved_labels.add(match.group(1))
    return saved_labels


def _write_progress_file(saved_chunk_labels: set[str], saved_matches: pd.DataFrame) -> None:
    payload = {
        "saved_chunk_labels": sorted(saved_chunk_labels),
        "saved_matches": int(len(saved_matches)),
        "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    PROGRESS_JSON.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2),
        encoding="utf-8",
    )


def _resume_state(
    chunks: list[tuple[date, date]]
) -> tuple[pd.DataFrame, list[tuple[date, date]], set[str]]:
    saved_matches = _load_saved_matches()
    saved_chunk_labels = _infer_saved_chunk_labels_from_log()
    if not saved_chunk_labels:
        return saved_matches, chunks, set()

    pending_chunks = [
        (chunk_start, chunk_end)
        for chunk_start, chunk_end in chunks
        if _range_label(chunk_start, chunk_end) not in saved_chunk_labels
    ]
    if len(pending_chunks) == len(chunks):
        return saved_matches, chunks, set()

    return saved_matches, pending_chunks, saved_chunk_labels


def _export_matches(df: pd.DataFrame) -> None:
    if df.empty:
        return
    try:
        export_df = _finalize_export_df(df)
        export_df.to_csv(PARTIAL_CSV, index=False)
        logging.info("Partial CSV saved → %s", PARTIAL_CSV)
        export_df.to_excel(FINAL_XLSX, index=False)
        logging.info("Partial results saved → %s", FINAL_XLSX)
    except Exception as exc:
        logging.exception("Partial export failed (%s).", exc)


def _finalize_export_df(df: pd.DataFrame) -> pd.DataFrame:
    export_df = df.copy()
    rename_map = {
        "_MATCH_ROLE": "ROL",
        "_MATCH_FIELD": "CAMPO_COINCIDENCIA",
        "_MATCH_VALUE": "VALOR_COINCIDENCIA",
    }
    export_df = export_df.rename(columns=rename_map)

    trailing_cols = ["ROL", "CAMPO_COINCIDENCIA", "VALOR_COINCIDENCIA"]
    leading_cols = [col for col in export_df.columns if col not in trailing_cols]
    ordered_cols = leading_cols + [col for col in trailing_cols if col in export_df.columns]
    return export_df.loc[:, ordered_cols]


def _process_chunk(
    session: requests.Session, start: date, end: date
) -> tuple[str, pd.DataFrame, pd.DataFrame, float]:
    label = _range_label(start, end)
    worker_session = _clone_session(session)
    started = time.time()
    raw_df = _download_chunk(worker_session, start, end)
    prepared = _prepare_dataframe(raw_df)
    filtered = prepared[prepared["_MATCH_ROLE"] != ""].copy()
    filtered = _dedupe_results(filtered)
    return label, raw_df, filtered, time.time() - started


# ── Main workflow ──────────────────────────────────────────────────────────────
def run_tracker(session: requests.Session) -> tuple[pd.DataFrame, int]:
    chunks = _month_chunks(START_DATE, TODAY)
    seed_matches, chunks_to_run, saved_chunk_labels = _resume_state(chunks)
    if not chunks_to_run and not seed_matches.empty:
        logging.info("Nothing left to download; using saved partial results.")
        return _finalize_export_df(seed_matches), 0

    raw_frames: list[pd.DataFrame] = []
    filtered_frames: list[pd.DataFrame] = [seed_matches] if not seed_matches.empty else []
    total_chunks = len(chunks)
    completed_base = len(saved_chunk_labels)
    completed_labels = set(saved_chunk_labels)
    started = time.time()
    recent_durations: deque[float] = deque(maxlen=RECENT_ETA_WINDOW)

    logging.info(
        "Downloading production chunks from %s to %s with %d parallel workers",
        START_DATE, TODAY, MAX_PARALLEL_CHUNKS
    )
    print(f"Running with {MAX_PARALLEL_CHUNKS} parallel workers...")
    if completed_base:
        _announce(
            f"Resuming from partial save: {len(seed_matches)} cirugias ya guardadas, "
            f"saltando {completed_base} chunks ya consolidados."
        )

    with ThreadPoolExecutor(max_workers=MAX_PARALLEL_CHUNKS) as executor:
        future_map = {
            executor.submit(_process_chunk, session, chunk_start, chunk_end): (chunk_start, chunk_end)
            for chunk_start, chunk_end in chunks_to_run
        }

        for completed, future in enumerate(as_completed(future_map), start=completed_base + 1):
            label, raw_df, filtered_df, chunk_duration = future.result()
            completed_labels.add(label)
            raw_frames.append(raw_df)
            if not filtered_df.empty:
                filtered_frames.append(filtered_df)
            recent_durations.append(chunk_duration)

            elapsed = time.time() - started
            avg_per_chunk = (
                sum(recent_durations) / len(recent_durations)
                if recent_durations else
                elapsed / max(completed - completed_base, 1)
            )
            remaining = total_chunks - completed
            eta_min = (avg_per_chunk * remaining) / 60 if remaining else 0
            matches_so_far = len(_dedupe_results(pd.concat(filtered_frames, ignore_index=True)))

            logging.info(
                "Completed %d/%d chunks (%s). Matches so far: %d. ETA %.1f min",
                completed, total_chunks, label, matches_so_far, eta_min
            )

            partial = _dedupe_results(pd.concat(filtered_frames, ignore_index=True)) if filtered_frames else pd.DataFrame()
            _write_progress_file(completed_labels, partial)
            _export_matches(partial)

            if filtered_frames:
                _announce(
                    _didactic_progress_message(
                        label,
                        filtered_df,
                        partial,
                        completed,
                        total_chunks,
                        eta_min,
                    )
                )
            else:
                _announce(
                    f"[{completed}/{total_chunks}] {label}: sin coincidencias tuyas en este tramo. "
                    f"ETA ~{eta_min:.1f} min"
                )

    if not raw_frames:
        return pd.DataFrame(), 0

    raw_df = pd.concat(raw_frames, ignore_index=True)
    raw_df.to_csv(RAW_CSV, index=False)
    logging.info("Combined raw production export saved → %s", RAW_CSV)

    if filtered_frames:
        filtered = pd.concat(filtered_frames, ignore_index=True)
        filtered = _dedupe_results(filtered)
    else:
        filtered = pd.DataFrame()

    if not filtered.empty:
        filtered = _finalize_export_df(filtered)
        _write_progress_file(completed_labels, filtered)

    return filtered, len(raw_df)


# ── Summary ───────────────────────────────────────────────────────────────────
def print_summary(results: pd.DataFrame, total_rows: int) -> None:
    print("\n" + "=" * 64)
    print("RESUMEN / SUMMARY")
    print("=" * 64)
    print(f"Rows scanned (printXlspabellon): {total_rows}")
    print(f"Total surgeries found         : {len(results)}")

    if results.empty:
        print("=" * 64)
        return

    fechas = results.get("FECHA Y HORA INICIO INTERVENCION", pd.Series(dtype="object")).astype(str)
    years = fechas.str.extract(r"(\d{4})", expand=False).fillna("?")

    print("\nBy year:")
    for year, count in years.value_counts().sort_index().items():
        print(f"  {year}: {count}")

    print("\nBy role:")
    for role, count in results["ROL"].value_counts().items():
        print(f"  {role}: {count}")

    if "INTERVENCION PROPUESTA" in results.columns:
        print("\nTop 10 procedures:")
        for proc, count in results["INTERVENCION PROPUESTA"].fillna("").value_counts().head(10).items():
            print(f"  {count:3d}  {proc}")

    print("=" * 64)


# ── Main ──────────────────────────────────────────────────────────────────────
def main() -> None:
    if not MY_NAME or not MY_RUT:
        raise RuntimeError(
            "Missing target clinician identity. Define CIRUGIAS_TRACKER_NAME and "
            "CIRUGIAS_TRACKER_RUT in the environment or .env"
        )
    setup_logging()
    print(f"Starting surgery tracker for {MY_NAME} — {TODAY_STR}")
    logging.info("Starting surgery tracker for %s — %s", MY_NAME, TODAY_STR)

    username, password = _load_credentials()
    session = login(username, password)

    results, total_rows = run_tracker(session)

    if not results.empty:
        results.to_excel(FINAL_XLSX, index=False)
        logging.info("Saved %d surgeries → %s", len(results), FINAL_XLSX)

    print_summary(results, total_rows)
    print(f"\nDONE. Found {len(results)} surgeries. Results saved to {FINAL_XLSX.name}")
    logging.info("DONE. Found %d surgeries.", len(results))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        logging.exception("Script failed: %s", exc)
        raise
