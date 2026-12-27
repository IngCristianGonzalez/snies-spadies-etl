"""Robust readers for the location dimensions (departamento y municipio).

Mirrors the ``read_dim_tiempo`` pattern (feature 016): the sheet name is never
a contract, headers may appear after preamble rows, hispanic aliases are
accepted, and every omitted row is logged with its source row and reason.

Grano: one row per ``codigo_departamento`` / one row per
``codigo_municipio``. Codes are kept as text (significant zeros preserved);
``departamento_id`` is preserved verbatim and only reported (R12), never
reinterpreted against business codes.

No database access: these functions are pure readers returning a canonical
``DataFrame`` plus structured metrics.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from etl.exceptions import DimensionUbicacionReadError

DEPTO_OUTPUT_COLUMNS = ["codigo_departamento", "nombre"]
MPIO_OUTPUT_COLUMNS = ["codigo_municipio", "nombre", "departamento_id"]

DEPTO_ALIASES: dict[str, str] = {
    "codigo_departamento": "codigo_departamento",
    "cod_departamento": "codigo_departamento",
    "codigo_dpto": "codigo_departamento",
    "cod_dpto": "codigo_departamento",
    "codigo_dane_departamento": "codigo_departamento",
    "departamento": "codigo_departamento",
    "nombre": "nombre",
    "nom_depto": "nombre",
    "descripcion": "nombre",
}

MPIO_ALIASES: dict[str, str] = {
    "codigo_municipio": "codigo_municipio",
    "cod_municipio": "codigo_municipio",
    "codigo_mpio": "codigo_municipio",
    "cod_mpio": "codigo_municipio",
    "codigo_dane_municipio": "codigo_municipio",
    "municipio": "codigo_municipio",
    "nombre": "nombre",
    "nom_mpio": "nombre",
    "descripcion": "nombre",
    "departamento_id": "departamento_id",
    "codigo_departamento": "departamento_id",
    "cod_departamento": "departamento_id",
    "id_departamento": "departamento_id",
    "dpto_id": "departamento_id",
}

# Columns rendered UPPER + strip; every other canonical column is verbatim text.
UPPER_COLUMNS = frozenset({"nombre"})


@dataclass(frozen=True)
class UbicacionReadMetrics:
    """Structured counts for one location-dimension read (no logs parsing)."""

    dimension: str
    source_path: str
    sheet: str
    input_rows: int
    output_rows: int
    omitted_empty: int
    omitted_invalid: int
    duplicates: int
    distinct_departamento_id: tuple[str, ...] = ()
    rows_per_departamento_id: tuple[tuple[str, int], ...] = ()


def _normalize_header(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    return str(value).strip().lower()


def _find_header(
    frame: pd.DataFrame,
    aliases: dict[str, str],
    required: tuple[str, ...],
) -> tuple[int, dict[str, int]] | None:
    for row_index, row in frame.iterrows():
        positions: dict[str, int] = {}
        collision = False
        for position, value in enumerate(row.tolist()):
            canonical = aliases.get(_normalize_header(value))
            if canonical is None or canonical not in required:
                continue
            if canonical in positions:
                collision = True
                break
            positions[canonical] = position
        if collision:
            continue
        if all(column in positions for column in required):
            return int(row_index), positions
    return None


def _observed_columns(frame: pd.DataFrame) -> list[str]:
    values = {
        normalized
        for value in frame.iloc[:10].to_numpy().ravel()
        if (normalized := _normalize_header(value))
    }
    return sorted(values)


def _is_empty(value: object) -> bool:
    return value is None or pd.isna(value) or str(value).strip() == ""


def _log_omitted_row(
    logger: logging.Logger,
    path: Path,
    sheet: str,
    source_row: int,
    raw_values: dict[str, object],
    reason: str,
) -> None:
    logger.warning(
        "dimension_ubicacion_row_omitted path=%s sheet=%s row=%d reason=%s values=%r",
        path,
        sheet,
        source_row,
        reason,
        raw_values,
        extra={
            "event": "dimension_ubicacion_row_omitted",
            "source_path": str(path),
            "sheet": sheet,
            "source_row": source_row,
            "raw_values": {key: str(value) for key, value in raw_values.items()},
            "reason": reason,
            "action": "omit",
        },
    )


def _read_book(
    path: Path,
    *,
    dimension: str,
    required: tuple[str, ...],
    aliases: dict[str, str],
    output_columns: list[str],
    key_column: str,
    logger: logging.Logger,
) -> tuple[pd.DataFrame, UbicacionReadMetrics]:
    path = Path(path)
    if not path.is_file():
        raise DimensionUbicacionReadError(
            f"No se pudo leer la dimensión {dimension}: el archivo no existe: {path}"
        )
    try:
        workbook = pd.ExcelFile(path, engine="openpyxl")
    except Exception as error:
        raise DimensionUbicacionReadError(
            f"No se pudo leer la dimensión {dimension} desde {path}: {error}"
        ) from error

    candidates: list[tuple[str, pd.DataFrame, int, dict[str, int]]] = []
    observed: dict[str, list[str]] = {}
    for sheet in workbook.sheet_names:
        raw_frame = pd.read_excel(workbook, sheet_name=sheet, header=None, dtype=object)
        header = _find_header(raw_frame, aliases, required)
        observed[sheet] = _observed_columns(raw_frame)
        if header is not None:
            header_row, positions = header
            candidates.append((sheet, raw_frame, header_row, positions))

    required_label = tuple(required)
    if not candidates:
        raise DimensionUbicacionReadError(
            f"No se encontraron las columnas requeridas {required_label} "
            f"para la dimensión {dimension} en {path}. "
            f"Hojas revisadas y columnas observadas: {observed}"
        )
    if len(candidates) > 1:
        candidate_sheets = [candidate[0] for candidate in candidates]
        raise DimensionUbicacionReadError(
            f"Se encontraron varias hojas candidatas para la dimensión "
            f"{dimension} en {path}: {candidate_sheets}. "
            f"Debe existir una sola hoja con {required_label}."
        )

    sheet, raw_frame, header_row, positions = candidates[0]
    selected = raw_frame.iloc[
        header_row + 1 :, [positions[column] for column in output_columns]
    ].copy()
    selected.columns = output_columns

    valid_rows: list[dict[str, str]] = []
    seen_keys: set[str] = set()
    omitted_empty = 0
    omitted_invalid = 0
    duplicates = 0
    for row_index, row in selected.iterrows():
        raw_values = {column: row[column] for column in output_columns}
        source_row = int(row_index) + 1

        if all(_is_empty(value) for value in row):
            omitted_empty += 1
            _log_omitted_row(logger, path, sheet, source_row, raw_values, "fila vacía")
            continue

        normalized: dict[str, str] = {}
        reason: str | None = None
        for column in output_columns:
            value = row[column]
            if _is_empty(value):
                reason = f"columna {column} ausente o vacía"
                break
            text = str(value).strip()
            normalized[column] = text.upper() if column in UPPER_COLUMNS else text
        if reason is not None:
            omitted_invalid += 1
            _log_omitted_row(logger, path, sheet, source_row, raw_values, reason)
            continue

        key = normalized[key_column]
        if key in seen_keys:
            duplicates += 1
            _log_omitted_row(
                logger,
                path,
                sheet,
                source_row,
                raw_values,
                f"duplicado de {key_column}",
            )
            continue
        seen_keys.add(key)
        valid_rows.append(normalized)

    result = pd.DataFrame(valid_rows, columns=output_columns).astype("string")
    if result.empty:
        logger.error(
            "dimension_ubicacion_empty_result path=%s sheet=%s "
            "reason=no quedaron filas válidas",
            path,
            sheet,
            extra={
                "event": "dimension_ubicacion_empty_result",
                "source_path": str(path),
                "sheet": sheet,
                "action": "return_empty_dataframe",
            },
        )

    return result, UbicacionReadMetrics(
        dimension=dimension,
        source_path=str(path),
        sheet=sheet,
        input_rows=len(selected),
        output_rows=len(result),
        omitted_empty=omitted_empty,
        omitted_invalid=omitted_invalid,
        duplicates=duplicates,
    )


def read_dim_departamentos(
    path: Path,
    *,
    logger: logging.Logger | None = None,
) -> tuple[pd.DataFrame, UbicacionReadMetrics]:
    """Read and validate the canonical departamento dimension from Excel."""
    active_logger = logger or logging.getLogger(__name__)
    return _read_book(
        path,
        dimension="departamento",
        required=tuple(DEPTO_OUTPUT_COLUMNS),
        aliases=DEPTO_ALIASES,
        output_columns=DEPTO_OUTPUT_COLUMNS,
        key_column="codigo_departamento",
        logger=active_logger,
    )


def read_dim_municipios(
    path: Path,
    *,
    logger: logging.Logger | None = None,
) -> tuple[pd.DataFrame, UbicacionReadMetrics]:
    """Read and validate the canonical municipio dimension from Excel.

    ``departamento_id`` is preserved verbatim and its distribution is reported
    in the metrics (R12); it is never reinterpreted against business codes.
    """
    active_logger = logger or logging.getLogger(__name__)
    frame, base = _read_book(
        path,
        dimension="municipio",
        required=tuple(MPIO_OUTPUT_COLUMNS),
        aliases=MPIO_ALIASES,
        output_columns=MPIO_OUTPUT_COLUMNS,
        key_column="codigo_municipio",
        logger=active_logger,
    )
    if frame.empty:
        return frame, base
    counts = frame["departamento_id"].value_counts().sort_index()
    distinct = tuple(str(value) for value in counts.index.tolist())
    per_value = tuple((str(value), int(count)) for value, count in counts.items())
    metrics = UbicacionReadMetrics(
        dimension=base.dimension,
        source_path=base.source_path,
        sheet=base.sheet,
        input_rows=base.input_rows,
        output_rows=base.output_rows,
        omitted_empty=base.omitted_empty,
        omitted_invalid=base.omitted_invalid,
        duplicates=base.duplicates,
        distinct_departamento_id=distinct,
        rows_per_departamento_id=per_value,
    )
    return frame, metrics
