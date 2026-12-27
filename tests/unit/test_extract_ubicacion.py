"""Tests unitarios para etl/extract_ubicacion.py — Feature 017."""

from __future__ import annotations

import inspect
import logging
from pathlib import Path

import pandas as pd
import pytest

from etl.exceptions import DimensionUbicacionReadError
from etl.extract_ubicacion import read_dim_departamentos, read_dim_municipios


def _write_workbook(
    path: Path,
    sheets: dict[str, pd.DataFrame],
    *,
    preamble_rows: dict[str, list[list[str]] | None] | None = None,
) -> None:
    """Helper: write an Excel workbook with optional preamble rows."""
    import openpyxl

    wb = openpyxl.Workbook()
    first = True
    for sheet_name, df in sheets.items():
        if first:
            ws = wb.active
            ws.title = sheet_name
            first = False
        else:
            ws = wb.create_sheet(sheet_name)

        start_row = 1
        if preamble_rows and sheet_name in preamble_rows:
            for row in preamble_rows[sheet_name]:
                for col_idx, val in enumerate(row, start=1):
                    ws.cell(row=start_row, column=col_idx, value=val)
                start_row += 1

        for col_idx, col_name in enumerate(df.columns, start=1):
            ws.cell(row=start_row, column=col_idx, value=col_name)

        for row_idx, row in enumerate(df.itertuples(index=False), start=start_row + 1):
            for col_idx, val in enumerate(row, start=1):
                ws.cell(row=row_idx, column=col_idx, value=val)

    wb.save(path)


def _depto_frame(**overrides: object) -> pd.DataFrame:
    data: dict[str, list[object]] = {
        "codigo_departamento": [20, 47],
        "nombre": ["Cesar", "La Guajira"],
    }
    data.update(overrides)
    return pd.DataFrame(data)


def _mpio_frame(**overrides: object) -> pd.DataFrame:
    data: dict[str, list[object]] = {
        "codigo_municipio": [20001, 20011],
        "nombre": ["Valledupar", "Aguachica"],
        "departamento_id": [1, 1],
    }
    data.update(overrides)
    return pd.DataFrame(data)


# ── T8: archivo inexistente, sin candidatas, múltiples candidatas ──────────


class TestStructuralErrors:
    def test_missing_file_raises_descriptive_error(self, tmp_path: Path) -> None:
        missing = tmp_path / "nonexistent.xlsx"
        with pytest.raises(DimensionUbicacionReadError, match="no existe"):
            read_dim_departamentos(missing)
        with pytest.raises(DimensionUbicacionReadError, match="no existe"):
            read_dim_municipios(missing)

    def test_unreadable_file_raises_descriptive_error(self, tmp_path: Path) -> None:
        path = tmp_path / "dim_departamentos.xlsx"
        path.write_bytes(b"esto no es un excel")
        with pytest.raises(
            DimensionUbicacionReadError, match="No se pudo leer la dimensión"
        ):
            read_dim_departamentos(path)

    def test_no_candidate_sheet_lists_observed(self, tmp_path: Path) -> None:
        path = tmp_path / "dim_departamentos.xlsx"
        _write_workbook(path, {"Hoja1": pd.DataFrame({"a": [1], "b": [2]})})
        with pytest.raises(DimensionUbicacionReadError) as excinfo:
            read_dim_departamentos(path)
        message = str(excinfo.value)
        assert "No se encontraron" in message
        assert "Hoja1" in message
        assert "'a'" in message and "'b'" in message

    def test_multiple_candidate_sheets_raise(self, tmp_path: Path) -> None:
        path = tmp_path / "dim_municipio.xlsx"
        sheets = {"H1": _mpio_frame(), "H2": _mpio_frame()}
        _write_workbook(path, sheets)
        with pytest.raises(
            DimensionUbicacionReadError, match="varias hojas candidatas"
        ):
            read_dim_municipios(path)


# ── T9: preamble, alias y columnas adicionales ─────────────────────────────


class TestHeaderDetection:
    def test_header_after_preamble_rows(self, tmp_path: Path) -> None:
        path = tmp_path / "dim_departamentos.xlsx"
        _write_workbook(
            path,
            {"Datos": _depto_frame()},
            preamble_rows={"Datos": [["REPORTE", "DANE"], ["generado", "x"]]},
        )
        frame, _ = read_dim_departamentos(path)
        assert list(frame.columns) == ["codigo_departamento", "nombre"]
        assert len(frame) == 2

    def test_municipio_header_after_preamble_rows(self, tmp_path: Path) -> None:
        path = tmp_path / "dim_municipio.xlsx"
        _write_workbook(
            path,
            {"Datos": _mpio_frame()},
            preamble_rows={"Datos": [["REPORTE", "DANE"]]},
        )
        frame, _ = read_dim_municipios(path)
        assert list(frame.columns) == ["codigo_municipio", "nombre", "departamento_id"]
        assert len(frame) == 2

    def test_alias_columns_are_recognized(self, tmp_path: Path) -> None:
        depto = tmp_path / "dim_departamentos.xlsx"
        _write_workbook(
            depto,
            {"H": pd.DataFrame({"cod_dpto": [20], "nom_depto": ["cesar"]})},
        )
        frame, _ = read_dim_departamentos(depto)
        assert list(frame.columns) == ["codigo_departamento", "nombre"]
        assert frame["codigo_departamento"].tolist() == ["20"]

        mpio = tmp_path / "dim_municipio.xlsx"
        _write_workbook(
            mpio,
            {
                "H": pd.DataFrame(
                    {
                        "cod_mpio": [20001],
                        "descripcion": ["valledupar"],
                        "dpto_id": [1],
                        "extra": ["z"],
                    }
                )
            },
        )
        frame, _ = read_dim_municipios(mpio)
        assert list(frame.columns) == ["codigo_municipio", "nombre", "departamento_id"]
        assert frame["departamento_id"].tolist() == ["1"]


# ── T10: salida canónica ───────────────────────────────────────────────────


class TestCanonicalOutput:
    def test_types_order_and_normalization(self, tmp_path: Path) -> None:
        path = tmp_path / "dim_departamentos.xlsx"
        data = pd.DataFrame({"nombre": ["  cesar "], "codigo_departamento": ["05"]})
        _write_workbook(path, {"H": data})
        frame, metrics = read_dim_departamentos(path)
        assert list(frame.columns) == ["codigo_departamento", "nombre"]
        assert frame["codigo_departamento"].tolist() == ["05"]
        assert frame["nombre"].tolist() == ["CESAR"]
        assert metrics.output_rows == 1
        assert (frame.dtypes == "string").all()

    def test_departamento_id_preserved_verbatim(self, tmp_path: Path) -> None:
        path = tmp_path / "dim_municipio.xlsx"
        _write_workbook(path, {"H": _mpio_frame()})
        frame, _ = read_dim_municipios(path)
        assert frame["departamento_id"].tolist() == ["1", "1"]


# ── T11: omisiones, duplicados y resultado vacío ───────────────────────────


class TestOmissions:
    def test_empty_and_invalid_rows_omitted_with_logging(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        path = tmp_path / "dim_departamentos.xlsx"
        data = pd.DataFrame(
            {
                "codigo_departamento": [20, None, ""],
                "nombre": ["Cesar", None, "La Guajira"],
            }
        )
        _write_workbook(path, {"H": data})
        with caplog.at_level(logging.WARNING):
            frame, metrics = read_dim_departamentos(path)
        assert len(frame) == 1
        assert metrics.omitted_empty == 1
        assert metrics.omitted_invalid == 1
        omissions = [
            record for record in caplog.records if getattr(record, "event", None)
        ]
        assert len(omissions) == 2
        reasons = {record.reason for record in omissions}
        assert "fila vacía" in reasons
        assert any("codigo_departamento" in reason for reason in reasons)
        assert all(record.action == "omit" for record in omissions)
        assert all(record.sheet == "H" for record in omissions)
        assert {record.source_row for record in omissions} == {3, 4}

    def test_first_duplicate_kept_and_logged(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        path = tmp_path / "dim_municipio.xlsx"
        data = pd.DataFrame(
            {
                "codigo_municipio": [20001, 20001, 20011],
                "nombre": ["Valledupar", "VALLEDUPAR", "Aguachica"],
                "departamento_id": [1, 1, 1],
            }
        )
        _write_workbook(path, {"H": data})
        with caplog.at_level(logging.WARNING):
            frame, metrics = read_dim_municipios(path)
        assert frame["codigo_municipio"].tolist() == ["20001", "20011"]
        assert metrics.duplicates == 1
        assert "duplicado" in caplog.text

    def test_empty_result_and_error_event(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        path = tmp_path / "dim_departamentos.xlsx"
        data = pd.DataFrame({"codigo_departamento": [None], "nombre": [None]})
        _write_workbook(path, {"H": data})
        with caplog.at_level(logging.ERROR):
            frame, metrics = read_dim_departamentos(path)
        assert frame.empty
        assert list(frame.columns) == ["codigo_departamento", "nombre"]
        assert metrics.output_rows == 0
        assert "empty_result" in caplog.text


# ── T12: sin dependencia de base de datos ──────────────────────────────────


class TestNoDbDependency:
    def test_readers_take_no_engine_or_connection(self) -> None:
        for reader in (read_dim_departamentos, read_dim_municipios):
            params = inspect.signature(reader).parameters
            assert "engine" not in params
            assert "connection" not in params

    def test_reader_module_has_no_db_imports(self) -> None:
        import etl.extract_ubicacion as module

        source = Path(module.__file__).read_text(encoding="utf-8")
        assert "config.database" not in source
        assert "sqlalchemy" not in source
        assert "create_engine" not in source
