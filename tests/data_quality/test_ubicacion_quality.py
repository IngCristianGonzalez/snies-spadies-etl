"""Tests de calidad de la dimensión ubicación.

Cubre R12 (reporte de correspondencia municipio-departamento) y R15
(métricas reproducibles) de `specs/017_dimension_ubicacion/requirements.md`.
"""

from pathlib import Path

import pandas as pd

from etl.extract_ubicacion import read_dim_departamentos, read_dim_municipios


def _write_workbook(path: Path, sheets: dict[str, pd.DataFrame]) -> None:
    import openpyxl

    wb = openpyxl.Workbook()
    first = True
    for sheet_name, df in sheets.items():
        ws = wb.active if first else wb.create_sheet(sheet_name)
        if first:
            ws.title = sheet_name
            first = False
        for col_idx, col_name in enumerate(df.columns, start=1):
            ws.cell(row=1, column=col_idx, value=col_name)
        for row_idx, row in enumerate(df.itertuples(index=False), start=2):
            for col_idx, val in enumerate(row, start=1):
                ws.cell(row=row_idx, column=col_idx, value=val)
    wb.save(path)


def test_departamento_id_distribution_is_reported(tmp_path: Path) -> None:
    path = tmp_path / "dim_municipio.xlsx"
    data = pd.DataFrame(
        {
            "codigo_municipio": [20001, 20011, 44001],
            "nombre": ["Valledupar", "Aguachica", "Riohacha"],
            "departamento_id": [1, 1, 2],
        }
    )
    _write_workbook(path, {"H": data})

    frame, metrics = read_dim_municipios(path)

    # Nada se filtra por FK: las 3 filas permanecen y el dominio queda visible.
    assert len(frame) == 3
    assert metrics.distinct_departamento_id == ("1", "2")
    assert dict(metrics.rows_per_departamento_id) == {"1": 2, "2": 1}


def test_departamento_id_kept_verbatim_despite_business_code_mismatch(
    tmp_path: Path,
) -> None:
    path = tmp_path / "dim_municipio.xlsx"
    data = pd.DataFrame(
        {
            "codigo_municipio": [20001],
            "nombre": ["Valledupar"],
            "departamento_id": [1],  # No coincide con el código 20 del Cesar.
        }
    )
    _write_workbook(path, {"H": data})

    frame, _ = read_dim_municipios(path)

    assert frame["departamento_id"].tolist() == ["1"]


def test_both_catalogs_same_batch_report_fk_without_filtering(
    tmp_path: Path,
) -> None:
    depto_path = tmp_path / "dim_departamentos.xlsx"
    _write_workbook(
        depto_path,
        {
            "H": pd.DataFrame(
                {
                    "codigo_departamento": [20, 47],
                    "nombre": ["Cesar", "La Guajira"],
                }
            )
        },
    )
    mpio_path = tmp_path / "dim_municipio.xlsx"
    _write_workbook(
        mpio_path,
        {
            "H": pd.DataFrame(
                {
                    "codigo_municipio": [20001, 20011, 44001],
                    "nombre": ["Valledupar", "Aguachica", "Riohacha"],
                    "departamento_id": [1, 1, 2],
                }
            )
        },
    )

    depto_frame, _ = read_dim_departamentos(depto_path)
    mpio_frame, mpio_metrics = read_dim_municipios(mpio_path)

    # Ambos catálogos del lote se leen completos; la correspondencia se
    # reporta (R12), jamás se filtra por la FK no resuelta.
    assert len(depto_frame) == 2
    assert len(mpio_frame) == 3
    assert dict(mpio_metrics.rows_per_departamento_id) == {"1": 2, "2": 1}


def test_metrics_match_omissions(tmp_path: Path) -> None:
    path = tmp_path / "dim_municipio.xlsx"
    data = pd.DataFrame(
        {
            "codigo_municipio": [20001, 20001, None, 20011],
            "nombre": ["Valledupar", "Valledupar", "x", "Aguachica"],
            "departamento_id": [1, 1, 1, 1],
        }
    )
    _write_workbook(path, {"H": data})

    _, metrics = read_dim_municipios(path)

    assert metrics.input_rows == 4
    assert metrics.output_rows == 2
    assert metrics.duplicates == 1
    assert metrics.omitted_invalid == 1
    assert (
        metrics.input_rows
        == metrics.output_rows
        + metrics.omitted_empty
        + metrics.omitted_invalid
        + metrics.duplicates
    )
