"""UI smoke tests: the Streamlit helpers reuse the pure readers (no DB)."""

from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("streamlit")

import streamlit_app


def _write(path: Path, frame: pd.DataFrame) -> Path:
    frame.to_excel(path, index=False)
    return path


def test_load_departamento_returns_canonical_frame_and_metrics(tmp_path: Path):
    path = _write(
        tmp_path / "dim_departamentos.xlsx",
        pd.DataFrame(
            {
                "codigo_departamento": ["050"],
                "nombre": ["antioquia"],
            }
        ),
    )
    frame, metrics = streamlit_app.load_dimension(path, "departamento")
    assert frame.columns.tolist() == ["codigo_departamento", "nombre"]
    assert str(frame.iloc[0]["codigo_departamento"]) == "050"
    assert metrics["dimension"] == "departamento"
    assert metrics["output_rows"] == 1


def test_load_municipio_reports_departamento_id_distribution(tmp_path: Path):
    path = _write(
        tmp_path / "dim_municipio.xlsx",
        pd.DataFrame(
            {
                "codigo_municipio": ["05001"],
                "nombre": ["medellin"],
                "departamento_id": ["1"],
            }
        ),
    )
    frame, metrics = streamlit_app.load_dimension(path, "municipio")
    assert frame.columns.tolist() == ["codigo_municipio", "nombre", "departamento_id"]
    assert metrics["rows_per_departamento_id"] == (("1", 1),)


def test_unknown_dimension_is_rejected(tmp_path: Path):
    with pytest.raises(ValueError, match="Dimensión no soportada"):
        streamlit_app.load_dimension(tmp_path / "x.xlsx", "sexo")
