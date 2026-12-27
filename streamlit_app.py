"""Streamlit dashboard for the ETL dimension readers (SNIES/SPADIES).

Run with:  streamlit run streamlit_app.py

Exploratory UI only: it uploads an Excel workbook, runs the pure
robust readers (features 016/017) and shows the canonical DataFrame,
the structured read metrics and, for municipios, the distribution of
``departamento_id``. It never connects to PostgreSQL (R14): persistence
stays in the loaders of ``main_dimensiones.py``.
"""

from __future__ import annotations

import tempfile
from dataclasses import asdict
from pathlib import Path

import pandas as pd
import streamlit as st

from etl.exceptions import DimensionReadError
from etl.extract_dimensions import read_dim_tiempo
from etl.extract_ubicacion import read_dim_departamentos, read_dim_municipios

DIMENSIONS = ("departamento", "municipio", "tiempo")


def load_dimension(path: Path, kind: str) -> tuple[pd.DataFrame, dict]:
    """Run the pure reader for ``kind`` and return (frame, metrics dict)."""
    if kind == "departamento":
        frame, metrics = read_dim_departamentos(Path(path))
        return frame, asdict(metrics)
    if kind == "municipio":
        frame, metrics = read_dim_municipios(Path(path))
        return frame, asdict(metrics)
    if kind == "tiempo":
        frame = read_dim_tiempo(Path(path))
        return frame, {"dimension": "tiempo", "output_rows": len(frame)}
    raise ValueError(f"Dimensión no soportada: {kind!r}. Opciones: {DIMENSIONS}")


def _read_upload(uploaded) -> tuple[pd.DataFrame, dict]:
    kind = st.sidebar.selectbox("Dimensión", DIMENSIONS)
    suffix = Path(uploaded.name).suffix or ".xlsx"
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        tmp.write(uploaded.getvalue())
        tmp_path = Path(tmp.name)
    try:
        return load_dimension(tmp_path, kind)
    finally:
        tmp_path.unlink(missing_ok=True)


def main() -> None:
    st.set_page_config(page_title="SNIES/SPADIES — Dimensiones", layout="wide")
    st.title("SNIES/SPADIES — Lectores de dimensiones")
    st.caption(
        "Carga un Excel y revisa la salida canónica y las métricas de calidad. "
        "Sin conexión a PostgreSQL: la persistencia vive en los loaders. "
        "Herramienta local/de confianza: no procesa archivos sin límite de tamaño."
    )

    uploaded = st.file_uploader("Archivo Excel (.xlsx)", type=["xlsx"])
    if uploaded is None:
        st.info("Sube un archivo para verlo con el lector robusto.")
        return

    try:
        frame, metrics = _read_upload(uploaded)
    except DimensionReadError as error:
        st.error(str(error))
        return
    except Exception as error:  # noqa: BLE001 - frontera UI: Excel corrupto, etc.
        st.error(f"No se pudo leer el archivo: {error}")
        return

    left, right = st.columns(2)
    left.metric("Filas de salida", int(metrics.get("output_rows", len(frame))))
    if "input_rows" in metrics:
        right.metric("Filas de entrada", int(metrics["input_rows"]))

    st.subheader("DataFrame canónico")
    st.dataframe(frame, use_container_width=True)

    st.subheader("Métricas de lectura")
    st.json(metrics)

    distribution = metrics.get("rows_per_departamento_id") or []
    if distribution:
        st.subheader("Filas por departamento_id")
        chart = pd.DataFrame(distribution, columns=["departamento_id", "rows"])
        st.bar_chart(chart.set_index("departamento_id"))


if __name__ == "__main__":
    main()
