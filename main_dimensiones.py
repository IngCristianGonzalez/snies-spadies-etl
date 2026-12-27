import logging
import os
from pathlib import Path

from config.database import engine
from etl.extract_dimensions import read_dim_tiempo
from etl.extract_ubicacion import read_dim_departamentos, read_dim_municipios
from etl.loads.load_dim_institucion import load_dim_institucion
from etl.loads.load_dim_programa import load_dim_programas
from etl.loads.load_dim_programa_oferta import load_dim_programa_oferta
from etl.loads.load_dim_sexo import load_dim_sexos
from etl.loads.load_dim_tiempo import load_dim_tiempo


def procesar_archivo(path):

    nombre = os.path.basename(path).lower()

    print(f"\n📂 Procesando dimensión: {nombre}")
    logger = logging.getLogger(__name__)

    # Feature 017 (R14, ADR-004): ubicación solo se lee (lectores puros);
    # persistirla queda para su feature de carga, con loader propio.
    if "tiempo" in nombre:
        df = read_dim_tiempo(Path(path))
    elif "municipio" in nombre:
        df, metrics = read_dim_municipios(Path(path))
        logger.info("dimension_municipio_read", extra={"metrics": metrics})
    elif "departamento" in nombre:
        df, metrics = read_dim_departamentos(Path(path))
        logger.info("dimension_departamento_read", extra={"metrics": metrics})
    else:
        import pandas as pd

        df = pd.read_excel(path)

    print("🧾 Columnas:", df.columns.tolist())

    if "departamento" in nombre or "municipio" in nombre:
        # Sin persistencia en 017 (R14): el loader heredado reinterpretaba
        # departamento_id con astype(int), violando el verbatim de R12.
        logger.info("dimension_ubicacion_leida_sin_carga path=%s", path)

    elif "institucion" in nombre:
        load_dim_institucion(engine, df)

    elif "sexo" in nombre:
        load_dim_sexos(engine, df)

    elif "tiempo" in nombre:
        load_dim_tiempo(engine, df)

    elif "programa" in nombre:
        load_dim_programas(engine, df)
    elif "programa_oferta" in nombre:
        load_dim_programa_oferta(engine, df)


def procesar_carpeta(ruta):

    for archivo in os.listdir(ruta):
        # ignorar temporales de Excel
        if archivo.startswith("~$"):
            continue

        if archivo.endswith((".xlsx", ".xlsb")):
            path = os.path.join(ruta, archivo)
            procesar_archivo(path)


if __name__ == "__main__":
    # ruta = "data/dimensions"   # 🔥 ajusta si tu carpeta es distinta
    # procesar_carpeta(ruta)

    ruta = "data/dimensions"

    archivos = {
        "departamento": "dim_departamentos.xlsx",
        "municipio": "dim_municipio.xlsx",
        "institucion": "dim_instituciones.xlsx",
        "sexo": "dim_sexo.xlsx",
        "tiempo": "dim_tiempo.xlsx",
        "programa": "programas.xlsx",
    }

    for key in [
        "departamento",
        "municipio",
        "institucion",
        "sexo",
        "tiempo",
        "programa",
    ]:
        path = os.path.join(ruta, archivos[key])
        procesar_archivo(path)
