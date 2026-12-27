# Patrón: lector robusto de dimensiones Excel

> Skill del harness (feature 017). Todo lector nuevo de dimensión Excel DEBE
> aplicar este patrón o justificar en un ADR por qué se aparta. Referencia:
> `etl/extract_dimensions.py::read_dim_tiempo` (016),
> `specs/017_dimension_ubicacion/`.

## 1. Flujo obligatorio

1. Recibir `Path` explícito; fallar descriptivo si no existe o es ilegible
   (ruta + causa).
2. Abrir con `pandas.ExcelFile`; iterar **todas** las hojas con `header=None`.
3. Detectar fila de encabezado normalizando celdas (`strip` + minúsculas) y
   aceptando la tabla de alias del design; filas previas = introductorias.
4. Exigir **una y solo una** hoja candidata; en 0 o >1 fallar listando hojas
   revisadas, candidatas y columnas observadas (primeras 10 filas).
5. Seleccionar solo columnas canónicas en orden fijo; ignorar extras.
6. Validar fila a fila conservando el número de fila origen (1-based).
7. Omitir (no abortar) filas vacías, inválidas y duplicadas; conservar la
   primera ocurrencia de cada clave natural.
8. Normalizar: códigos como texto (`strip`, preservan ceros, sin `zfill` no
   aprobado); textos descriptivos `strip` + mayúsculas.
9. Retornar `DataFrame` canónico + métricas estructuradas
   (`input_rows, output_rows, omitted_<motivo>, duplicates, ...`).
10. Registrar con `logging` (`WARNING` por omisión con
    `path, sheet, row, valores, regla, acción=omit`; `ERROR` si el resultado
    queda vacío). Prohibido `print`.
11. Sin I/O persistente: el lector no importa `config.database` ni llama
    loaders.

## 2. Taxonomía de errores E1-E10

E1 archivo inexistente/ilegible · E2 sin hoja candidata · E3 múltiples
candidatas · E4 encabezado desplazado/alias · E5 columnas extra · E6 código
nulo/vacío · E7 texto obligatorio nulo/vacío · E8 FK no resuelta (reportar,
no reinterpretar) · E9 duplicado de clave natural · E10 resultado vacío.

E1-E3, E10-estructural = excepción descriptiva; E6-E9 = omisión + log +
métrica; E10-vacío = `DataFrame` vacío + evento `ERROR`.

## 3. Plantilla EARS mínima para una dimensión nueva

R-entrada (columnas + tipos lógicos) · R-detección agnóstica (R3) ·
R-alias (R4) · R-no-deseados E1-E3 (R5-R7) · R-salida canónica · R-omisión
(R10) · R-dedup (R11) · R-referencial solo-reportada (R12) · R-vacío (R13) ·
R-sin-persistencia (R14) · R-métricas/logging (R15).

## 4. Tests mínimos (libros temporales reales)

Inexistente · preamble + alias + extras · 0 candidatas · >1 candidatas ·
tipos y orden canónicos · ceros significativos · vacías · inválidas ·
duplicados (primera gana) · vacío final · métricas = omisiones · sin
dependencia DB.
