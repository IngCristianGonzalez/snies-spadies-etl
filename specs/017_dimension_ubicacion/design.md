# Design: 017 — Lectura y transformación dimensión ubicación

## Resumen

Se formaliza la lectura robusta de `dim_departamentos.xlsx` y
`dim_municipio.xlsx` como **funciones puras que devuelven `DataFrame`s**
canónicos más métricas estructuradas, replicando el patrón probado de 016
(`etl/extract_dimensions.py::read_dim_tiempo`). No se persiste en esta
feature: el DDL, la carga idempotente y la resolución de `departamento_id`
contra `tb_dim_departamento.id` se documentan para una feature posterior
(igual que 015 ADR-001/003).

Grano afectado: una fila por `codigo_departamento`; una fila por
`codigo_municipio`.

## Contratos

### Entrada departamento

| Columna canónica | Tipo lógico | Regla |
| --- | --- | --- |
| `codigo_departamento` | texto | Obligatorio, no nulo/vacío, único |
| `nombre` | texto | Obligatorio, no nulo/vacío |

Origen actual: `data/dimensions/dim_departamentos.xlsx` (válido: 3 filas, sin
nulos ni duplicados).

### Entrada municipio

| Columna canónica | Tipo lógico | Regla |
| --- | --- | --- |
| `codigo_municipio` | texto | Obligatorio, no nulo/vacío, único |
| `nombre` | texto | Obligatorio, no nulo/vacío |
| `departamento_id` | texto | Obligatorio, no nulo/vacío; se preserva verbatim |

Origen actual: `data/dimensions/dim_municipio.xlsx` (válido: 69 filas, sin
nulos ni duplicados, `departamento_id` en `{1,2,3}`).

### Alias reconocidos (normalizados con `strip` + minúsculas, solo comparación)

| Canónica | Alias |
| --- | --- |
| `codigo_departamento` | `cod_departamento`, `codigo_dpto`, `cod_dpto`, `codigo_dane_departamento`, `departamento` |
| `codigo_municipio` | `cod_municipio`, `codigo_mpio`, `cod_mpio`, `codigo_dane_municipio`, `municipio` |
| `nombre` | `nom_depto`, `nom_mpio`, `descripcion` |
| `departamento_id` | `codigo_departamento`, `cod_departamento`, `id_departamento`, `dpto_id` |

Si dos alias distintos de la misma canónica (o alias de canónicas distintas en
una misma columna) aparecen en una hoja, la hoja se considera ambigua y aplica
R6/R7.

### Salida

| DataFrame | Columnas (orden) | Tipos |
| --- | --- | --- |
| departamentos | `codigo_departamento`, `nombre` | `string`, `string` |
| municipios | `codigo_municipio`, `nombre`, `departamento_id` | `string`, `string`, `string` |

`nombre` en `UPPER + strip`; códigos con `strip`, preservando ceros
significativos (sin `zfill`, según `docs/data_quality.md §8.1`).
`departamento_id` se conserva como texto verbatim: no se convierte a entero ni
se reinterpreta contra los códigos de negocio.

Métricas (retorno estructurado, p. ej. `dataclass(frozen=True)`):

```text
input_rows, output_rows, omitted_empty, omitted_invalid,
duplicates, distinct_departamento_id, rows_per_departamento_id
```

Efectos secundarios: ninguno persistente. Logging `WARNING` por fila omitida
(`path, sheet, row, valores, regla, acción=omit`) y `ERROR` si el resultado
queda vacío.

Errores: `DimensionUbicacionReadError` (nueva, misma base que
`DimensionTimeReadError`) con ruta, hojas revisadas/candidatas y columnas
observadas cuando aplican R5/R6/R7.

## Archivos nuevos

- `etl/extract_ubicacion.py` — `read_dim_departamentos(path)` y
  `read_dim_municipios(path)` puros; reutilizan el escáner de hojas y el
  logging de `etl/extract_dimensions.py` (helpers compartidos o copiados con
  justificación en la implementación).
- `etl/exceptions.py` — añadir `DimensionUbicacionReadError` (+ base común
  `DimensionReadError` si la implementación la justifica sin romper 016).
- `tests/unit/test_extract_ubicacion.py` — tests unitarios R1-R11, R13-R15.
- `tests/data_quality/test_ubicacion_quality.py` — reporte de
  correspondencia R12 y métricas R15.
- `docs/patterns/lector_dimensiones_robusto.md` — skill del harness con el
  patrón reutilizable (ver § Skill del harness).

## Archivos modificados

- `main_dimensiones.py` — invocar los lectores para departamento/municipio
  sin duplicar la lógica de lectura; sin añadir carga a PostgreSQL.
- `progress/impl_017_dimension_ubicacion.md` — trazabilidad y evidencia
  (fase implementer).

No se modifican `sql/ddl.sql`, loaders ni tablas PostgreSQL en esta feature.

## Decisiones técnicas

### ADR-001: Reutilizar el patrón lector de 016

**Contexto:** 016 resolvió hoja agnóstica, encabezado desplazado y
omit+log fila a fila con 14 tests verdes.

**Decisión:** replicar el flujo (escaneo de hojas → encabezado → selección
canónica → validación → dedup estable → métricas) para ubicación.

**Alternativa descartada:** `pd.read_excel(path)` directo con encabezado en
fila 0, que falla ante hojas renombradas o filas introductorias.

**Consecuencias:** consistencia entre dimensiones; el lector de tiempo y el de
ubicación comparten taxonomía de errores E1-E10.

### ADR-002: Códigos como texto, `departamento_id` verbatim

**Contexto:** los códigos DANE tienen ceros significativos; además
`departamento_id` observado (`{1,2,3}`) no coincide con los códigos de negocio
(`{20,47,50}`) y parece un subrogado posicional o de base de datos.

**Decisión:** todo código se trata como `str + strip`; `departamento_id` se
preserva verbatim y solo se reporta su distribución (R12).

**Alternativa descartada:** mapear posicionalmente `1→20, 2→47, 3→50` o
convertir a entero para el loader actual.

**Consecuencias:** no se inventa una regla de negocio; la resolución FK real
requiere la feature de persistencia con acceso al contrato de
`tb_dim_departamento`.

### ADR-003: Correspondencia reportada, no filtrada

**Contexto:** con los archivos actuales ninguna fila de municipio "resuelve"
contra los códigos de negocio si se interpretara `departamento_id` como
código; filtrar vaciaría la dimensión.

**Decisión:** R12 reporta distribución sin descartar; el descarte por FK queda
fuera de alcance hasta definir el contrato del subrogado.

**Alternativa descartada:** rechazar el lote o separar municipios a
cuarentena en esta feature.

**Consecuencias:** la dimensión municipio queda completa y trazable; el
riesgo FK queda explícito para la fase de carga.

### ADR-004: Lectura separada de la carga

**Contexto:** esta feature solo produce `DataFrame`s verificables.

**Decisión:** ningún módulo nuevo importa `config.database` ni abre
conexiones; `main_dimensiones.py` solo compone lectura.

**Alternativa descartada:** reutilizar `load_dim_departamentos` /
`load_dim_municipios` actuales (usan `print`, `drop_duplicates` sin métrica y
`departamento_id.astype(int)` sin contrato FK).

**Consecuencias:** la carga idempotente y el DDL se planifican como feature
separada con su spec.

## Skill del harness

`docs/patterns/lector_dimensiones_robusto.md` documenta el patrón E1-E10
(archivo → hojas → encabezado → alias → selección → validación → dedup →
métricas → logging → errores) con la plantilla EARS mínima para futuras
dimensiones (institución, programa). Los designs futuros lo referencian en vez
de redefinirlo.

## Riesgos y mitigaciones

| Riesgo | Mitigación |
| --- | --- |
| Dos hojas parecen válidas | Fallar listando candidatas (R7) |
| Alias colisionan en una hoja | Hoja ambigua → error descriptivo |
| `departamento_id` cambia de dominio | Preservación verbatim + R12 lo hace visible |
| Pérdida de filas inválidas | Logging + métricas estructuradas obligatorias |
| Duplicados silenciosos | Primera ocurrencia + registro |
| Diferencias pandas/Excel | Tests con libros temporales reales |

## Trazabilidad esperada `R ↔ Tests`

| Requirement | Test (propuesto) |
| --- | --- |
| R1, R3 | `test_departamentos_header_after_preamble` |
| R2, R3 | `test_municipios_header_after_preamble` |
| R4 | `test_alias_columns_are_recognized` |
| R5 | `test_missing_file_raises_descriptive_error` |
| R6 | `test_no_candidate_sheet_lists_observed` |
| R7 | `test_multiple_candidate_sheets_raise` |
| R8, R9 | `test_canonical_frames_types_and_order` + ceros preservados |
| R10 | `test_invalid_rows_omitted_with_reason` |
| R11 | `test_first_occurrence_kept_and_logged` |
| R12 | `test_departamento_id_distribution_is_reported` |
| R13 | `test_empty_result_and_error_event` |
| R14 | `test_no_db_dependency` |
| R15 | `test_metrics_match_omissions` |
