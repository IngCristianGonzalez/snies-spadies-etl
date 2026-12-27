# Impl 017 — Lectura y transformación dimensión ubicación

- **Rama:** `feature/017_dimension_ubicacion`
- **Ejecutado por:** Cristian Alarcon Gonzalez (cristianjussepalarcongonzalez@gmail.com)
- **Spec:** `specs/017_dimension_ubicacion/` (requirements R1–R15, design, tasks T1–T13)
- **Fecha de cierre:** 2026-12-27

## Decisión R14 (sin efectos de persistencia)

Los lectores nuevos (`etl/extract_ubicacion.py`) son funciones puras: no
importan `config.database`, no reciben `engine`/`connection` y retornan
`DataFrame` + `UbicacionReadMetrics` (verificado por
`test_readers_take_no_engine_or_connection` y
`test_reader_module_has_no_db_imports`, R14). En `main_dimensiones.py` la
feature 017 **solo compone lectura** (ADR-004): departamento/municipio se
leen y NO se persisten — se retiraron las llamadas a los loaders heredados
`load_dim_departamentos`/`load_dim_municipios`, cuyo
`departamento_id.astype(int)` reinterpretaba el verbatim de R12. La carga
de ubicación con loader propio queda para su feature de persistencia.
Las demás dimensiones conservan su flujo preexistente, intacto.

## Ambigüedad FK `departamento_id` (R12)

`departamento_id` en municipios se preserva **verbatim** y su distribución
se reporta en las métricas (`distinct_departamento_id`,
`rows_per_departamento_id`); nunca se reinterpreta contra
`codigo_departamento` ni se filtran filas. La resolución contra
`tb_dim_departamento.id` corresponde a la feature de persistencia.

## Trazabilidad R ↔ Tests

| Requirement | Test |
| --- | --- |
| R1, R2, R3 | `test_header_after_preamble_rows` (unit) |
| R4 | `test_alias_columns_are_recognized` (unit) |
| R5 | `test_missing_file_raises_descriptive_error` (unit) |
| R6 | `test_no_candidate_sheet_lists_observed` (unit) |
| R7 | `test_multiple_candidate_sheets_raise` (unit) |
| R8, R9 | `test_types_order_and_normalization`, `test_departamento_id_preserved_verbatim` (unit) |
| R10, R15 | `test_empty_and_invalid_rows_omitted_with_logging` (unit: split vacío/inválido + `extra` estructurado), `test_metrics_match_omissions` (data_quality) |
| R11 | `test_first_duplicate_kept_and_logged` (unit) |
| R12 | `test_departamento_id_distribution_is_reported`, `test_departamento_id_kept_verbatim_despite_business_code_mismatch`, `test_both_catalogs_same_batch_report_fk_without_filtering` (data_quality) |
| R13 | `test_empty_result_and_error_event` (unit) |
| R14 | `test_readers_take_no_engine_or_connection` (unit) |
| R15 | `test_metrics_match_omissions` (data_quality) |
| Anexo Streamlit | `test_load_departamento_returns_canonical_frame_and_metrics`, `test_load_municipio_reports_departamento_id_distribution`, `test_unknown_dimension_is_rejected` (`tests/unit/test_streamlit_app.py`) |

## Anexo autorizado: Streamlit

A petición del humano se añadió `streamlit_app.py` (dashboard exploratorio
sin DB): sube un Excel, aplica los lectores puros de 016/017, muestra el
DataFrame canónico, las métricas y la distribución de `departamento_id`.
Dependencia declarada en `requirements.txt` (`streamlit>=1.37,<2`).
Arranque: `streamlit run streamlit_app.py`.

## Evidencia de verificación (2026-12-27)

- `python3 -m pytest tests/unit tests/data_quality -q` → **47 passed**
  (incluye los de ubicación (unit + data_quality, incl. preamble de municipio, archivo ilegible, mensaje R6, `extra` de logging, dtype string y ambos catálogos) y los 3 del helper de Streamlit; estos
  últimos se omiten con `importorskip` si Streamlit no está instalado).
- `ruff check` y `ruff format --check` sobre archivos nuevos/modificados → OK.
- `python3 -m compileall -q` sobre los módulos tocados → OK.
- Smoke Streamlit headless: servidor en puerto 8791 respondió **HTTP 200**
  (Streamlit 1.69 instalado en entorno aislado para la prueba; en el
  entorno del proyecto se instala desde `requirements.txt`).
- `bash init.sh --full` → FAIL en el paso `ruff-lint` por **deuda
  preexistente**: 28 errores en archivos no tocados por esta feature
  (0 menciones a archivos 017/Streamlit). Los archivos nuevos/modificados
  pasan `ruff check` y `ruff format --check` en limpio. Corregir la deuda
  repo-wide es una feature separada; no se declara el gate global en verde.
- `git diff --check` → OK.
