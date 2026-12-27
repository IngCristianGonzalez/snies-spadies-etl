# Requirements: 017 — Lectura y transformación dimensión ubicación

> Formato EARS. Cada requirement tiene un ID estable, un solo `DEBE` y un
> resultado verificable. [FN] funcional, [NF] no funcional.

## Alcance

Leer `data/dimensions/dim_departamentos.xlsx` y
`data/dimensions/dim_municipio.xlsx`, localizar en cada libro la hoja que
contiene las columnas requeridas sin depender del nombre de la hoja, descartar
filas introductorias, normalizar códigos como texto, validar filas y devolver
`DataFrame`s canónicos. Esta feature no carga PostgreSQL ni resuelve
`departamento_id` contra la base de datos.

## Observación de fuente (2026-09-18)

- `dim_departamentos.xlsx`: una hoja `dim_departamentos`, encabezado en fila 1
  (`codigo_departamento`, `nombre`), 3 filas (20 Cesar, 47 La Guajira,
  50 Magdalena), sin nulos ni duplicados.
- `dim_municipio.xlsx`: una hoja `dim_municipio`, encabezado en fila 1
  (`codigo_municipio`, `nombre`, `departamento_id`), 69 filas, sin nulos ni
  duplicados, `departamento_id` observado en `{1, 2, 3}`.
- **Ambigüedad registrada:** `departamento_id` (`{1,2,3}`) no coincide con los
  códigos de negocio (`{20,47,50}`); parece un subrogado posicional
  (1=Cesar, 2=La Guajira, 3=Magdalena). La transformación lo preserva verbatim
  y lo reporta; la resolución contra `tb_dim_departamento.id` queda para la
  feature de persistencia. No se inventa un mapeo posicional como regla de
  negocio en esta feature.

## R1 [FN] — Contrato de entrada departamento

El sistema DEBE aceptar para la dimensión departamento un libro Excel cuya
única hoja candidata contenga las columnas `codigo_departamento` y `nombre`.

## R2 [FN] — Contrato de entrada municipio

El sistema DEBE aceptar para la dimensión municipio un libro Excel cuya única
hoja candidata contenga las columnas `codigo_municipio`, `nombre` y
`departamento_id`.

## R3 [FN] — Detección agnóstica de hoja y encabezado

CUANDO inspeccione cada libro, el sistema DEBE revisar todas sus hojas y
localizar una fila de encabezados que contenga las columnas requeridas,
ignorando filas introductorias anteriores y sin depender del nombre de la
hoja.

## R4 [FN] — Alias de columnas

CUANDO una hoja use variantes hispanas de los encabezados, el sistema DEBE
reconocerlas tras normalizar (`strip`, minúsculas) según la tabla de alias del
design, y mapearlas a las columnas canónicas.

## R5 [No deseado] — Archivo ilegible

SI el archivo no existe o no puede abrirse como Excel, ENTONCES el sistema
DEBE fallar con un error descriptivo que incluya la ruta esperada y la causa.

## R6 [No deseado] — Sin hoja candidata

SI ninguna hoja contiene las columnas requeridas, ENTONCES el sistema DEBE
fallar indicando las hojas revisadas y las columnas observadas.

## R7 [No deseado] — Hojas candidatas múltiples

SI más de una hoja contiene las columnas requeridas, ENTONCES el sistema DEBE
fallar indicando las hojas candidatas y solicitando resolver la ambigüedad.

## R8 [FN] — Salida canónica departamento

El sistema DEBE devolver un `DataFrame` con exactamente las columnas
`codigo_departamento` (texto, `strip`, preservando ceros significativos) y
`nombre` (texto, `strip` + mayúsculas), sin duplicados por
`codigo_departamento`.

## R9 [FN] — Salida canónica municipio

El sistema DEBE devolver un `DataFrame` con exactamente las columnas
`codigo_municipio` (texto, `strip`), `nombre` (texto, `strip` + mayúsculas) y
`departamento_id` (texto, `strip`, preservado verbatim sin reinterpretar su
dominio), sin duplicados por `codigo_municipio`.

## R10 [FN] — Omisión de filas inválidas

CUANDO una fila tenga un código nulo o vacío, un nombre nulo o vacío, o un
`departamento_id` nulo o vacío, el sistema DEBE omitirla y registrar la fila,
los valores originales y el motivo del rechazo.

## R11 [FN] — Deduplicación estable

CUANDO existan varias filas con la misma clave natural
(`codigo_departamento` o `codigo_municipio`), el sistema DEBE conservar la
primera ocurrencia y omitir las siguientes, registrando las filas duplicadas.

## R12 [FN] — Reporte de correspondencia municipio-departamento

CUANDO se lean ambos catálogos del mismo lote, el sistema DEBE reportar los
valores distintos de `departamento_id` presentes en municipios y cuántas filas
usan cada uno, sin descartar filas por falta de correspondencia con los
códigos de negocio observados.

## R13 [No deseado] — Resultado vacío

SI ninguna fila válida permanece después de las omisiones, ENTONCES el sistema
DEBE devolver un `DataFrame` vacío con las columnas canónicas y registrar el
resultado como fallo de calidad de datos.

## R14 [NF] — Sin efectos de persistencia

La lectura y transformación DEBE ejecutarse sin escribir en PostgreSQL ni en
otro destino persistente y DEBE retornar los `DataFrame`s y sus métricas.

## R15 [NF] — Métricas y logging reproducibles

El sistema DEBE reportar de forma estructurada (valor de retorno, no solo
texto de log) las filas de entrada, las filas de salida, las omitidas por
motivo y las duplicadas, y DEBE registrar mediante `logging` el archivo, hoja,
número de fila, valores originales y motivo de cada fila omitida, sin utilizar
`print`.
