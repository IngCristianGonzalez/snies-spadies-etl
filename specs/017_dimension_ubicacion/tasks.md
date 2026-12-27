# Tasks: 017 — Lectura y transformación dimensión ubicación

> SDD: sin código hasta aprobación humana del spec. Cada task cubre ≥1
> requirement; cada requirement tiene task de test.

- [x] T1 — Definir excepciones y contratos de entrada/salida de
  `etl/extract_ubicacion.py` (+ métricas estructuradas). Cubre: R1, R2, R5,
  R8, R9, R14, R15.
- [x] T2 — Implementar escaneo de hojas y detección de encabezado con alias
  hispanos. Cubre: R3, R4, R6, R7.
- [x] T3 — Implementar normalización (códigos texto+strip, nombres
  UPPER+strip, `departamento_id` verbatim) y selección canónica. Cubre: R8,
  R9.
- [x] T4 — Implementar omisión+logging de filas inválidas/vacías y
  deduplicación estable. Cubre: R10, R11, R13, R15.
- [x] T5 — Implementar reporte de distribución de `departamento_id` (R12) sin
  filtrar filas.
- [x] T6 — Integrar los lectores en `main_dimensiones.py` sin añadir carga a
  PostgreSQL. Cubre: R1, R2, R14.
- [x] T7 — Registrar la skill `docs/patterns/lector_dimensiones_robusto.md`.
  Cubre: transversal (harness).
- [x] T8 — Testear archivo inexistente/ilegible y hojas sin/ con múltiples
  candidatas. Cubre: R5, R6, R7.
- [x] T9 — Testear encabezado tras preamble, alias y columnas adicionales.
  Cubre: R3, R4.
- [x] T10 — Testear salida canónica, tipos texto y preservación de ceros.
  Cubre: R8, R9.
- [x] T11 — Testear omisión de inválidas/vacías, duplicados y resultado
  vacío con sus eventos de log. Cubre: R10, R11, R13, R15.
- [x] T12 — Testear reporte de distribución de `departamento_id` y ausencia
  de dependencia DB. Cubre: R12, R14.
- [x] T13 — Ejecutar compileall, Ruff y pytest aplicables; documentar
  evidencia R↔Tests en `progress/impl_017_dimension_ubicacion.md`. Cubre:
  R1-R15.
