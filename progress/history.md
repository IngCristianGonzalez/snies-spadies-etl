# Historial de sesiones

> Bitácora append-only. Cada sesión cerrada añade una entrada al final.
> No se editan entradas anteriores.
> Toda entrada DEBE incluir `Ejecutado por: {nombre} ({email})`.

---

---

## 2026-09-17 — 015 Dimensión sexo (spec + implementación + cierre)

- **Rama:** feature/015_dimension_sexo (base: main; commits 90fc655 spec_ready y
  2bc0de9 implementación)
- **Status:** done (SDD completo, spec aprobado por el humano)
- **Ejecutado por:** Kerin Mindiola (kerinmindiola@gmail.com)
- **Resumen:** Feature 015 con spec aprobado. Elicitación (7 decisiones): salida
  solo DataFrame, categoría SIN INFORMACION (9) para id_genero nulo/0/inválido
  (reemplaza la regla heredada → 3 TRANS), resolución en hechos y DDL
  tb_dim_sexo fuera de alcance (documentado), duplicado con descripción distinta
  aborta el lote, normalización UPPER+strip. Entregable: `etl/transform_sexo.py`
  (funciones puras, sin DB) e integración de `map_genero_codes` en
  `etl/transform.py`. 12 tests verdes; ruff limpio en archivos nuevos; deuda
  previa (B006, formato global) documentada, no refactorizada.
- **Evidencia:** `python -m compileall -q` OK; `python -m pytest tests/unit
  tests/data_quality -q` → 12 passed; `git diff --check` OK; smoke
  map_genero_codes [0,None,3,1,"x"] → [9,9,3,1,9]. Detalle en
  `progress/impl_015_dimension_sexo.md` y `progress/review_015_dimension_sexo.md`.
- **Pendiente:** integración a la rama base (a solicitud del humano); feature 014
  sigue in_progress por decisión del humano.

## 2026-09-08 — Harness agnóstico (bootstrap)

- **Rama:** feature/000_harness_agnostic (base: main, commit d012fac)
- **Status:** done (meta-trabajo, sin SDD)
- **Ejecutado por:** Cristian Alarcon Gonzalez (cristianjussepalarcongonzalez@gmail.com)
- **Resumen:** kickstart.json local creado (stack node); kickstart.json.example agnóstico (project.stack, runtime.tool, verification.steps con backend-build + frontend-build); init.sh reescrito agnóstico [0/5]–[5/5] con flag --full; AGENTS.md, CHECKPOINTS.md y .gitignore agnósticos (kickstart.json ignorado).
- **Evidencia:** `bash init.sh` exit 0 `[OK] Entorno listo`; `bash init.sh --full` exit 0 (nest build + ng build OK).
- **Pendiente:** Fase 2 — inventario real de las 12 ramas feature/* CU/RF en feature_list.json; lint backend excluido (903 errores prettier).
---

## 2026-09-08 — Fase 2: inventario de features (001)

- **Rama:** feature/001_feature_inventory (commit 37cbe8c)
- **Status:** done (auditoría, sin SDD, sdd:false en las 13)
- **Ejecutado por:** Cristian Alarcon Gonzalez (cristianjussepalarcongonzalez@gmail.com)
- **Resumen:** feature_list.json v2.0.0 con 13 features reales auditadas de git (11 done fusionadas PR #1–#14 salvo #5 tooling, 1 pending i18n-enAU-es sin fusionar, 1 in_progress fix/backend-lint). Contadores verificados, init.sh verde.
- **Evidencia:** python3 (13 features, ids únicos), `bash init.sh` exit 0.
---

## 2026-09-08 — index.html cuaderno didáctico (002)

- **Rama:** feature/002_index_notebook (commit 903f13e)
- **Status:** done (restyle visual, sin SDD)
- **Ejecutado por:** Cristian Alarcon Gonzalez (cristianjussepalarcongonzalez@gmail.com)
- **Resumen:** dashboard standalone con tema cuaderno pastel (papel con renglones + margen, Caveat/Kalam, stickers, badges semánticos en pastel, modal con cinta, timeline con estrellas, tema 3D claro por defecto). JS intacto salvo 3 líneas (título con 📓, tema inicial, bg container) y valores hex inline.
- **Evidencia:** node --check OK, http.server 200 para index.html (78KB) y feature_list.json.
---

## 2026-09-08 — fix árbol/dependencias del dashboard (002)

- **Rama:** feature/002_index_notebook (commit f249503)
- **Status:** done
- **Ejecutado por:** Cristian Alarcon Gonzalez (cristianjussepalarcongonzalez@gmail.com)
- **Resumen:** causa raíz = datos, no código. feature_list.json ahora tiene module (backend/frontend), priority (alta/media), type y 14 dependencias acíclicas; mensaje de error accionable si se abre sin servidor http.
- **Evidencia:** smoke test jsdom (10 filas pág.1, 13 nodos árbol, 14 aristas, grafo 13 filas) → SMOKE_OK; node --check OK; http 200.
---

## 2026-09-08 — fix 2 árbol/dependencias con file:// (002)

- **Rama:** feature/002_index_notebook (commit eac109f)
- **Status:** done
- **Ejecutado por:** Cristian Alarcon Gonzalez (cristianjussepalarcongonzalez@gmail.com)
- **Resumen:** el "sigue" era apertura con doble clic (file:// bloquea fetch → 0 nodos). JSON de 13 features embebido en index.html + init() con fallback + badge de fuente (en vivo/embebidos).
- **Evidencia:** jsdom en ambos modos → 13 nodos, 14 aristas, badge correcto, sin errores JS.

## 2026-12-27 — 017 Dimensión ubicación (lectura) + anexo Streamlit

- **Rama:** feature/017_dimension_ubicacion
- **Status:** done (spec aprobado por el humano; commits convencionales
  incrementales integrados a main a petición del humano)
- **Ejecutado por:** Cristian Alarcon Gonzalez (cristianjussepalarcongonzalez@gmail.com)
- **Resumen:** Lectores puros `read_dim_departamentos`/`read_dim_municipios`
  en `etl/extract_ubicacion.py` (hoja agnóstica, alias hispanos, códigos como
  texto con ceros preservados, omisión+logging, dedup estable, métricas
  estructuradas y distribución R12 de `departamento_id` verbatim sin
  reinterpretar). Integración en `main_dimensiones.py` sin añadir carga
  nueva (R14: decisión documentada en `progress/impl_017_dimension_ubicacion.md`).
  Anexo autorizado por el humano: `streamlit_app.py` sin DB + dependencia
  en `requirements.txt`. Inventario corregido: 015 pasa a `done` (PR #1 ya
  mergeado y constaba en este historial) y se recalculan contadores.
- **Evidencia:** pytest unit+data_quality 43 passed; ruff/format OK;
  compileall OK; smoke Streamlit headless HTTP 200. Detalle R↔Tests en
  `progress/impl_017_dimension_ubicacion.md`.
- **Pendiente:** resolución FK `departamento_id` contra
  `tb_dim_departamento.id` en la feature de persistencia; 014 sigue
  in_progress por decisión previa; 018 (ajuste dimensión tiempo) en cola.
