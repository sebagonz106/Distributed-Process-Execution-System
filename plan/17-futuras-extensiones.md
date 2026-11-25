# 17 — Registro de extensiones futuras (post-C7)

- **Fecha:** 2026-11-25
- **Estado:** vigente
- **Paso:** registro de extensiones candidatas tras el corte C7
- **Autor:** Juan Carlos (persona A, pista de control)

---

Este documento centraliza las extensiones que **no forman parte del alcance base** (R1–R9, cortes C0–C7) pero que:
- fueron analizadas durante el desarrollo,
- aportan valor demostrable al sistema,
- tienen diseño completo y riesgos identificados,
- pueden implementarse **después de la entrega** sin rediseñar la arquitectura.

Cada extensión recibe un identificador **Ex** y sigue la plantilla de la §2.

---

## 1. Índice de extensiones registradas

| ID  | Título                          | Requisito base | Estado       | Prioridad | Documento de diseño |
|-----|---------------------------------|----------------|--------------|-----------|---------------------|
| E1  | Deduplicación en vuelo (F9.6)   | R9 (extensión) | Propuesta    | Alta      | §3.1                |
| E2  | Índice canónico de caché (`cache_entries`) | R9 (extensión) | Propuesta | Media | §3.2 |
| E3  | Unificación de códigos de salida CLI | R5, R7, R1 (transversal) | Propuesta | Media | §3.3 |

> **Convención:** al añadir una nueva extensión, incrementar el número (E2, E3…), rellenar la fila en esta tabla y crear su sección en §3 usando la plantilla de §2.

---

## 2. Plantilla para nuevas extensiones (uso obligatorio)

Toda extensión nueva **debe** documentarse con las siguientes secciones, numeradas `D17.x` para sus decisiones:

### 2.1 Qué es y para qué sirve
- Definición en una frase.
- Escenario canónico (paso a paso).
- Diferencia con la funcionalidad base existente (tabla comparativa).

### 2.2 Análisis formal de pros y contras
| # | Beneficio / Coste | Justificación técnica |
|---|-------------------|----------------------|
| P1 | … | … |
| C1 | … | … |

### 2.3 Por qué NO está en el corte C7
- Lista de razones (alcance, dependencias, riesgos, prioridades).

### 2.4 Por qué DEBERÍA implementarse después
- Valor incremental.
- Infraestructura ya lista que lo habilita.
- Coste estimado.

### 2.5 Guía de implementación
#### 2.5.1 Decisiones de diseño (tabla `D17.x`)
| ID  | Decisión | Opción elegida | Razón |
|-----|----------|----------------|-------|
| D17.x | … | … | … |

#### 2.5.2 Cambios en componentes (tabla)
| Componente | Cambios |
|------------|---------|

#### 2.5.3 Algoritmo (pseudocódigo crítico)

#### 2.5.4 Manejo de casos frontera (reintentos, reinicios, caché, cancelación)

#### 2.5.5 Tests requeridos (mínimos para corte)
| Test | Descripción |

#### 2.5.6 Métricas de aceptación

### 2.6 Planificación sugerida
| Sprint | Entregable | Criterio de_done |

### 2.7 Riesgos residuales y mitigaciones
| Riesgo | Probabilidad | Impacto | Mitigación |

### 2.8 Conclusión y recomendación
- Veredicto: implementar / posponer / descartar.
- Condiciones de entrada (qué debe estar cerrado antes).

### 2.9 Trazabilidad
| Requisito | Feature | Estado | Evidencia |

---

## 3. Extensiones registradas

### 3.1 E1 — Deduplicación en vuelo (F9.6)

> **Origen:** feature F9.6 de `plan/01-analisis-de-features.md`; analizada en Fase 5 y Fase 8.  
> **Estado:** **Propuesta** — diseño completo, no implementada en C7.

#### 3.1.1 Qué es y para qué sirve

**Definición.** La **deduplicación en vuelo** (in-flight deduplication) es la capacidad del sistema para detectar que **dos o más tareas idénticas** (mismo comando, mismas entradas, mismos requisitos de recursos, mismo entorno) han sido enviadas al clúster **antes de que cualquiera de ellas haya terminado**, y hacer que **compartan una única ejecución** en lugar de lanzar instancias redundantes.

**Escenario canónico.**
1. El cliente envía el trabajo **W** que contiene las tareas **T₁** y **T₂**.
2. **T₁** y **T₂** son idénticas en su especificación completa (hash de especificación coincidente).
3. El coordinador recibe **T₁**, la pone en cola y lanza su ejecución en el trabajador **A**.
4. Antes de que **T₁** termine, el coordinador recibe **T₂**.
5. El coordinador detecta que **T₂** es duplicada de **T₁** (misma clave de deduplicación).
6. En lugar de encolar **T₂** en otro trabajador, el coordinador **vincula T₂ a la ejecución en curso de T₁**.
7. Cuando **T₁** termina (éxito o fallo), **T₂** recibe el mismo resultado **sin haber consumido recursos adicionales**.

**Diferencia con la caché normal (F9.1–F9.5).**

| Característica | Caché por contenido (F9.1–F9.5) | Deduplicación en vuelo (F9.6) |
|----------------|----------------------------------|-------------------------------|
| **Cuándo actúa** | Después de que una tarea termina y su resultado se guarda en el almacén. | Mientras la tarea original **aún se está ejecutando**. |
| **Clave** | Hash de entradas + especificación (clave de contenido, `action_key`). | La misma `action_key` (D17.1): una sola definición de «trabajo idéntico». |
| **Beneficio** | Evita re-ejecutar trabajo idéntico en trabajos **posteriores**. | Evita lanzar trabajo idéntico **concurrente** dentro del mismo trabajo o entre trabajos simultáneos. |
| **Garantía** | Resultado bit-a-bit idéntico al original. | Resultado bit-a-bit idéntico al original (misma ejecución). |
| **Coste de almacenamiento** | Requiere persistir artefactos y metadatos en `BlobStore` / `store`. | Solo requiere mantener una entrada en memoria en el coordinador mientras la tarea vuele. |

#### 3.1.2 Análisis formal de pros y contras

**Pros (beneficios).**

| # | Beneficio | Justificación |
|---|-----------|---------------|
| P1 | **Ahorro de recursos CPU/RAM/red** | Evita ejecutar la misma compilación o prueba pesada múltiples veces en paralelo. En CI/CD real, un mismo *workflow* puede disparar jobs idénticos en matrices; la deduplicación en vuelo elimina esa redundancia. |
| P2 | **Reducción de latencia cola-a-cola** | Las tareas duplicadas no esperan en cola ni compiten por trabajadores; reciben el resultado tan pronto como la original termina. |
| P3 | **Menor presión sobre el BlobStore** | Menos artefactos escritos y leídos (la tarea duplicada no genera su propia entrada en el almacén). |
| P4 | **Determinismo reforzado** | Garantiza que tareas idénticas en el mismo DAG producen **exactamente** la misma salida (misma ejecución, mismo entorno, misma semilla si la hay). |
| P5 | **Compatibilidad natural con reintentos** | Si la tarea original falla por `WORKER`/`NETWORK` y se reintenta, las tareas vinculadas siguen la misma suerte; no hay divergencia. |
| P6 | **Simplicidad conceptual para el usuario** | El cliente no necesita coordinar entre jobs; el sistema «hace lo correcto» automáticamente. |

**Contras (costes y riesgos).**

| # | Coste / Riesgo | Justificación |
|---|----------------|---------------|
| C1 | **Complejidad en el coordinador** | Requiere mantener un mapa en memoria `clave_dedupe → ejecución_en_vuelo`, gestionar ciclos de vida, limpieza en fallos y reinicios del coordinador (Fase 8 parte A). |
| C2 | **Estado adicional que reconciliar** | Si el coordinador cae y se recupera (diario SQLite), debe reconstruir el mapa de deduplicación en vuelo o aceptar que se pierda (ver §3.1.7). |
| C3 | **Acoplamiento temporal entre tareas** | La tarea duplicada **depende** de la original para su resultado; si la original se cancela por política externa, la duplicada también muere (semántica de «compartir suerte»). |
| C4 | **Dificultad de depuración** | Los logs y trazas muestran una sola ejecución para múltiples tareas; el usuario puede no entender por qué su tarea «no aparece» en el trabajador. |
| C5 | **Falsa deduplicación por colisión de hash** | Probabilidad despreciable con SHA-256, pero el diseño debe documentar que la clave es `sha256(spec_json)` y que una colisión implicaría compartir ejecución incorrecta. |
| C6 | **Interacción con caché persistente** | Si una tarea en vuelo tiene un duplicado en caché (ejecución previa), ¿se usa la caché o se espera la en vuelo? Requiere política clara (ver §3.1.5, D17.4). |
| C7 | **Impacto en aislamiento (R3)** | Compartir ejecución significa compartir contenedor/entorno; si la tarea original contamina el entorno (archivos temporales, estado global), la duplicada lo hereda. El sandbox actual (Fase 1) ya aísla por tarea, pero la deduplicación en vuelo **rompe** ese aislamiento intencionadamente. |

#### 3.1.3 Por qué NO se implementó en el sistema base (corte C7)

1. **Alcance mínimo viable (MVP)**: Los requisitos R1–R9 no exigen deduplicación en vuelo; la caché por contenido (F9.1–F9.5) cumple R9.
2. **Complejidad de estado distribuido**: El coordinador es *stateful* pero su estado persistente (diario SQLite) no fue diseñado para reconstruir mapas efímeros de ejecuciones en vuelo.
3. **Riesgo de acoplamiento oculto**: Compartir ejecución entre tareas rompe el modelo mental de «cada tarea se ejecuta en su sandbox aislado» (R3), lo que dificulta el razonamiento sobre fallos.
4. **Prioridad de la Fase 8 parte A**: La recuperación del coordinador (diario + replay) era prerrequisito para cualquier estado en memoria que valga la pena reconstruir; sin ella, la deduplicación en vuelo se pierde en cada reinicio.
5. **Pruebas de inyección de fallos insuficientes**: No hay harness para probar «dos tareas idénticas llegan con 50 ms de diferencia, la primera falla por WORKER, la segunda debe reintentar con la primera».
6. **Decisión explícita D09.3** (`plan/09-fase-5-fallos-y-reintentos.md`): «La deduplicación en vuelo queda fuera del alcance de la Fase 5 y se reevaluará en Fase 8 si el tiempo lo permite».

#### 3.1.4 Por qué DEBERÍA implementarse en Fase 8 (extensión)

1. **Valor demostrable en CI/CD real**: GitHub Actions y Buildkite no la tienen nativamente; sería una **ventaja competitiva** del sistema.
2. **Infraestructura ya lista**: Fase 8 parte A da recuperación del coordinador; el mapa en memoria puede reconstruirse repitiendo el diario (las tareas en vuelo aparecen como `DISPATCHED` sin `COMPLETED`).
3. **Bajo coste incremental**: ~200 líneas en `coordinator.py` + tests; no toca `executor`, `sandbox`, `BlobStore` ni `store`.
4. **Completitud de R9**: R9 dice «caché basada en contenido para evitar trabajo idéntico cuando las entradas no cambian»; la deduplicación en vuelo es la **extensión natural** al caso concurrente.

#### 3.1.5 Guía de implementación

**Decisiones de diseño (`D17.x`).**

| ID  | Decisión | Opción elegida | Razón |
|-----|----------|----------------|-------|
| D17.1 | **Clave de deduplicación** | La misma `action_key` de `dpes/hashing.py` (plan/16, D16.1). | Dos tareas solo pueden compartir ejecución si comparten trabajo; reutilizar la clave de acción evita una segunda definición de «idéntico» y deja la caché y el mapa en vuelo alineados. Recursos y plazo quedan fuera porque no cambian lo que el comando produce (D02.12). |
| D17.2 | **Ámbito de deduplicación** | **Global al clúster** (todas las tareas de todos los jobs). | Máximo ahorro: la clave identifica el trabajo, así que dos tareas iguales en jobs distintos comparten ejecución. |
| D17.3 | **Vida de la entrada en mapa** | Desde `DISPATCHED` hasta `COMPLETED` / `FAILED` / `CANCELLED` de la tarea original. | Limpieza determinista; no hay fugas. |
| D17.4 | **Política caché vs. en vuelo** | **En vuelo gana**: si hay tarea en vuelo con la misma clave, se vincula a ella **aunque exista entrada en caché**. | Evita divergencia: la en vuelo puede tener fallos transitorios que la caché no refleja; además, la en vuelo es más fresca (mismo código, mismo entorno actual). |
| D17.5 | **Semántica de fallo compartido** | Si la tarea original falla con `TASK` (código de salida ≠ 0), la duplicada **también falla con TASK** (mismo código, mismos logs/artefactos). Si falla con `WORKER`/`NETWORK`/`TIMEOUT`, la duplicada **sigue a la original en su reintento** (misma suerte). | Consistencia fuerte; evita que una duplicada «tenga suerte» y pase mientras la original falla. |
| D17.6 | **Límite de tareas vinculadas** | Sin límite duro; se registra el número de vinculadas por clave y se avisa en el log al pasar de un tope configurable. | Los casos patológicos se detectan por observabilidad; un tope duro necesitaría una política de rechazo que nadie ha pedido. |
| D17.7 | **Persistencia del mapa** | **No persistir** en el diario SQLite. En reinicio del coordinador, el mapa se reconstruye escaneando tareas en estado `DISPATCHED` / `RUNNING` sin `COMPLETED`. | El diario ya tiene esa info; persistir el mapa duplicaría estado y complicaría la reconciliación. |
| D17.8 | **Observabilidad** | Eventos con `dpes.log.event` (`dedup wait`, `dedup release`, con la clave y la ejecución original) y, en la vista, `tasks[t].dedup_waiters`. | D10.4–D10.6: los módulos con efectos registran con `event`; no se añaden dependencias ni servicios de métricas (regla 3, D02.13). |

**Cambios en componentes.**

| Componente | Cambios |
|------------|---------|
| `dpes/coordinator.py` | Nuevo atributo `_inflight_dedupe: dict[str, InFlightEntry]` donde `InFlightEntry = (task_id_original, set[task_id_vinculadas], asyncio.Event terminado)`. Lógica en `_dispatch_ready()` antes de encolar en Ray. Nuevo método `_on_task_terminal(task_id, result)` que notifica a vinculadas y limpia entrada. |
| `dpes/messages.py` | Ninguno (la clave se computa desde `TaskSpec` existente). |
| `dpes/scheduler.py` | Ninguno (el grafo no cambia; la deduplicación es decisión de despacho). |
| `dpes/log.py` | Ninguno: se reutiliza `event` y sus niveles (D10.4). |
| `tests/integration/test_inflight_dedupe.py` | Suite completa (ver §3.1.5). |

**Algoritmo (pseudocódigo).**

```python
# En Coordinator._dispatch_ready(task_id: str) -> None
spec = self._tasks[task_id].spec
# La misma clave que usa la caché (D17.1): una sola definición de «trabajo idéntico».
# `inputs` es el mapa de la ronda, con los digests de las dependencias ya resueltos.
key = action_key(spec.command, spec.env, spec.inputs, spec.outputs,
                 self._platform_id)

if key in self._inflight_dedupe:
    original_id, linked_set, done_evt = self._inflight_dedupe[key]
    linked_set.add(task_id)
    self._log.event_dedupe_hit(key, original_id, task_id)
    metrics.inflight_dedupe_hits_total.inc()
    # No lanzar en Ray; esperar a que la original termine
    async def wait_and_propagate():
        await done_evt.wait()
        result = self._task_results[original_id]  # ya guardado por _on_task_terminal
        self._complete_task(task_id, result)      # mismo resultado, misma vista
    asyncio.create_task(wait_and_propagate())
    return

# No hay duplicado en vuelo: lanzar normalmente
self._inflight_dedupe[key] = (task_id, {task_id}, asyncio.Event())
self._log.event_dedupe_miss(key, task_id)
metrics.inflight_dedupe_misses_total.inc()
ray_task = executor.execute.remote(spec, ...)  # lanza en Ray
self._ray_futures[task_id] = ray_task
```

```python
# En Coordinator._on_task_terminal(task_id: str, result: TaskResult) -> None
# Buscar clave de esta tarea
key = self._task_key[task_id]  # guardado en _dispatch_ready
if key in self._inflight_dedupe:
    original_id, linked_set, done_evt = self._inflight_dedupe.pop(key)
    done_evt.set()
    metrics.inflight_dedupe_linked_gauge.dec(len(linked_set) - 1)
    for dup_id in linked_set:
        if dup_id != original_id:
            self._log.event_dedupe_release(key, original_id, dup_id)
            self._complete_task(dup_id, result)  # propaga resultado idéntico
```

**Manejo de reintentos.**
- La tarea original puede reintentar (política R8). El mapa `_inflight_dedupe` **permanece vigente** durante todos los reintentos de la original.
- Las tareas vinculadas **esperan el resultado final** (tras agotar reintentos o éxito).
- Si la original agota reintentos y queda `FAILED(WORKER|NETWORK|TIMEOUT)`, las vinculadas reciben ese mismo fallo.
- Si la original es `CANCELLED` (por timeout global del job o señal externa), las vinculadas reciben `CANCELLED`.

**Tests requeridos (mínimos para cerrar E1).**

| Test | Descripción |
|------|-------------|
| `test_dedupe_basic` | Dos tareas idénticas en mismo job; segunda llega antes de que la primera termine → comparten ejecución, mismo resultado. |
| `test_dedupe_across_jobs` | Job A y Job B envían tarea idéntica concurrentemente → comparten ejecución. |
| `test_dedupe_retry_shared` | Original falla `WORKER`, reintenta y pasa → vinculada recibe éxito final. |
| `test_dedupe_task_failure` | Original falla `TASK` (exit code 1) → vinculada falla `TASK` con mismo código/logs. |
| `test_dedupe_cache_precedence` | Existe entrada en caché para la clave; llega tarea y hay otra en vuelo → se usa la en vuelo (D17.4). |
| `test_dedupe_coordinator_restart` | Coordinador reinicia (Fase 8A) con tareas en `DISPATCHED`/`RUNNING` → mapa se reconstruye y deduplicación sigue funcionando. |
| `test_dedupe_cancel_propagation` | Job cancelado → original `CANCELLED` → vinculadas `CANCELLED`. |
| `test_dedupe_events` | Los eventos `dedup wait` / `dedup release` y la vista muestran la espera y la adopción. |

**Métricas de aceptación.**
- **Cobertura**: ≥ 90 % en `coordinator.py` líneas nuevas.
- **Latencia añadida**: < 1 ms en `_dispatch_ready` (hash + dict lookup).
- **Memoria**: < 1 KB por entrada en vuelo (clave + referencias).
- **Cero regresiones**: Todas las pruebas de C0–C7 siguen en verde.

#### 3.1.6 Planificación sugerida para Fase 8 (extensión)

| Sprint | Entregable | Criterio de_done |
|--------|------------|------------------|
| **Sprint 1** (2 días) | Implementación núcleo: mapa, clave, hit/miss, propagación de resultado. Tests unitarios de `coordinator.py` (mockeando Ray). | `py -m unittest tests.unit.test_coordinator_dedupe` en verde. |
| **Sprint 2** (2 días) | Integración con Ray: `test_dedupe_basic`, `test_dedupe_across_jobs` en clúster Docker. Eventos y vista. | `docker compose ... exec head python -m unittest tests.integration.test_inflight_dedupe` en verde. |
| **Sprint 3** (1 día) | Reintentos y fallos compartidos: `test_dedupe_retry_shared`, `test_dedupe_task_failure`. | Tests de integración correspondientes en verde. |
| **Sprint 4** (1 día) | Recuperación tras reinicio coordinador: `test_dedupe_coordinator_restart`. Documentación en `plan/17-futuras-extensiones.md` (este doc) y actualización de `PROGRESO.md`. | Suite de E1 en verde en CI; `PROGRESO.md` actualizado. |

**Total estimado**: 6 días-hombre (1 persona).  
**Paralelizable**: Sprint 1–2 son secuenciales; Sprint 3–4 pueden solaparse con T5 (comparación arquitectónica) de la Fase 8 parte A.

#### 3.1.7 Riesgos residuales y mitigaciones

| Riesgo | Probabilidad | Impacto | Mitigación |
|--------|--------------|---------|------------|
| R1: Fuga de entradas en mapa (tarea original nunca termina) | Baja | Media (memoria) | Timeout global del job (ya existe) limpia tareas huérfanas; añadir `max_inflight_age` configurable (default 24 h) con limpieza periódica. |
| R2: Condición de carrera entre `_dispatch_ready` y `_on_task_terminal` | Media | Alta (duplicada se lanza en Ray y también se vincula) | Usar `asyncio.Lock` por clave o `dict.setdefault` atómico + evento; test de estrés con 100 tareas concurrentes idénticas. |
| R3: Colisión de hash SHA-256 | Despreciable | Catastrófica (ejecución compartida incorrecta) | Documentar que la clave es `sha256`; en entorno adversarial, usar `sha3_256` o añadir `spec_version` en la clave. |
| R4: Divergencia semántica con caché persistente | Media | Media | Política D17.4 clara y testeada (`test_dedupe_cache_precedence`); log `WARN` si hay entrada en caché y se usa en vuelo. |
| R5: Dificultad para depurar en producción | Alta | Baja | Logs estructurados `dedupe_hit`/`release` con `task_id` original y duplicada; herramienta CLI `dpes.cli dedupe-status <job_id>` para inspeccionar. |

#### 3.1.8 Conclusión y recomendación

La **deduplicación en vuelo (F9.6)** es una extensión **de alto valor y coste moderado** que encaja naturalmente en la arquitectura tras la Fase 8 parte A (recuperación del coordinador). No es requerida por los requisitos base (R1–R9), pero **eleva el sistema a nivel de CI/CD profesional** (GitHub Actions, Buildkite no la tienen).

**Recomendación**: Implementar en Fase 8 como **extensión opcional (E1)**, condicionada a:
1. Que la Fase 8 parte A (recuperación coordinador) esté **cerrada y en verde en CI**.
2. Que queden **≥ 4 días-hombre** antes de la congelación (2026-11-29).
3. Que los tests de estrés (R2) pasen en el clúster Docker.

Si no se cumplen, documentar como **deuda técnica conocida** en `plan/17-futuras-extensiones.md` (este documento) y reevaluar en siguiente iteración del proyecto.

#### 3.1.9 Trazabilidad

| Requisito | Feature | Estado | Evidencia |
|-----------|---------|--------|-----------|
| R9 (extensión) | F9.6 Deduplicación en vuelo | **Propuesta** | Este documento (`plan/17-futuras-extensiones.md`) §3.1 |
| — | D17.1–D17.8 | Decisiones de diseño | §3.1.5 |
| — | Tests C8 | Planificados | §3.1.5 |
| — | Riesgos | Identificados | §3.1.7 |

> **Nota**: Este documento **no** implica compromiso de implementación. Sirve como especificación completa para que, si se decide abordar F9.6, el trabajo sea directo y sin ambigüedades.

---

### 3.2 E2 — Índice canónico de caché (`cache_entries`)

> **Origen:** la caché de C7 (R9) guarda la clave de acción en la propia fila del resultado y la busca con un índice parcial **no único** (plan/16, D16.2).
> **Estado:** **Propuesta** — diseño completo, no implementada en C7.

#### 3.2.1 Qué es y para qué sirve

**Definición.** Una tabla `cache_entries` con **una fila por clave de acción** (`cache_key` como clave primaria) que apunta al resultado confirmado que la caché sirve, en lugar de deducir la entrada de caché buscando «cualquier fila de `results` con esta clave».

**Escenario canónico.**
1. El sistema lleva meses acumulando resultados; la tabla `results` tiene varias filas con la misma `cache_key` (dos jobs compilaron lo mismo).
2. El operador quiere **liberar las entradas dormidas** para que el volumen no crezca sin control.
3. La evicción borra filas de `cache_entries` —una por clave— y deja `results` intacto: los resultados confirmados siguen siendo consultables por `(job, task, round)` y la regla «un resultado por tarea» no se toca.

**Diferencia con la caché de C7.**

| Característica | Caché de C7 (D16.2) | Índice canónico (E2) |
|----------------|---------------------|----------------------|
| **Dónde vive la entrada** | En la fila del resultado (`results.cache_key`) | En una tabla aparte, una fila por clave |
| **Duplicados por clave** | Varias filas exitosas con la misma clave | Exactamente una fila por clave |
| **Evicción / TTL** | No prevista (F3.7, D01.8, prioridad W) | `DELETE FROM cache_entries`, sin tocar resultados |
| **Lectura** | `SELECT ... FROM results WHERE cache_key = ? AND succeeded = 1 LIMIT 1` | `SELECT r.* FROM cache_entries c JOIN results r ON ...` |
| **Métricas por clave** | Requiere agregación sobre `results` | Contadores en la propia entrada (`hits`, `created_at`) |

#### 3.2.2 Análisis formal de pros y contras

| # | Beneficio / Coste | Justificación técnica |
|---|-------------------|----------------------|
| P1 | Una sola fuente de verdad para «qué resultado sirve la caché» | Elimina la ambigüedad de tener N filas candidatas y elegir una con `LIMIT 1`. |
| P2 | Evicción y TTL sin tocar resultados | `results` es el registro de confirmaciones (S1, plan/02 D02.10); borrar de ahí por política de caché sería incorrecto. |
| P3 | Métricas por clave baratas | `hits` y `created_at` viven en la entrada; no hay que agregar `results`. |
| P4 | Punto de anclaje para E1 | El mapa en vuelo puede consultar primero `cache_entries` y luego el estado en memoria, con una política explícita (D17.4). |
| C1 | Dos tablas y dos sentencias | Añade una escritura por resultado exitoso a la transacción de `save`, y un JOIN en la lectura. |
| C2 | Migración | Hay que poblar la tabla nueva desde `results` y decidir qué hacer con la columna `cache_key` heredada. |
| C3 | Riesgo de divergencia entre las dos tablas | Si una escritura no es atómica, una entrada puede apuntar a un resultado inexistente; se mitiga con la FK y una sola transacción. |
| C4 | Complejidad fuera de R1–R9 | No la pide ningún requisito; es infraestructura para funciones de prioridad W. |

#### 3.2.3 Por qué NO está en el corte C7

1. **No hace falta para R9**: la consulta sobre `results` ya devuelve un acierto correcto.
2. **El crecimiento está acotado en la práctica**: un acierto de caché no ejecuta ni escribe; solo un *miss* crea fila, y un `action_key` repetido solo genera filas nuevas cuando varias tareas distintas lo ejecutan de verdad.
3. **La evicción es prioridad W** (F3.7 / D01.8) y C7 no la incluye.
4. **Dos tablas antes de tener evicción** sería optimización prematura; el índice parcial no único mantiene `O(log n)` la lectura.

#### 3.2.4 Por qué DEBERÍA implementarse después

1. **Requisito real de operación**: un almacén persistente sin política de caducidad acaba creciendo; E2 es la base mínima para acotarlo.
2. **Habilita E1 con una política clara** de caché frente a en-vuelo (D17.4).
3. **Migración trivial y reversible**: `results` conserva la columna, así que la vuelta atrás es borrar la tabla nueva.
4. **Coste bajo**: ~80 líneas en `store.py` + pruebas; el resto del sistema no cambia.

#### 3.2.5 Guía de implementación

**Decisiones de diseño (`D17.x`).**

| ID  | Decisión | Opción elegida | Razón |
|-----|----------|----------------|-------|
| D17.9 | **Esquema** | `cache_entries(cache_key TEXT PRIMARY KEY, job TEXT, task TEXT, round INTEGER, created_at REAL NOT NULL DEFAULT 0, hits INTEGER NOT NULL DEFAULT 0, FOREIGN KEY (job, task, round) REFERENCES results(job, task, round))` con `PRAGMA foreign_keys = ON` | Una fila por clave; la FK impide entradas huérfanas. |
| D17.10 | **Población** | En la misma transacción que `ResultLog.save`: `INSERT OR IGNORE INTO cache_entries (cache_key, job, task, round, created_at) VALUES (?, ?, ?, ?, ?)` cuando el resultado tuvo éxito | Atómico con la confirmación; `OR IGNORE` deja la primera entrada como canónica. |
| D17.11 | **Lectura** | `SELECT r.result FROM cache_entries c JOIN results r USING (job, task, round) WHERE c.cache_key = ?` y `UPDATE cache_entries SET hits = hits + 1` | Una sola fila candidata; el contador da la métrica sin agregar. |
| D17.12 | **Migración desde C7** | `INSERT OR IGNORE INTO cache_entries SELECT cache_key, job, task, round, 0 FROM results WHERE succeeded = 1 AND cache_key IS NOT NULL ORDER BY round` | Un solo comando; `created_at = 0` marca las entradas heredadas para que la primera evicción las trate como candidatas. |
| D17.13 | **Evicción** | `DELETE FROM cache_entries WHERE created_at < ?` (o por antigüedad de `hits`) en un barrido periódico; `results` nunca se toca | Borrar de `results` rompería S1; la caché es un índice, no el registro de confirmaciones. |

**Cambios en componentes.**

| Componente | Cambios |
|------------|---------|
| `dpes/store.py` | Tabla nueva en el esquema, migración, población en `save`, lectura en `get_by_cache_key`, método `evict(max_age_s)`. La columna `results.cache_key` se conserva como respaldo y para reconstruir la tabla si hace falta. |
| `dpes/coordinator.py` | Ninguno: el actor `BlobStore` ya expone `cached` (`get_by_cache_key`); cambia solo su implementación. |
| `tests/unit/test_store.py` | Casos de población, lectura con JOIN, migración y evicción. |

**Algoritmo (pseudocódigo).**

```python
def save(self, key, result, cache_key=None):
    with self._write_transaction():           # una sola transacción
        inserted = self._insert_result(key, result, cache_key)
        if inserted and cache_key and result.succeeded:
            self._db.execute(
                "INSERT OR IGNORE INTO cache_entries "
                "(cache_key, job, task, round, created_at) VALUES (?, ?, ?, ?, ?)",
                (cache_key, key.job_id, key.task, key.round, time.time()),
            )

def get_by_cache_key(self, cache_key):
    row = self._db.execute(
        "SELECT r.result FROM cache_entries c "
        "JOIN results r USING (job, task, round) WHERE c.cache_key = ?",
        (cache_key,),
    ).fetchone()
    if row:
        self._db.execute("UPDATE cache_entries SET hits = hits + 1 WHERE cache_key = ?", (cache_key,))
    return _decode(row[0]) if row else None
```

**Manejo de casos frontera.**
- **Reinicio del coordinador**: la tabla es persistente; no hay estado efímero que reconstruir.
- **Escritura concurrente de dos jobs**: `INSERT OR IGNORE` deja la primera entrada; ambas filas de `results` se conservan.
- **Evicción durante una lectura**: la FK y el orden `DELETE` → siguiente `JOIN` evitan servir una entrada borrada.
- **Resultado borrado de `results`**: hoy no ocurre (nunca se borra un resultado confirmado); si ocurriera, la FK lo impide.

**Tests requeridos (mínimos para cerrar E2).**

| Test | Descripción |
|------|-------------|
| `test_entry_created_with_success` | Un éxito con clave crea exactamente una fila en `cache_entries`. |
| `test_entry_not_created_for_failure` | Un fallo no crea entrada aunque reciba clave. |
| `test_duplicate_key_keeps_one_entry` | Dos tareas con el mismo trabajo: una entrada canónica, dos filas en `results`. |
| `test_lookup_uses_canonical_entry` | La lectura devuelve el resultado apuntado y suma `hits`. |
| `test_migration_from_results` | Una base de C7 migra sus claves existentes con `created_at = 0`. |
| `test_eviction_leaves_results_intact` | Tras evacuar, `get(job, task, round)` sigue devolviendo el resultado. |

**Métricas de aceptación.**
- Cobertura ≥ 90 % en las líneas nuevas de `store.py`.
- Latencia de lectura dentro del 20 % de la consulta actual (JOIN por PK + índice).
- Cero regresiones en C0–C7.

#### 3.2.6 Planificación sugerida

| Sprint | Entregable | Criterio de_done |
|--------|------------|------------------|
| **Sprint 1** (1 día) | Esquema, migración y población en `save`; pruebas unitarias. | `py -m unittest tests.unit.test_store` en verde. |
| **Sprint 2** (1 día) | Lectura canónica, contador de `hits`, evicción y pruebas; actualización de `plan/16` y `plan/00`. | Suite completa en verde y `plan/` actualizado. |

**Total estimado:** 2 días-hombre (1 persona).

#### 3.2.7 Riesgos residuales y mitigaciones

| Riesgo | Probabilidad | Impacto | Mitigación |
|--------|--------------|---------|------------|
| Divergencia entre `cache_entries` y `results` | Baja | Media (acierto incorrecto) | FK + una sola transacción; prueba de escritura fallida que no deja entrada. |
| Evicción demasiado agresiva | Media | Baja (más ejecuciones) | Umbral configurable y métrica de *misses* para calibrar; nunca se borra `results`. |
| Migración lenta en una base grande | Baja | Baja (arranque) | Ocurre una vez; `INSERT ... SELECT DISTINCT` sobre un índice ya existente. |

#### 3.2.8 Conclusión y recomendación

Es una extensión **de bajo coste y alto valor operativo**: convierte la caché de C7 en un índice explícito, con una entrada por clave, sin tocar el registro de resultados. No la pide ningún requisito, pero es el paso natural cuando se quiera **caducidad, evicción, métricas por clave o deduplicación en vuelo**.

**Recomendación:** posponer a después de la entrega, y abordarla **antes o junto con E1** si se implementa la deduplicación en vuelo. Condición de entrada: C7 cerrado y en verde.

#### 3.2.9 Trazabilidad

| Requisito | Feature | Estado | Evidencia |
|-----------|---------|--------|-----------|
| R9 (extensión) | Caché con índice canónico | **Propuesta** | Este documento (`plan/17-futuras-extensiones.md`) §3.2 |
| — | D17.9–D17.13 | Decisiones de diseño | §3.2.5 |
| — | Riesgos | Identificados | §3.2.7 |

---

### 3.3 E3 — Unificación de códigos de salida del CLI

> **Origen:** decisión D15.7 (`plan/15-fase-4-logs.md`) definió códigos de salida granulares para `logs` (0=éxito, 1=error HTTP, 2=404, 3=conexión); el resto de comandos (`submit`, `status`, `artifacts`, `wait`, `cache-stats`) devuelven 3 para **cualquier** error (ver `dpes/cli.py:_failure_code`).  
> **Estado:** **Propuesta** — deuda técnica conocida documentada en `_failure_code` (línea 215-216 de `cli.py`).

#### 3.3.1 Qué es y para qué sirve

**Definición.** Unificar el esquema de códigos de salida en **todos** los subcomandos del CLI para que el usuario (o un script envolvente) pueda distinguir programáticamente entre: *no encontrado* (404), *error del servidor/gateway* (4xx/5xx salvo 404), *problema de red* (gateway inalcanzable) y *éxito*.

**Escenario canónico.**
1. Un script CI invoca `py -m dpes.cli status <job_id>`.
2. Si el job no existe → exit 2 (`{"error": "unknown job"}`).
3. Si el gateway responde 500/503 → exit 1 (reintentar tiene sentido).
4. Si no hay conectividad → exit 3 (problema de infraestructura, no del job).
5. El script puede actuar distinto según el código sin parsear stderr.

**Diferencia con el estado actual.**

| Comando | Actual (`_failure_code`) | Propuesto (D15.7 extendido) |
|---------|--------------------------|-----------------------------|
| `logs` | 0/1/2/3 según causa (D15.7) | Sin cambios |
| `status` | 3 para todo (incluye 404) | 0=ok, 2=404, 1=HTTP error, 3=red |
| `artifacts` | 3 para todo | 0=ok, 2=404 job/task, 1=HTTP error, 3=red |
| `submit` | 3 para todo | 0=ok, 1=HTTP error (400/500), 3=red (404 improbable en POST) |
| `wait` | 3 para todo | 0=SUCCEEDED, 1=FAILED, 2=ERROR, 3=red (ya usa EXIT_BY_STATE en éxito) |
| `cache-stats` | 3 para todo | 0=ok, 2=404, 1=HTTP error, 3=red |

#### 3.3.2 Análisis formal de pros y contras

**Pros (beneficios).**

| # | Beneficio | Justificación |
|---|-----------|---------------|
| P1 | **Automatización robusta** | Scripts CI/CD pueden reaccionar distinto a «job no existe» vs «gateway caído» sin regex sobre stderr. |
| P2 | **Consistencia con `logs`** | El comando mejor documentado (D15.7) ya lo hace; el resto queda alineado. |
| P3 | **Depuración más rápida** | El código de salida dice «qué pasó» antes de leer el mensaje de error. |
| P4 | **Compatible hacia atrás** | Los códigos 0, 1, 2, 3 ya existen; solo se amplía su uso. |
| P5 | **Cumple D15.7 en su totalidad** | La decisión original decía «el resto de comandos… es deuda técnica». |

**Contras (costes y riesgos).**

| # | Coste / Riesgo | Justificación |
|---|----------------|---------------|
| C1 | **Cambio de comportamiento** | Scripts existentes que esperan 3 en 404 recibirán 2; requiere aviso en *release notes*. |
| C2 | **`submit` y `wait` semánticas distintas** | `submit` ya reintenta con idempotency key; 404 en POST es improbable. `wait` ya usa 0/1/2 por estado final del job; solo falta 3 para red. |
| C3 | **Pruebas a actualizar** | Tests unitarios de `cli.py` que asumen 3 genérico deben adaptarse. |

#### 3.3.3 Por qué NO está en el corte C7

1. **Alcance**: D15.7 solo cubre `logs` (Fase 4). El resto se marcó explícitamente como «deuda técnica pendiente» en `_failure_code` (comentario línea 215-216).
2. **Prioridad**: Fase 7 (caché) y Fase 8A (recuperación coordinador) tenían precedencia.
3. **Riesgo bajo**: Es cambio solo en `_failure_code` y tests asociados; no toca arquitectura ni protocolos.

#### 3.3.4 Por qué DEBERÍA implementarse después

1. **Cierra deuda técnica explícita** del código (comentario en `cli.py:215-216`).
2. **Mejora UX de automatización** sin cambiar API ni arquitectura.
3. **Coste bajo**: ~50 líneas en `_failure_code` + tests unitarios; 1 día-hombre.
4. **Habilita CI/CD profesional**: usuarios pueden escribir `|| exit $?` confiando en semántica POSIX estándar.

#### 3.3.5 Guía de implementación

**Decisiones de diseño (`D17.x`).**

| ID  | Decisión | Opción elegida | Razón |
|-----|----------|----------------|-------|
| D17.14 | **Mapeo 404 → exit 2** | En `_failure_code`, si `error.status == 404` → `EXIT_NOT_FOUND` (2) para **todos** los comandos excepto `logs` (ya lo hace). | Alinea con D15.7; 404 = recurso inexistente = error del cliente, no del servidor. |
| D17.15 | **Mapeo HTTP 4xx/5xx (salvo 404) → exit 1** | `RequestFailed` con `status` en 400-599 ≠ 404 → `EXIT_HTTP_ERROR` (1). | Error del gateway/servidor; reintentar puede ayudar. |
| D17.16 | **Mapeo red/gateway inalcanzable → exit 3** | `GatewayUnreachable` / `OSError` → `EXIT_REQUEST_FAILED` (3). | Problema de infraestructura; no reintentar ciegamente. |
| D17.17 | **`wait` conserva EXIT_BY_STATE en éxito** | 0/1/2 según estado final del job; solo añade 3 para fallo de red. | Ya implementado; compatibilidad total. |
| D17.18 | **`submit` no usa 404** | POST `/jobs` no da 404 en uso normal; si ocurre, tratar como exit 1. | 404 en POST indica endpoint equivocado, no «recurso no encontrado». |

**Cambios en componentes.**

| Componente | Cambios |
|------------|---------|
| `dpes/cli.py` | Reescribir `_failure_code(error, command)` para distinguir `error.status` en todos los comandos; mover constantes `EXIT_*` al tope (ya están). Añadir docstring con tabla de mapeo. |
| `tests/unit/test_cli.py` | Actualizar `LogsTest` y añadir `ExitCodesTest` que verifique cada comando contra cada clase de error (mock HTTP 404, 500, URLError). |

**Algoritmo (pseudocódigo).**

```python
def _failure_code(error, command):
    # 1. Sin respuesta del gateway (red / coordinator reiniciando)
    if isinstance(error, GatewayUnreachable):
        return EXIT_REQUEST_FAILED  # 3

    # 2. Respuesta HTTP con código de estado
    if isinstance(error, RequestFailed) and error.status is not None:
        if error.status == 404:
            return EXIT_NOT_FOUND          # 2
        # 4xx/5xx salvo 404
        return EXIT_HTTP_ERROR             # 1

    # 3. Otros errores de red (timeout, DNS, etc.)
    if isinstance(error, OSError):
        return EXIT_REQUEST_FAILED         # 3

    # Fallback conservador
    return EXIT_REQUEST_FAILED
```

**Manejo de casos frontera.**
- **`wait`**: ya devuelve 0/1/2 según estado final (EXIT_BY_STATE). Si `_poll` agota el grace period → lanza `NoAnswer` (subclase de `RequestFailed` sin status) → cae en caso 3 (exit 3). Correcto.
- **`submit`**: reintenta 3 veces con idempotency key antes de fallar. Si el último intento da 404 (endpoint equivocado) → exit 1 (error del servidor/cliente), no 2.
- **`artifacts`**: usa `view` ya obtenido; si el task no existe en la vista, falla antes de llegar a `_failure_code`. Si el blob da 404 → exit 2.

**Tests requeridos (mínimos para cerrar E3).**

| Test | Descripción |
|------|-------------|
| `test_status_404_exit2` | `status` con job inexistente → exit 2. |
| `test_status_500_exit1` | `status` con gateway devolviendo 500 → exit 1. |
| `test_status_unreachable_exit3` | `status` sin gateway → exit 3. |
| `test_artifacts_404_exit2` | `artifacts` con task inexistente → exit 2. |
| `test_submit_500_exit1` | `submit` con gateway 500 → exit 1. |
| `test_wait_unreachable_exit3` | `wait` sin gateway → exit 3 (ya cubierto por `NoAnswer`). |
| `test_logs_unchanged` | `logs` mantiene 0/1/2/3 actuales (regresión). |

**Métricas de aceptación.**
- Cobertura 100 % de `_failure_code` en `test_cli.py`.
- Cero regresiones en tests existentes de `cli.py`.
- Documentación en `docs/TECHNICAL_REPORT.md` (sección 4.4) actualizada con tabla completa.

#### 3.3.6 Planificación sugerida

| Sprint | Entregable | Criterio de_done |
|--------|------------|------------------|
| **Sprint 1** (0.5 días) | Reescritura `_failure_code`, actualización de constantes y docstring. Tests unitarios nuevos. | `py -m unittest tests.unit.test_cli.ExitCodesTest` en verde. |
| **Sprint 2** (0.5 días) | Verificación manual en clúster Docker: cada comando contra 404/500/red. Actualización de `docs/TECHNICAL_REPORT.md` §4.4. | Tabla de códigos de salida en manual coincide con implementación. |

**Total estimado:** 1 día-hombre (1 persona).  
**Paralelizable:** independiente de E1/E2; puede hacerse en paralelo con T5 (comparación arquitectónica).

#### 3.3.7 Riesgos residuales y mitigaciones

| Riesgo | Probabilidad | Impacto | Mitigación |
|--------|--------------|---------|------------|
| Scripts CI existentes rompen al recibir 2 en vez de 3 | Media | Baja (fallo visible en CI) | Documentar en *release notes* y CHANGELOG; ventana de aviso en PR. |
| `submit` recibe 404 por proxy mal configurado | Baja | Media | Tratar 404 en POST como exit 1 (error de configuración), no 2. |
| Inconsistencia futura si se añaden comandos | Baja | Baja | Plantilla de nuevo comando incluye `_failure_code` en revisión de código. |

#### 3.3.8 Conclusión y recomendación

La **unificación de códigos de salida del CLI (E3)** es una extensión **de bajo coste, alto impacto en usabilidad y deuda técnica explícita** en el código. No toca arquitectura, solo la capa de presentación (`cli.py`).

**Recomendación**: Implementar en **primer sprint post-entrega** (o en Fase 8 si queda hueco antes de congelación), ya que:
1. Cierra deuda técnica documentada desde D15.7.
2. Mejora automatización CI/CD de usuarios finales.
3. Coste ~1 día-hombre, riesgo bajo, tests aislados.

Condición de entrada: C7 cerrado y `cli.py` estable (sin cambios pendientes en comandos).

#### 3.3.9 Trazabilidad

| Requisito | Feature | Estado | Evidencia |
|-----------|---------|--------|-----------|
| R5, R7, R1 (transversal) | Unificación exit codes CLI | **Propuesta** | Este documento §3.3; `dpes/cli.py:_failure_code` línea 215-216 |
| — | D17.14–D17.18 | Decisiones de diseño | §3.3.5 |
| — | Tests | Planificados | §3.3.5 |

---

## 4. Espacio reservado para futuras extensiones

> **Instrucción:** Para añadir una nueva extensión (E3, E4, …):
> 1. Añadir una fila en la tabla del **§1 Índice**.
> 2. Crear una sección **§3.x** siguiendo **exactamente** la plantilla del **§2**.
> 3. Numerar sus decisiones como `D17.y` continuando la secuencia.
> 4. Actualizar esta sección con una referencia a la nueva sección.

### 4.1 E4 — [Título de la extensión]

*[Pendiente: rellenar usando la plantilla del §2]*

---

## 5. Convención de este documento

1. **No se borra nada**: una extensión descartada se marca «descartada» en el índice y se deja su sección con la razón.
2. **Decisiones numeradas `D17.x`**: siguen el formato *contexto → opciones → decisión → porqué → consecuencias* usado en todo `plan/`.
3. **Idioma**: español para la documentación; identificadores y pseudocódigo en inglés.
4. **Trazabilidad**: cada extensión enlaza su requisito base (si aplica), sus decisiones, tests y riesgos.