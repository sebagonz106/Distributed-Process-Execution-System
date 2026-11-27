# 13 — Informe Técnico: Estado del Proyecto

- **Fecha:** 2026-11-27
- **Corte del informe:** commit `fb4be46` de `main`; CI verde (ejecución 44005921209)
- **Propósito:** Documentar lo construido, con qué garantías y evidencias, qué se desvió del plan aprobado, qué límites tiene el sistema hoy y qué queda hasta la entrega del 1 de diciembre de 2026.

Todos los datos de este informe se verificaron en el repositorio y la CI el día de su redacción. Las referencias `Dxx.k` apuntan a decisiones en documentos `plan/xx`.

## 1. Resumen Ejecutivo

- **8 de 9 fases cerradas** (0, 1, 2, 3, 4, 5, 6, 7), cada una con su corte funcional pasando en GitHub Actions CI. La Fase 8 (entrega) es la única fase abierta.
- **Los 9 requisitos del encargo cumplidos** con evidencia automatizada: R1–R9. R5 (logs) cerrado en C4 (2026-11-20); R9 (caché por contenido) cerrado en C7 (2026-11-27).
- **Por delante del calendario:** las siete fases cerradas tenían fechas planificadas entre el 16 y el 28 de noviembre; todas se cerraron entre el 15 y el 27 de noviembre. Ambos puntos de control (22 nov: C0–C3; 26 nov: C4–C5) están satisfechos.
- **Fase 8 Parte A completa:** El coordinador sobrevive a reinicio (F7.7, garantía L1), CI verde (ejecución 44005921209).
- **Base de código:** ~2 100 líneas de Python en 16 módulos, Ray como única dependencia externa (`ray==2.60.0`). **Pruebas:** 421+, en cuatro niveles.
- **Trabajo restante concentrado en tareas de entrega de la Fase 8:** comparación arquitectónica (T5), publicación de imagen Docker (T3), demo desde clon limpio (T6), y repaso final de `plan/` con etiqueta de versión.

## 2. Estado vs. Requisitos del Encargo

| Req. | Texto del Encargo | Estado | Mecanismo | Evidencia (Corte · Ejecución CI) |
|------|-------------------|--------|-----------|----------------------------------|
| R1 | Recepción de trabajos con dependencias | ✅ | Validación JSON completa en frontera, todos los errores a la vez (D07.1, D07.2, D08.1); envío idempotente (D12.7) | C2 · 43736551521 |
| R2 | Planificación de un DAG | ✅ | Ciclos rechazados nombrando la ruta (D08.2); despacho de tareas listas, omisión de dependientes (D08.4, D08.5); colocación por recursos (D08.3) | C2 · 43736551521 |
| R3 | Ejecución aislada en trabajadores | ✅ | Espacio de trabajo fresco, entorno limpio, grupo de procesos matado, usuario no privilegiado por intento (D07.15, D07.16); solo E/S declarada cruza la frontera (D11.6) | C1 · 43732301774; C3 · 43791223473 |
| R4 | Transferencia de entradas y artefactos | ✅ | Almacén direccionado por contenido SHA-256 en nodo de control; digest verificado en cada salto; artefactos de dependencias auto-colocados (D11.3–D11.5) | C3 · 43791223473 |
| R5 | Registro y transmisión de logs | ✅ | Streaming incremental de salida (`logs -f`), log sobrevive a muerte de trabajador, historial de eventos (F5.2–F5.5, plan/10) | C4 · 43807400756 |
| R6 | Clasificación de fallos de tarea, trabajador y red | ✅ | Clasificador puro de observaciones a `TASK`/`WORKER`/`NETWORK` (D09.1), con evidencia en historial de intentos (D09.6) | C5 · 43740571857 |
| R7 | «La tarea terminó pero se perdió la confirmación» | ✅ | Guardado antes de responder, primero que escribe gana, reconciliación antes de reintentar (D12.1–D12.5) | C6 · 43807400756 |
| R8 | Políticas de reintento según tipo de fallo | ✅ | Presupuesto por clase por tarea; backoff exponencial con jitter para `NETWORK`; plazos de cola y ejecución por intento (D09.2–D09.4) | C5 · 43740571857 |
| R9 | Caché basada en contenido | ✅ | Clave de acción (comando, entorno, digests de entrada, salidas, plataforma); consulta antes de despacho; solo éxitos cacheados; claves encadenadas (F9.1–F9.5, plan/16) | C7 · 44005921209 |

## 3. Arquitectura Construida

```mermaid
flowchart LR
  CLI["Cliente<br/>dpes.cli"]
  subgraph CTRL["Nodo de Control (sin CPU de tarea)"]
    GW["Pasarela HTTP<br/>127.0.0.1:8000"]
    CO["Coordinador<br/>Actor Ray"]
    ST["Almacén<br/>Actor Ray"]
    VOL[("Volumen dpes-data<br/>blobs + results.sqlite + coordinator.sqlite")]
  end
  subgraph WK["Trabajadores (2 × 2 CPU)"]
    EX["Intento: Tarea Ray<br/>executor + sandbox"]
  end
  CLI -- "HTTP + JSON" --> GW
  GW --> CO
  GW --> ST
  CO -- "despacho, sin reintentos Ray" --> EX
  EX -. "notifica inicio" .-> CO
  EX -- "entradas, salidas, resultado" --> ST
  ST --- VOL
```

Ray provee clúster, colocación con recursos y transporte; orden, clasificación, reintentos, confirmación y caché son código propio (D02.1). Cada intento es una tarea Ray con `max_retries=0` para que Ray nunca reintente por detrás del coordinador.

| Módulo | Líneas | Rol | Puro | Pista |
|--------|-------:|-----|:----:|:-----:|
| `messages.py` | 87 | Contratos entre componentes (congelados Fase 1) | ✔ | A |
| `spec.py` | 290 | Formato de trabajo, validación, recursos | ✔ | A |
| `dag.py` | 35 | Detección iterativa de ciclos | ✔ | A |
| `failures.py` | 54 | Clasificador + esperas de reintento | ✔ | A |
| `scheduler.py` | 404 | Máquina de estados del trabajo (incl. caché) | ✔ | A |
| `hashing.py` | 66 | Digests SHA-256, clave de acción | ✔ | B |
| `coordinator.py` | 700+ | Coordinador + actores de almacén, plazos, reconciliación, recuperación | | A |
| `gateway.py` | 260 | API HTTP, frontera de confianza | | A |
| `cli.py` | 180 | Cliente: `submit`, `status`, `wait`, `artifacts`, `cache-stats`, `logs` | | A |
| `executor.py` | 166 | Un intento: entradas, comando, salidas, confirmación | | B |
| `sandbox.py` | 79 | Aislamiento de comando | | B |
| `cas.py` | 60 | Blobs en disco, escritura atómica | | B |
| `store.py` | 170 | Resultados confirmados en SQLite, índice de caché | | A |
| `log.py` | 60 | Formato y configuración de log | | A |
| `logstore.py` | 120 | Almacén de logs operativos (por intento) | | B |

Los seis módulos puros no importan Ray ni tocan disco/reloj (D02.3): corren en Windows sin clúster. API HTTP: `POST /jobs` (`Idempotency-Key` opcional), `GET /jobs/{id}`, `PUT`/`GET /blobs/{digest}`, `GET /jobs/{id}/events`, `GET /jobs/{id}/tasks/{task}/logs`.

## 4. Ciclo de Vida del Trabajo (Implementación Actual)

1. El cliente sube las entradas por digest y envía el trabajo con una clave de idempotencia; si la pasarela no responde, el cliente reintenta con la misma clave.
2. La pasarela valida estructura, dependencias, ciclos, rutas; rechaza lo que ningún nodo vivo puede ejecutar o lo que referencia blobs no subidos. Todo rechazo es `400` con todos los errores.
3. El coordinador crea el trabajo y lanza las tareas raíz (sin dependencias), cada una con recursos traducidos a estrategias de planificación de Ray.
4. En el trabajador, el envoltorio notifica inicio (comienza plazo de ejecución), el ejecutor coloca y verifica las entradas, ejecuta el comando en el sandbox, sube las salidas declaradas, **guarda el resultado antes de responder**. Devuelve el resultado ganador.
5. El coordinador recibe resultado o fallo. En fallo sin resultado, consulta el almacén primero; si el resultado se guardó, lo adopta. En caso contrario, clasifica y reintenta dentro del presupuesto de esa clase o termina la tarea, omitiendo dependientes.
6. El trabajo termina `SUCCEEDED`, `FAILED` (fallo propio de la tarea), o `ERROR` (fallo de infraestructura); `wait` sale con 0, 1, o 2. El cliente descarga artefactos verificando sus digests.

## 5. Modelo de Fallos y Garantías

| Fallo | Detección | Acción | Prueba |
|-------|-----------|--------|--------|
| Comando falla o excede tiempo | Resultado con código ≠ 0 o `timed_out` | `TASK`: sin reintento por defecto; nueva ronda si se declaró | `test_failures` (e2e) |
| Proceso ejecutor muere | `WorkerCrashedError` | Reconciliar; si no hay resultado, `WORKER`: reintento inmediato | `test_failures` (e2e) |
| Contenedor trabajador muere | `NodeDiedError` (0.2 s en experimento) | Igual; reintento va a otro trabajador | `tests/host/test_worker_loss.py` |
| Trabajador pausado / incomunicado | Solo plazo propio del coordinador: Ray no avisa (D06.14) | Cancelar, reconciliar, `NETWORK` con espera creciente | `test_failures` (e2e, `hang`) |
| Fallo de transferencia / digest | `ExecutorFailure` del ejecutor | Reconciliar, `NETWORK` | `test_executor`, `test_failures` |
| Resultado guardado, respuesta perdida | Fallo sin resultado + resultado en almacén | Adoptar; comando no repetido | `test_lost_ack` (e2e) |
| Respuesta de envío perdida | Cliente no recibe nada | Reenviar con misma clave → mismo trabajo | `test_lost_ack`, `test_gateway` |
| Coordinador reinicia a mitad de trabajo | Muerte de actor detectada por Ray | Replay de diario; intentos en vuelo reconciliados o contados como `WORKER`; cliente atraviesa 503 | `test_restart` (e2e) |

| Garantía (02 §1) | Estado | Cómo se Sostiene |
|------------------|--------|------------------|
| S1: un resultado confirmado por tarea y ronda | ✅ | PK SQLite; dos escritores en mismo archivo acuerdan ganador (`test_store`) |
| S2: no hay inicio sin dependencias confirmadas exitosas | ✅ | Máquina de estados (`test_scheduler`) |
| S3: contenido entregado coincide con su digest | ✅ | Verificado en cada salto (D11.4) |
| S4: caché reusa solo acciones idénticas | ✅ | Clave de acción = SHA-256(espec canónica) (D16.1, plan/16) |
| L1: todo trabajo aceptado termina | ✅ | Plazos de intento + presupuestos finitos. **Excepción eliminada:** reinicio del coordinador manejado vía replay de diario (F7.7, plan/14) |

Semántica de ejecución (D12.8): el **comando** se ejecuta *al menos una vez* (repetido si el ejecutor muere antes de guardar); el **resultado** se confirma *a lo sumo una vez* por ronda, y el cliente ve exactamente uno.

## 6. Verificación

| Nivel | Pruebas | Dónde Corren |
|-------|--------:|--------------|
| Unitarias | 332 (2 *skipped*: sandbox/ejecutor necesitan Linux) | Windows (módulos puros), Linux contenedor como `root` y no privilegiado, CI |
| Integración | 55 | Clúster, actor real con ejecutor de prueba |
| Extremo a extremo | 25 | Clúster, vía pasarela: cortes C0, C1, C2, C3, C4, C5, C6, C7 |
| Desde anfitrión | 9 | Docker: muerte real de trabajador + traza de logs de un trabajo |
| **Total** | **421+** | |

Cada `push` a `main` corre CI (`.github/workflows/ci.yml`): pruebas unitarias fuera del contenedor; en el clúster de tres nodos, integración, e2e y pruebas de anfitrión. La CI atrapó defectos reales antes de la entrega, incluyendo: excepción perdida dejando trabajos en `RUNNING` para siempre (D07.12), garantía de crecimiento de espera que solo se sostenía hasta el tope (D09.3), expiración de plazo confundida con retorno del ejecutor (D09.10), logger de pasarela descartado al arrancar con `python -m` (D10.8), y carrera leyendo `/proc` haciendo una prueba inestable (plan/07, §3).

## 7. Desviaciones del Plan Aprobado

| Qué | Decisión | Efecto |
|-----|----------|--------|
| Estado del coordinador en memoria hasta Fase 8 | D07.8 | Reinicio perdía trabajos en vuelo y claves de idempotencia — **corregido en F7.7** |
| Sin estado `READY` | D08.4 | `RUNNING` incluye tiempo esperando en cola de Ray |
| Límite de intentos en vuelo (F2.6) postergado | D08.6 | Bufferizado por cola de Ray |
| Evitación de nodos sospechosos (F8.4) no implementado | D09.9 | Un reintento puede caer en un trabajador incomunicado |
| Subida incremental (F4.7) y límites de SO (F3.6) | D11.9 | Cada entrada subida completa; sin límites de memoria/proceso por tarea |
| Fase 5 antes de 3 y 4 | plan/09 | Sin efecto: solo dependía de Fase 2 |
| Sin ramas ni *pull requests* | D04.8 | Revisión ocurre antes de *push* |
| Sistema de logs operativos fuera de fases | plan/10 | Pedido aparte; cada línea lleva `job=` o `execution=` |
| Persona A construyó partes de pista B | plan/06, plan/07, plan/12 | Fases 0 y 1 de B; ejecutor y actor de almacén en Fase 6 |
| Pruebas unitarias de caché extendidas en archivos existentes (Commit 7) | plan/16 §6 | Sin nuevos archivos de prueba; extendidos `test_hashing`, `test_store`, `test_scheduler`, `test_spec` |

## 8. Límites Conocidos y Deuda Técnica

- **Punto único de fallo:** Nodo de control (pasarela, coordinador, almacén) no replicado; durabilidad de datos guardados prometida, no disponibilidad (D02.4).
- **Aislamiento incompleto:** Una tarea puede leer FS de trabajador, escribir `/tmp`, usar red, escapar grupo de procesos vía `setsid` (D07.15, D07.16); intento muerto deja su espacio de trabajo (D11.11).
- **Sin autenticación:** Pasadora enlaza solo `127.0.0.1` (D07.18); inyección de fallos habilitada en clúster de prueba (D09.7).
- **Límites de tamaño:** Cuerpo de petición ≤ 1 MiB; cada blob viaja entero en memoria, ≤ 16 MiB (D11.5).
- **Agregación de logs:** Líneas del coordinador reunidas en proceso de pasarela; si la pasarela reinicia sin clúster, desaparecen de `docker logs` (D10.7).
- **Alcance experimental:** Tres contenedores en un host ≠ tres máquinas; detección rápida de muerte de contenedor no generaliza a pérdida de alimentación (D06.13).
- **Diagramas desactualizados:** Diagrama de módulos (plan/05) muestra `store`, `cas`, `failures`, `hashing` como "planificados" y omite `log.py`, `logstore.py`. Regeneración programada para Fase 8.

## 9. Fase 8 — Entrega (Trabajo Restante)

| Ítem | Descripción | Responsable | Depende De | Estado |
|------|-------------|-------------|------------|--------|
| **T5: Comparación Arquitectónica** | Comparar con GitHub Actions, Buildkite, HTCondor en: modelo de fallos, aislamiento, logs, artefactos, caché, reintentos | A | — | ⬜ **Pendiente** (único bloqueante de pista A) |
| **T3: Publicación de Imagen Docker** | Construir y subir a GHCR / Docker Hub | B | — | ⬜ Pendiente |
| **T6: Demo desde Clon Limpio** | Guión end-to-end desde clon fresco | B | T3, C4, C7 | ⬜ Pendiente |
| **Repaso Final de `plan/`** | Actualizar trazabilidad (plan/00), cerrar decisiones abiertas, etiquetar versión | A + B | Todas las anteriores | ⬜ Pendiente |
| **Regeneración de Diagramas** | Actualizar diagramas plan/05 para coincidir con código | A | — | ⬜ Pendiente |

**Ruta crítica:** T5 (comparación arquitectónica) es el único entregable técnico que bloquea el cierre de la Fase 8 en pista A. Ítems de pista B (T3, T6) son empaquetado/entrega y pueden avanzar en paralelo.

## 10. Extensiones Futuras (Post-Entrega)

Las siguientes extensiones están **diseñadas, documentadas, y listas para implementación** pero **explícitamente fuera del alcance R1–R9**. Se registran en `plan/17-futuras-extensiones.md` para evaluación post-entrega.

### E1 — Deduplicación en Vuelo (F9.6)
- **Qué:** Detectar tareas idénticas despachadas antes de que cualquiera termine; compartir una única ejecución.
- **Valor:** Evita CPU/RAM/red redundantes para trabajo idéntico concurrente (matrices de CI/CD); refuerza determinismo.
- **Coste:** ~6 persona-días; toca `coordinator.py` (mapa en vuelo, reconciliación de diario).
- **Dependencia:** Fase 8A (recuperación coordinador) ✅ completa.
- **Decisión:** **Diferida** — no requerida para R9 (caché base la cumple); riesgo de regredir F7.7 con <1 semana para entrega.

### E2 — Índice Canónico de Caché (`cache_entries`)
- **Qué:** Tabla dedicada con una fila por clave de acción apuntando al resultado canónico; habilita TTL/evicción sin tocar `results`.
- **Valor:** Necesidad operativa para acotar crecimiento del almacén; ancla limpia para política E1 de caché vs en-vuelo.
- **Coste:** ~2 persona-días; solo `store.py` (esquema, migración, población, evicción).
- **Dependencia:** C7 ✅ completa.
- **Decisión:** **Diferida** — ninguna política de evicción requerida por el encargo (F3.7 prioridad W); prematura sin presión operativa.

Ambas extensiones siguen la plantilla de decisión del proyecto (`D17.x`), incluyen pseudocódigo, tablas de prueba, matrices de riesgo, y planes de sprint sugeridos. **No son compromisos** — existen para hacer el trabajo post-entrega inequívoco si el proyecto continúa.

## 11. Reproduciendo Este Estado

Con Docker Desktop corriendo, desde la raíz del repositorio:

```
docker compose -f docker/compose.yaml up -d --build
py -m unittest discover -s tests/unit
docker compose -f docker/compose.yaml exec -T head python -m unittest discover -s tests/integration
docker compose -f docker/compose.yaml exec -T head python -m unittest discover -s tests/e2e
py -m unittest discover -s tests/host
py -m dpes.cli submit examples/hola/job.json
```

Pruebas unitarias corren en Windows (módulos puros) y Linux; integración/e2e/anfitrión requieren el clúster.
