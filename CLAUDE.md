# CLAUDE.md

Proyecto final de **Sistemas Distribuidos** (Ciencia de la Computación, MATCOM,
4.º año): **P17 — Ejecutor distribuido de compilación y pruebas**.
Todo lo que se entregue debe estar a nivel universitario de CS: cada decisión se
justifica con el modelo de fallos y las garantías que se defienden.

Repo: <https://github.com/sebagonz106/Distributed-Process-Execution-System>
(rama por defecto `main`; se trabaja con permiso de escritura como colaborador).

## Orientación — se cumple al pie de la letra

**Descripción.** Los sistemas de integración continua convierten una revisión de
código y un flujo de trabajo en numerosas tareas ejecutables. El sistema debe
modelar dependencias, aislamiento, registros, artefactos, caché y diferencias
entre fallo de la tarea y fallo de infraestructura.

**Objetivo general.** Construir un servicio donde los clientes envíen trabajos de
compilación o pruebas con comandos, dependencias, entradas y requisitos de
recursos; los trabajadores ejecutan las tareas en entornos aislados y devuelven
estado, registros y artefactos.

**Funcionalidades y alcance** (IDs usados en `plan/` y en las pruebas):

- **R1** Recepción de trabajos con dependencias.
- **R2** Planificación de un grafo acíclico dirigido (DAG) de tareas.
- **R3** Ejecución aislada en trabajadores.
- **R4** Transferencia de entradas y artefactos.
- **R5** Registro y transmisión de logs.
- **R6** Clasificación de fallos de tarea, trabajador y red.
- **R7** Tratamiento del caso «la tarea terminó, pero se perdió la confirmación».
- **R8** Políticas de reintento según el tipo de fallo.
- **R9** Caché basada en contenido para evitar trabajo idéntico cuando las entradas no cambian.

**Referencias para comparación arquitectónica:** GitHub Actions (flujos, trabajos,
ejecutores), Buildkite (agentes que obtienen trabajo, transmiten logs y publican
artefactos), HTCondor (ejecución distribuida por lotes).

No se añade alcance fuera de R1–R9 sin que el usuario lo pida.

## Reglas obligatorias

1. **Commits sin coautor.** Nunca añadir `Co-Authored-By`, «Generated with» ni
   ninguna atribución a IA en commits o PRs. El autor de cada commit es la
   persona que dirige ese trabajo en la sesión:
   - persona A (Juan Carlos): la identidad de git local, sin `--author`;
   - persona B (Sebastian), que trabaja desde esta máquina desde el
     2026-11-15: `git commit --author="Sebastian <123786583+sebagonz106@users.noreply.github.com>"`.
     Nunca se cambia la configuración global de git.

   Si no está claro quién dirige la sesión, se pregunta antes del primer
   commit. Nunca se reescriben ni se reasignan commits ya hechos.
   Solo se hace commit o push cuando el usuario lo pide.
   **No se hacen PR ni ramas: todo, código y documentación, se sube con push
   directo a `main`** (D04.8, que sustituye a D04.3). Nunca abrir una solicitud
   de cambio ni proponerla. La revisión del cambio se hace antes de subirlo.
2. **Stack:** Python + Ray. Docker para ejecutar y desplegar.
3. **Librerías externas: preguntar siempre antes de usarlas.** Por defecto la
   única dependencia externa permitida es Ray; lo demás se resuelve con la
   biblioteca estándar de Python. Antes de añadir cualquier otra librería
   (también las de pruebas, desarrollo o CI) hay que pedir autorización al
   usuario, indicando para qué se necesita y qué costaría hacerlo sin ella.
4. **`plan/` es parte del entregable.** Cada paso documenta cada decisión
   estructural y su porqué *antes* de escribir el código (ver abajo).
5. **Código limpio y revisado.** Usar el skill `ponytail` (mínimo código que
   resuelve el requisito completo) y revisar cada cambio antes de darlo por hecho.
6. **Pruebas unitarias y CI/CD.** Ningún paso se cierra sin pruebas que lo
   evidencien y sin el pipeline en verde.
7. **Sin suposiciones silenciosas.** Si hay varias lecturas de la orientación, se
   presentan al usuario; no se elige por omisión.

## Documentación de decisiones (`plan/`)

- Un archivo por paso: `plan/NN-titulo.md`, en español.
- Decisiones numeradas `DNN.k` con: contexto → opciones consideradas → decisión →
  porqué → consecuencias. Las alternativas descartadas se dejan escritas.
- Una decisión que cambia no se borra: se marca «sustituida por …».
- Al cerrar un paso se actualiza la tabla de trazabilidad R1–R9 en
  [plan/00-contexto-y-restricciones.md](plan/00-contexto-y-restricciones.md),
  que también lista las decisiones abiertas (A1–A10) y los riesgos.

## Flujo de trabajo por paso

1. Acordar el alcance del paso con el usuario.
2. Escribir `plan/NN-*.md` con las decisiones.
3. Pruebas primero, luego la implementación mínima.
4. Revisión del diff y verificación (pruebas + CI) antes de afirmar que está hecho.
5. Actualizar trazabilidad y [PROGRESO.md](PROGRESO.md), el tablero de un
   vistazo: icono de la fase, barra y fecha.

## Convenciones

- Documentación en español; identificadores, comentarios y mensajes de commit en
  inglés (D0.2, confirmada).
- Comentarios solo para el porqué que el código no puede mostrar.

## Recursos de la asignatura

Carpeta (solo lectura, **no** copiar al repo):
`C:\Users\Juank\Carrera\4to Año\Primer Semestre\Distribuidos`

- Sitio del curso: <https://matcom.github.io/distributed-systems-2026> (12 capítulos).
- `Conferencias/Conf 1..4/*.zip`: PDF + audios. Conf 3 «El nodo y sus fronteras»,
  Conf 4 «Comunicación». `Conf 5` solo tiene audios `.ogg`.
- `Labs/Lab1..4/*.zip`: notas del profesor (`.md`/`.pdf`) + scripts.
  - **Lab1** — timeout ambiguo, visión parcial, punto de confirmación → base de R6/R7.
  - **Lab2** — estilos de arquitectura y middleware → comparación arquitectónica.
  - **Lab3** — concurrencia, aislamiento, colas acotadas, apagado → R3 y el worker.
  - **Lab4** — RPC, reintentos con ID, deduplicación, respuesta tardía, reinicio → R7/R8.

Para consultarlos, extraer el zip al directorio temporal de la sesión, nunca
dentro del repo. Citar el material del curso en `plan/` cuando respalde una decisión.

## Entorno

- Windows 11; shell PowerShell, Git Bash disponible.
- Python 3.13 mediante el lanzador `py` (`python` no está en el PATH).
- Docker 29 instalado. Ray tiene soporte limitado en Windows: el clúster y las
  pruebas de integración corren en contenedores Linux.
- `gh` autenticado con la cuenta del autor de los commits.

## Plan vigente

Leer antes de tocar código. Aprobado por el usuario el 2026-11-14; cambiar una
decisión aprobada requiere una decisión nueva que la sustituya.

- [plan/01-analisis-de-features.md](plan/01-analisis-de-features.md): features
  `F<req>.<n>` por requisito con prioridad M/S/C/W y lo que queda fuera.
- [plan/02-arquitectura.md](plan/02-arquitectura.md): modelo de fallos,
  garantías S1–S4 y L1, y decisiones `D02.k`. Idea central: Ray como sustrato
  (clúster, colocación, transporte) con cada intento como tarea de Ray **sin
  reintentos**; orden, clasificación, reintentos, confirmación y caché son
  código propio. El coordinador es un núcleo puro dentro de un actor.
- [plan/03-fases-y-dependencias.md](plan/03-fases-y-dependencias.md): Fases 0–8,
  cortes funcionales C0–C8, mapa de dependencias y línea de corte.
- [plan/04-plan-de-implementacion.md](plan/04-plan-de-implementacion.md):
  calendario para dos personas (pista de control y pista de datos), puntos de
  control el 22 y el 26 de noviembre, congelación el 29, entrega el 1 de
  diciembre de 2026.

- [plan/05-diagramas.md](plan/05-diagramas.md): siete diagramas (dependencias
  entre fases y entre módulos, flujo de un trabajo, decisión del coordinador,
  ejecutor, estados de una tarea, confirmación perdida). Cada uno es un par
  `plan/diagramas/<nombre>.mmd` + `.svg`; al cambiar la fuente hay que volver a
  generar la imagen (D05.1).

- [plan/06-fase-0-cimientos.md](plan/06-fase-0-cimientos.md): Fase 0. Los
  contratos entre componentes viven en `dpes/messages.py` (D06.1) y se congelan
  al cerrar la Fase 1. No se crean módulos vacíos (D06.6).

- [plan/07-fase-1-una-tarea.md](plan/07-fase-1-una-tarea.md) y
  [plan/08-fase-2-dag-y-recursos.md](plan/08-fase-2-dag-y-recursos.md):
  Fases 1 y 2.
- [plan/09-fase-5-fallos-y-reintentos.md](plan/09-fase-5-fallos-y-reintentos.md):
  Fase 5.
- [plan/11-fase-3-entradas-y-artefactos.md](plan/11-fase-3-entradas-y-artefactos.md):
  Fase 3, hecha por Sebastian (persona B) desde esta máquina.
- [plan/12-fase-6-confirmacion-perdida.md](plan/12-fase-6-confirmacion-perdida.md):
  Fase 6 (persona A). Resultados confirmados en `dpes/store.py` (SQLite, el
  primero que escribe gana), guardados por el ejecutor antes de contestar y
  reconciliados por el coordinador antes de reintentar; envío idempotente.
- [plan/10-sistema-de-logs.md](plan/10-sistema-de-logs.md): logs operativos
  de todo el sistema (pedido aparte de las fases). Regla para código nuevo: los
  módulos con efectos registran con `dpes.log.event(logger, nivel, mensaje,
  **campos)`, siempre con `execution=` o `job=`; los módulos puros no registran;
  nunca se registra el entorno ni la salida de una tarea (D10.4–D10.6).
- [plan/13-informe-tecnico.md](plan/13-informe-tecnico.md): informe técnico
  del estado, rehecho por Sebastian el 2026-11-27 (corte en `fb4be46`):
  requisitos con su evidencia, arquitectura construida, garantías,
  verificación, desviaciones, límites y lo que falta.
- [plan/14-fase-8-recuperacion-del-coordinador.md](plan/14-fase-8-recuperacion-del-coordinador.md):
  Fase 8, parte A (F7.7). El coordinador escribe en un diario SQLite cada
  llamada a su máquina de estados antes de hacerla; Ray lo reinicia y el
  constructor repite el diario. Los intentos que quedaron en vuelo se
  reconcilian o cuentan como `WORKER`.
- [plan/15-fase-4-logs.md](plan/15-fase-4-logs.md) y
  [plan/16-fase-7-cache.md](plan/16-fase-7-cache.md): Fases 4 y 7, de
  Sebastian (persona B).
- [plan/17-futuras-extensiones.md](plan/17-futuras-extensiones.md): registro
  de extensiones candidatas tras el corte C7.
- [plan/18-fase-8-verificacion-y-entrega.md](plan/18-fase-8-verificacion-y-entrega.md):
  Fase 8, parte B. Verificación completa en Linux fuera de la CI, imagen que se
  construye con una red lenta (D18.1), orden de la entrega con la etiqueta al
  final (D18.2), códigos de salida del cliente sin solapes (D18.3; la tabla
  está en D15.7), demostración desde un clon limpio con `scripts/demo.py`
  (D18.4), publicación en GHCR de la imagen que probó la CI (D18.5), README
  en inglés con su versión en español (D18.6), la versión `v1.0.0` (D18.7) y
  `v1.0.1`, que comprueba en el cliente los límites de tamaño (D18.8) y no
  cuenta como de infraestructura un fallo del propio trabajo (D18.9), y cuyo
  cliente no lee de más ni sale con un código que no le toca (D18.10).
- Fuera de `plan/`, en inglés:
  [docs/TECHNICAL_REPORT.md](docs/TECHNICAL_REPORT.md) (informe técnico y
  manual de uso) y [docs/ARCHITECTURE_COMPARISON.md](docs/ARCHITECTURE_COMPARISON.md)
  (comparación arquitectónica, T5).

Al empezar una fase se crea su documento con el siguiente número libre (D04.5).

## Pruebas

Desde la raíz del repo (D06.5): `py -m unittest discover -s tests/unit`
(`python` en vez de `py` dentro de los contenedores).

Clúster (un nodo de control y dos trabajadores, D06.7–D06.11). Docker Desktop
tiene que estar en marcha:

- Levantar: `docker compose -f docker/compose.yaml up -d --build`
- Pruebas de integración y de extremo a extremo, dentro del nodo de control:
  `docker compose -f docker/compose.yaml exec -T head python -m unittest discover -s tests/integration`
  (y lo mismo con `tests/e2e`). Tras cambiar código hay que volver a construir
  la imagen (`up -d --build`): el código va copiado dentro, no montado.
- Pruebas desde el anfitrión (necesitan Docker): caída real de un trabajador y
  traza de logs de un trabajo: `py -m unittest discover -s tests/host`
- Logs del sistema: `docker logs dpes-head 2>&1 | grep <id del trabajo>`
- Apagar: `docker compose -f docker/compose.yaml down`

La CI (`.github/workflows/ci.yml`) corre en cada push las unitarias fuera del
contenedor y, sobre el clúster, las unitarias como `root`, las de integración y
las de extremo a extremo (D06.12). Las pruebas del espacio aislado y del
ejecutor necesitan Linux: en Windows se saltan.

## Estado

Fase 0 cerrada el 2026-11-15, con la CI en verde en GitHub (ver
[PROGRESO.md](PROGRESO.md)): paquete `dpes`, contratos, imagen, clúster de tres
nodos, CI y experimento de fallos de Ray. La persona A hizo también la parte de
B en esta fase.

Fase 1 cerrada el 2026-11-15, con el corte C1 en verde en la CI
([plan/07](plan/07-fase-1-una-tarea.md)): `spec.py`, `scheduler.py`,
`gateway.py`, `cli.py`, `coordinator.py`, `sandbox.py` y `executor.py`; la
pasarela arranca con el nodo de control en `127.0.0.1:8000`. La persona A hizo
también la parte de B. Los contratos de `dpes/messages.py` están congelados:
cambiarlos requiere una decisión escrita. Límite conocido hasta la Fase 5: sin
plazo por intento (D07.13).

Fase 2 cerrada el 2026-11-15, con el corte C2 en verde en la CI
([plan/08](plan/08-fase-2-dag-y-recursos.md)): `needs`, `resources`,
`dag.py`, despacho por tareas listas, omisión de dependientes y rechazo de lo
que ningún nodo puede ejecutar. R1 y R2 cumplidos.

Fase 5 cerrada el 2026-11-15 con el corte C5 en verde en la CI (R6 y R8
cumplidos), adelantada a la 3 y la 4
([plan/09](plan/09-fase-5-fallos-y-reintentos.md)): `failures.py`
(clasificador y esperas), `retries` por tarea, `RETRY_WAIT`, historial de
intentos en la vista, plazo de cola y de ejecución por intento, y fallos
inyectables (`DPES_FAULT`, solo con `DPES_FAULT_INJECTION=1` en el
trabajador). Siguiente: Fase 3 (artefactos, pista B); la Fase 6 la necesita.

Fase 3 cerrada el 2026-11-15 por Sebastian (persona B), con el corte C3 en
verde en la CI ([plan/11](plan/11-fase-3-entradas-y-artefactos.md)):
`hashing.py`, `cas.py`, actor `BlobStore` en el nodo de control sobre el
volumen `dpes-data`, `inputs`/`outputs` por tarea, artefactos entre
dependencias, `PUT`/`GET /blobs` y `artifacts` en el cliente. R3 y R4
cumplidos.

Fase 6 cerrada el 2026-11-16 por la persona A, con el corte C6 en verde en la
CI ([plan/12](plan/12-fase-6-confirmacion-perdida.md)): `store.py`, punto de
confirmación en el ejecutor, reconciliación en el coordinador, fallo inyectable
`lose-ack` y `Idempotency-Key`. R7 cumplido. Pendientes de B: Fases 4 y 7;
después, la 8 (de los dos).

Fase 4 cerrada por Sebastian con el corte C4 el 2026-11-20
([plan/15](plan/15-fase-4-logs.md)): el log de cada intento va a disco
mientras corre y se sirve por desplazamiento o en vivo (`logs -f` en el
cliente), y cada trabajo tiene su historial de eventos por HTTP. R5 cumplido.

Fase 7 cerrada por Sebastian con el corte C7 el 2026-11-27
([plan/16](plan/16-fase-7-cache.md)): clave de acción por contenido, consulta
de la caché antes de despachar e índice dentro de la tabla de resultados. R9
cumplido; con él se cumplen los nueve requisitos.

Fase 8 cerrada el 2026-11-29 con el corte C8 y la versión `v1.0.0`, una
etiqueta anotada sobre el commit de cierre (D18.7; evidencia en
[plan/18](plan/18-fase-8-verificacion-y-entrega.md) §9: CI 46775176933 sobre
`4aa3e0a`; sobre `f82cbc3`, la de `main` 46781607932 y la de la etiqueta
46781695362, que publicó `v1.0.0` y `latest`). `v1.0.1` corrige en el cliente
los envíos demasiado grandes, que salían con 3 en vez de 4 (D18.8), y rechaza
al enviarlos, o hace fallar como `TASK`, los trabajos que antes gastaban cuatro
intentos `WORKER` (D18.9); el cliente valida las rutas de entrada antes de
leerlas y respeta la tabla de códigos en `wait` y `artifacts` (D18.10). Hecho:
F7.7, el coordinador sobrevive a su reinicio (persona
A, [plan/14](plan/14-fase-8-recuperacion-del-coordinador.md); corte
`tests/e2e/test_restart.py`); y de Sebastian, la comparación arquitectónica
(T5), el informe técnico con el manual de uso y los diagramas regenerados.
Después, parte B ([plan/18](plan/18-fase-8-verificacion-y-entrega.md)):
verificación completa en Ubuntu, informe al día, códigos de salida sin solapes,
demostración desde un clon limpio (`scripts/demo.py`, que la CI ejecuta en cada
push; T6), publicación de la imagen probada en GHCR desde la CI (T3; el
paquete es público), y el README en inglés con su versión en español
(`README.es.md`, D18.6).

La CI de `main` estuvo en rojo del 2026-11-26 al 2026-11-28: dos pruebas de
`tests/e2e/test_dag.py` esperaban el código 3 al rechazarse un trabajo, y el
cliente devuelve 1 desde la unificación de los códigos de salida (`974f7f5`,
D15.7); al caer ese paso no corrían las pruebas desde el anfitrión. Con las
pruebas corregidas para esperar `EXIT_HTTP_ERROR`, la CI vuelve a estar en
verde (ejecución 46711724701, sobre `17db1da`).

Uso desde Windows con el clúster levantado:
`py -m dpes.cli submit examples/hola/job.json`, `py -m dpes.cli wait <id>`,
`py -m dpes.cli artifacts <id> link <carpeta>`.

Hallazgo que condiciona la Fase 5 (D06.14): Ray no avisa de un trabajador
pausado o incomunicado; el plazo propio del coordinador por intento es la única
señal de ese fallo.

El usuario de estas sesiones (Juan Carlos) es la **persona A, pista de
control** (D04.7): especificación, grafo, coordinador, clasificación de fallos,
reintentos y confirmación. Trabaja en Windows: lo puro se prueba con
`py -m unittest`; lo que necesita Ray se ejecuta en los contenedores. La pista
de datos y plataforma (imagen, CI, espacio aislado, ejecutor, almacén, logs,
caché) es del otro integrante, Sebastian (persona B, dueño del repo,
`sebagonz106`); no tocar sus módulos sin acordarlo.

Desde el 2026-11-15 Sebastian también trabaja desde esta máquina (se le rompió
la suya). En una sesión suya, sus commits llevan su `--author` (regla 1). Las
Fases 0 y 1 de su pista las hizo la persona A y así consta en el plan y en el
historial.
