[English](README.md) · **Español**

# DPES — Distributed Process Execution System

[![CI](https://github.com/sebagonz106/Distributed-Process-Execution-System/actions/workflows/ci.yml/badge.svg)](https://github.com/sebagonz106/Distributed-Process-Execution-System/actions/workflows/ci.yml)

Un ejecutor distribuido de trabajos de compilación y pruebas. Los clientes
envían trabajos como grafos acíclicos dirigidos de tareas, cada una con su
comando, sus entradas, sus salidas declaradas y sus requisitos de recursos; los
trabajadores ejecutan cada intento en un espacio de trabajo aislado y devuelven
su estado, sus logs y sus artefactos. El plano de control, es decir, el orden
de las tareas, la clasificación de fallos, los reintentos, el protocolo de la
confirmación perdida y la caché por contenido, está implementado de forma
explícita sobre [Ray](https://www.ray.io), que sirve solo de sustrato para la
pertenencia al clúster, la colocación y el transporte.

> Proyecto final de la asignatura *Sistemas Distribuidos* (Ciencia de la
> Computación, cuarto año), Facultad de Matemática y Computación (MATCOM),
> Universidad de La Habana, 2026. Proyecto P17: *Ejecutor distribuido de
> compilación y pruebas*.

## Contenido

- [Motivación](#motivación)
- [Requisitos y cómo se cumplen](#requisitos-y-cómo-se-cumplen)
- [Modelo de fallos y garantías](#modelo-de-fallos-y-garantías)
- [Arquitectura](#arquitectura)
- [Primeros pasos](#primeros-pasos)
- [Pruebas](#pruebas)
- [Documentación](#documentación)
- [Límites conocidos](#límites-conocidos)
- [Autores](#autores)
- [Licencia](#licencia)

## Motivación

Los sistemas de integración continua convierten una revisión de código y un
flujo de trabajo en numerosas tareas ejecutables. Un sistema así tiene que
modelar dependencias, aislamiento, logs, artefactos y caché, y sobre todo
distinguir el fallo de la tarea (el código está mal) del fallo de la
infraestructura (murió un trabajador, falló la red). DPES hace esa distinción
explícita y comprobable: cada reintento, cada clasificación y cada punto de
confirmación son código propio del proyecto, no un comportamiento heredado del
middleware. Ray ejecuta cada intento como una tarea con sus reintentos
desactivados, de modo que ningún fallo queda oculto antes de que lo vea el
coordinador.

## Requisitos y cómo se cumplen

| | Requisito | Mecanismo | Evidencia |
|---|---|---|---|
| R1 | Recepción de trabajos con dependencias | Validación en la pasarela, que es la frontera de confianza; rechazo atómico con todos los errores; envío idempotente (`Idempotency-Key`) | Corte C2 |
| R2 | Planificación de un DAG de tareas | Detección de ciclos que nombra el ciclo; despacho de las tareas listas; colocación según recursos; omisión de los dependientes de una tarea fallida | Corte C2 |
| R3 | Ejecución aislada en trabajadores | Espacio de trabajo nuevo por intento, entorno limpio, usuario sin privilegios, grupo de procesos propio que se mata al vencer el plazo | Cortes C1 y C3 |
| R4 | Transferencia de entradas y artefactos | Almacén por contenido (SHA-256), digest verificado en cada salto, salidas que pasan a las tareas dependientes | Corte C3 |
| R5 | Registro y transmisión de logs | Fragmentos numerados que se guardan mientras corre el comando; lectura por desplazamiento y seguimiento en vivo; los logs sobreviven a su trabajador | Corte C4 |
| R6 | Clasificación de fallos de tarea, trabajador y red | Clasificador puro de la evidencia observada a `TASK`, `WORKER` o `NETWORK`; plazos por intento que delatan a un trabajador mudo | Corte C5 |
| R7 | La tarea terminó, pero se perdió la confirmación | Resultado guardado antes de responder (punto de confirmación), el primero que escribe gana, reconciliación antes de cualquier reintento; el coordinador repite su diario tras reiniciarse | Cortes C6 y C8 |
| R8 | Políticas de reintento según el tipo de fallo | `TASK`: ninguno por defecto; `WORKER`: inmediato; `NETWORK`: espera exponencial con variación aleatoria; presupuestos por tarea | Corte C5 |
| R9 | Caché basada en contenido | Clave de acción: SHA-256 del comando, el entorno, los digests de las entradas, las salidas declaradas y la plataforma, encadenada a través de las salidas de las dependencias | Corte C7 |

Cada corte es una prueba de extremo a extremo de [`tests/e2e`](tests/e2e) que
se ejecuta contra el clúster real en cada push.

## Modelo de fallos y garantías

Los trabajadores pueden caerse y no volver con su estado; la red puede perder o
retrasar mensajes y aislar al nodo de control de un trabajador; el nodo de
control puede caerse y recuperarse con lo que guardó en disco; un cliente puede
reintentar una petición sin saber si la anterior llegó. Quedan fuera del modelo
los participantes maliciosos y la pérdida o corrupción silenciosa del disco del
nodo de control. Con esas hipótesis, el sistema garantiza:

| | Propiedad |
|---|---|
| S1 | Una tarea tiene como máximo un resultado confirmado por ronda |
| S2 | Una tarea nunca arranca antes de que todas sus dependencias hayan terminado con éxito |
| S3 | El contenido entregado coincide siempre con su digest SHA-256 |
| S4 | Un resultado en caché solo se reutiliza para una clave de acción idéntica |
| L1 | Todo trabajo aceptado llega a un estado final, siempre que el nodo de control acabe estando en marcha |

El *comando* de una tarea se ejecuta al menos una vez; su *resultado* se
confirma como máximo una vez, y el cliente observa un único resultado. Los
efectos fuera del espacio de trabajo pueden repetirse; una tarea que no lo
tolere pone a cero sus reintentos de infraestructura y obtiene «como máximo una
vez».

## Arquitectura

```mermaid
flowchart LR
  CLI["Cliente (CLI)"]
  subgraph CTRL["Nodo de control"]
    GW["Pasarela HTTP"]
    CO["Coordinador<br/>(máquina de estados pura)"]
    ST["Almacén de blobs y resultados"]
    LS["Almacén de logs"]
    VOL[("Volumen dpes-data")]
  end
  subgraph WK["Nodos trabajadores"]
    EX["Intento: ejecutor + espacio aislado"]
  end
  CLI -- "HTTP + JSON" --> GW
  GW --> CO
  CO -- "lanza el intento<br/>(tarea de Ray, sin reintentos)" --> EX
  EX -- "entradas, salidas,<br/>resultado confirmado" --> ST
  EX -- "fragmentos de log" --> LS
  ST --- VOL
  LS --- VOL
  CO --- VOL
```

El núcleo del coordinador, `scheduler.Job`, es una máquina de estados pura:
recibe eventos y devuelve órdenes, sin Ray, sin reloj y sin disco, así que la
lógica más difícil se prueba de forma determinista en milisegundos. Un actor de
Ray la envuelve, escribe cada llamada en un diario SQLite antes de hacerla y
repite ese diario tras un reinicio. La comparación con GitHub Actions,
Buildkite, HTCondor y Bazel Remote Execution está en
[docs/ARCHITECTURE_COMPARISON.md](docs/ARCHITECTURE_COMPARISON.md), en inglés.

## Primeros pasos

**Requisitos:** Docker Engine 29 o posterior con Compose v2 (Docker Desktop en
Windows y macOS), Python 3.12 o posterior para el cliente, que usa solo la
biblioteca estándar, y Git. En Linux, usar `docker` sin `sudo` exige pertenecer
al grupo `docker`.

### Demostración en un comando

```bash
git clone https://github.com/sebagonz106/Distributed-Process-Execution-System
cd Distributed-Process-Execution-System
python3 scripts/demo.py
```

El guion construye la imagen, levanta un clúster de un nodo de control y dos
trabajadores, ejecuta el trabajo de ejemplo (dos compilaciones en paralelo, un
enlazado y una prueba), descarga el binario resultante, reenvía el trabajo para
mostrar que la caché sirve todas las tareas y, por último, ejecuta todos los
cortes funcionales. Deja el clúster en marcha. En Windows, se usa `py` en lugar
de `python3`.

### Paso a paso

```bash
docker compose -f docker/compose.yaml up -d --build --wait

python3 -m dpes.cli submit examples/hola/job.json    # imprime el id del trabajo
python3 -m dpes.cli wait <job_id>                    # 0 SUCCEEDED, 1 FAILED, 2 ERROR
python3 -m dpes.cli artifacts <job_id> link out/     # verifica cada digest
python3 -m dpes.cli logs <job_id> test               # con -f lo sigue en vivo

docker compose -f docker/compose.yaml down
```

Un trabajo es un documento JSON; esto es parte del ejemplo:

```json
{
  "tasks": {
    "compile-main": {
      "command": ["gcc", "-c", "main.c", "-o", "main.o"],
      "inputs": ["main.c", "greet.h"],
      "outputs": ["main.o"]
    },
    "link": {
      "command": ["gcc", "main.o", "greet.o", "-o", "hola"],
      "needs": ["compile-main", "compile-greet"],
      "outputs": ["hola"]
    }
  }
}
```

### Usar la imagen publicada

La CI publica en el registro de contenedores de GitHub la imagen que pasó todas
las suites: `main` sigue a la rama principal, y cada etiqueta de versión se
publica junto con `latest`. Para levantar el clúster sin construir:

```bash
docker pull ghcr.io/sebagonz106/distributed-process-execution-system:latest
docker tag ghcr.io/sebagonz106/distributed-process-execution-system:latest dpes:dev
docker compose -f docker/compose.yaml up -d --wait
```

El [manual de uso](docs/TECHNICAL_REPORT.md#4-user-manual), en inglés, cubre el
formato de los trabajos, cada orden y código de salida, la API HTTP, los logs,
la inyección de fallos y la resolución de problemas.

## Pruebas

| Nivel | Pruebas | Qué cubre | Dónde corre |
|---|---:|---|---|
| Unitarias | 409 | Módulos puros, pasarela, cliente, almacenes, espacio aislado y ejecutor | En el anfitrión, y como root en el contenedor |
| Integración | 55 | Coordinador y almacenes sobre un Ray local con un ejecutor sustituto | Nodo de control |
| Extremo a extremo | 37 | Cortes funcionales C0 a C7 y el reinicio del coordinador, con fallos inyectados | Nodo de control, contra el clúster |
| Desde el anfitrión | 9 | Un contenedor trabajador matado de verdad; un trabajo seguido por los logs | Anfitrión, con la CLI de Docker |

```bash
python3 -m unittest discover -s tests/unit
docker compose -f docker/compose.yaml exec -T head python -m unittest discover -s tests/integration
python3 scripts/demo.py    # trabajo de ejemplo, cortes de extremo a extremo y pruebas desde el anfitrión
```

GitHub Actions ejecuta todos los niveles en cada push, la demostración
incluida, desde una copia limpia.

## Documentación

| Documento | Contenido | Idioma |
|---|---|---|
| [docs/TECHNICAL_REPORT.md](docs/TECHNICAL_REPORT.md) | Informe técnico y manual de uso | Inglés |
| [docs/ARCHITECTURE_COMPARISON.md](docs/ARCHITECTURE_COMPARISON.md) | Comparación con GitHub Actions, Buildkite, HTCondor y Bazel RBE | Inglés |
| [plan/](plan) | Registro de decisiones, un documento por paso: contexto, opciones, decisión, porqué y consecuencias | Español |
| [PROGRESO.md](PROGRESO.md) | Tablero de avance por fase y requisito | Español |

## Límites conocidos

- El nodo de control es un punto único de fallo para la disponibilidad; la
  durabilidad descansa en ficheros SQLite sobre un volumen de Docker.
- El aislamiento es por proceso, no por contenedor: una tarea puede leer el
  sistema de ficheros del trabajador y usar su red. No es una frontera de
  seguridad.
- La pasarela no tiene autenticación y solo se publica en `127.0.0.1`.
- Los blobs viajan enteros en memoria, hasta 16 MiB cada uno.
- El clúster de demostración son tres contenedores en una máquina, así que no
  reproduce los tiempos de un fallo real de máquina.

## Autores

- **Juan Carlos Carmenate Díaz** ([@jccarmenate](https://github.com/jccarmenate)): pista de
  control, es decir, especificación de trabajos, DAG, coordinador,
  clasificación de fallos, reintentos y confirmación.
- **Sebastian González Alfonso** ([@sebagonz106](https://github.com/sebagonz106)):
  pista de datos y plataforma, es decir, imagen, CI, espacio aislado, ejecutor,
  almacenes, logs y caché.

## Licencia

[MIT](LICENSE).
