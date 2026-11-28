# 18 — Fase 8, parte B: verificación en Linux y entrega

- **Fecha:** 2026-11-28
- **Estado:** en curso. La verificación completa en Linux (§3) y el informe al
  día (§5) están hechos; quedan la demostración desde un clon limpio (T6), la
  publicación de la imagen (T3), el README y la versión etiquetada
- **Quién:** personas A y B (D04.7)
- **Paso:** Fase 8 de [03-fases-y-dependencias.md](03-fases-y-dependencias.md),
  en la parte que no cubre [14](14-fase-8-recuperacion-del-coordinador.md):
  verificación, empaquetado y entrega
- **Corte:** C8 — desde un clon limpio, un comando levanta el clúster y ejecuta
  todos los guiones de C1 a C7; la imagen está publicada y la versión
  etiquetada

## 1. Alcance

| Qué | Estado |
|-----|--------|
| Verificación completa en una máquina Linux, fuera de la CI | Hecha (§3) |
| La imagen se construye también con una red lenta | D18.1 |
| Informe técnico al día con lo construido | Hecho (§5) |
| T6: demostración desde un clon limpio | Pendiente |
| T3: publicación de la imagen | Pendiente |
| README con lo básico | Pendiente |
| Versión etiquetada | Pendiente, la última (D18.2) |

## 2. Decisiones

### D18.1 — La imagen se construye también con una red lenta

- **Contexto:** el `pip install` de Ray descarga una rueda de 79 MB con el
  plazo de lectura por defecto de pip, 15 s sin recibir datos. En la
  verificación de §3, con un enlace de unos 500 kB/s, la descarga se detuvo
  más de 15 s a mitad y la construcción falló con `ReadTimeoutError` desde
  `files.pythonhosted.org`. El fallo no depende del código: cualquier clon
  limpio sobre una red así lo repite, y T6 exige construir desde cero. La
  descarga de apt se completó en las mismas condiciones.
- **Opciones:**
  - (a) subir el plazo y los reintentos de pip con `ARG` en el `Dockerfile`;
  - (b) lo mismo con `ENV`;
  - (c) la caché de descargas de BuildKit (`RUN --mount=type=cache`);
  - (d) descargar la imagen publicada en vez de construirla (T3);
  - (e) dejarlo escrito en el manual y que cada uno reintente.
- **Decisión:** (a). `ARG PIP_DEFAULT_TIMEOUT=300` y `ARG PIP_RETRIES=10`,
  antes de los dos `pip install`. Se pueden cambiar con `--build-arg`.
- **Porqué:** pip lee esas dos variables del entorno, y un `ARG` está en el
  entorno de los `RUN` que lo siguen pero no queda en la imagen: el sistema en
  marcha no cambia. (b) las dejaría en los contenedores, donde no sirven; una
  imagen construida así las muestra en `env`. (c) no reanuda una rueda a
  medias, que es lo que falló, y `RUN --mount` exige BuildKit también en
  `docker build`, cuando el paquete `docker.io` de Ubuntu no trae buildx. (d)
  es complementaria: quien construye la imagen, la CI o quien la clona, sigue
  expuesto. (e) deja la demostración a merced de la red.
- **Valores:** el plazo solo cuenta mientras no llega ningún byte, así que uno
  largo no frena una red buena; 300 s cubre las pausas de un enlace lento.
  `PIP_RETRIES` cubre las conexiones que se caen antes de empezar a responder;
  una pausa a mitad de la descarga la cubre el plazo.
- **Consecuencia:** la capa de pip se reconstruye una vez, porque los `ARG`
  cambian su clave de caché. apt queda como está: su descarga es menor y no
  falló.

### D18.2 — La versión se etiqueta al final

- **Contexto:** quedan cinco entregables de la Fase 8 (§1), y
  [03](03-fases-y-dependencias.md) no fija su orden.
- **Decisión:** primero el informe al día; después la demostración desde un
  clon limpio y el flujo de publicación de la imagen; después el README; la
  etiqueta, al final.
- **Porqué:** la etiqueta nombra la versión entregada y de ella sale la imagen
  publicada, así que tiene que apuntar a un commit que ya contenga la
  documentación definitiva. El README remite a la demostración y a la imagen,
  así que va después de ellas.

## 3. Verificación en Linux

Hasta ahora, lo que necesita Ray solo se había probado en la CI y en Docker
Desktop sobre Windows. Esta es la primera pasada completa en una estación
Linux, desde la copia de `main` en `45dd65d`, la misma que la CI dio en verde.

**Entorno:** Ubuntu 24.04.5 LTS, x86-64, 12 CPU y 7 GiB de RAM. Docker 29.1.3
y Compose 2.40.3, de los paquetes de Ubuntu. Python 3.12.3 del sistema, la
misma versión que la imagen y la CI. Ray no se instala en el anfitrión: todo lo
que lo usa corre en la imagen, y las pruebas desde el anfitrión solo necesitan
el cliente y el comando `docker`.

### 3.1 Pruebas

| Nivel | Cómo | Resultado |
|-------|------|-----------|
| Unitarias en el anfitrión | `python3 -W error -m unittest discover -s tests/unit` | 400 en verde; 2 saltadas, que necesitan root (D07.16) |
| Unitarias como root | `exec -T head python -W error -m unittest discover -s tests/unit` | 400 en verde, ninguna saltada |
| Integración | `exec -T head python -m unittest discover -s tests/integration` | 55 en verde (70 s) |
| Extremo a extremo | `exec -T head python -m unittest discover -s tests/e2e` | 37 en verde (67 s), cortes C0 a C7 y el reinicio del coordinador |
| Desde el anfitrión | `python3 -m unittest discover -s tests/host` | 9 en verde (27 s): caída real de un trabajador y traza de logs |

### 3.2 Demostración manual

Con el cliente desde el anfitrión, como indica el manual
([docs/TECHNICAL_REPORT.md](../docs/TECHNICAL_REPORT.md) §4):

| Qué | Lo que se vio |
|-----|---------------|
| `examples/hola` | Las 4 tareas terminan `SUCCEEDED` al primer intento. `compile-main` corre en `worker-1` y `compile-greet` en `worker-2`, con 5 ms de diferencia (D08.8); `link` y `test` después (S2). Cada ejecutor registra `result confirmed` con su propia ejecución como ganadora (D12.2) |
| Artefactos | `artifacts … link` descarga `hola` con su digest verificado (S3); el binario, compilado en los trabajadores, imprime `hola, mundo` en el anfitrión. Llega sin permiso de ejecución (D11.10) |
| Reenvío idéntico | 4 aciertos de caché, 0 fallos, 19 024 bytes ahorrados; ningún ejecutor arranca. Cada tarea tiene un único intento `CACHE_HIT` sin `execution_id`, y `logs` sirve el log de la ejecución original (D16.3, D16.6) |
| Comentario nuevo en `greet.c` | Solo se ejecuta `compile-greet`; `greet.o` sale con el mismo digest y `link` y `test` se sirven de la caché: la clave encadenada (F9.4) |
| Búfer de `greet.c` de 64 a 128 | Se ejecutan `compile-greet`, `link` y `test`; `compile-main` se sirve de la caché |
| Un fallo de cada clase | `exit 3`: `TASK`, sin reintento. `crash:1`: `WORKER` y reintento inmediato. `network:2`: dos `NETWORK` con esperas de 0,84 s y 1,62 s, dentro de [0,5, 1] y [1, 2] (D09.3). `hang:1` con `timeout_s` 2: vence el plazo de ejecución (7 s) y es `NETWORK`. `lose-ack:1`: el almacén guarda el resultado, el coordinador lo adopta al reconciliar y el comando se ejecuta una sola vez (D12.4) |

### 3.3 Lo que mostró el entorno

- **Red lenta:** la construcción de la imagen falló al descargar Ray. Lo
  resuelve D18.1.
- **`docker build` sin BuildKit:** el paquete `docker.io` de Ubuntu no trae
  buildx, así que `docker build` usa el constructor clásico. El `Dockerfile` no
  necesita BuildKit, y `docker compose … up --build`, la orden documentada,
  construye con el BuildKit que lleva Compose.
- **Docker sin `sudo`:** las pruebas desde el anfitrión llaman a `docker`
  directamente, así que el usuario tiene que estar en el grupo `docker`. Ese
  grupo equivale a root en la máquina; es un requisito del entorno de pruebas,
  no del sistema.

Ninguno de los tres pidió cambiar el código del sistema.

## 4. Pruebas de este paso

| Qué | Cómo | Resultado |
|-----|------|-----------|
| D18.1: los valores bastan | Construcción en la red de §3, con el plazo y los reintentos de D18.1 | Termina donde el plazo por defecto fallaba |
| D18.1: el `Dockerfile` se construye desde cero | `docker compose -f docker/compose.yaml build --no-cache head` | En verde en 2 min 34 s; la capa de pip, 58 s |
| D18.1: nada queda en la imagen | `docker run --rm --entrypoint env dpes:dev` | Ni `PIP_DEFAULT_TIMEOUT` ni `PIP_RETRIES` |
| D18.1: la imagen sigue sirviendo | Unitarias como root dentro de la imagen nueva | 400 en verde; la CI completa, al subir el cambio |

## 5. Informe técnico al día

[docs/TECHNICAL_REPORT.md](../docs/TECHNICAL_REPORT.md) describía el estado
del 27 de noviembre (`fb4be46`). Se contrastó cada cifra, valor por defecto,
orden del cliente y punto de la API con el código, y se corrigió lo que no
coincidía:

| Qué decía | Qué hay |
|-----------|---------|
| Python 3.13 | 3.12 en la imagen y en la CI; el cliente también corre en 3.13 |
| La CI publica la imagen en GHCR | La CI no publica nada todavía (T3) |
| 421 pruebas: 332 unitarias y 25 de extremo a extremo | 501: 400 unitarias, 55 de integración, 37 de extremo a extremo y 9 desde el anfitrión |
| 16 módulos y unas 2 100 líneas; `logstore.py` como log operativo | 15 módulos y unas 3 600 líneas; `logstore.py` guarda los logs de las tareas, y el operativo es `log.py` |
| `--url` detrás del comando | Es una opción global y va delante; detrás, el cliente la rechaza |
| `inputs` como mapa en el fichero del trabajo | Una lista de rutas en el fichero; `submit` sube cada una y envía el mapa ruta → digest |
| Código 3 también para un `503` | `submit` y `wait` reintentan ante un `503` y, si sigue, salen con 1; el 3 es no llegar a la pasarela |
| T5 y los diagramas, pendientes; problemas comunes de antes de las Fases 4, 5 y 8 | Hechos; la tabla de problemas recoge los del sistema actual |

Se añadió al manual lo que faltaba:

- los requisitos en Linux y los argumentos de construcción de D18.1;
- el log de una tarea por HTTP (desplazamiento, seguimiento, rangos de bytes)
  y sus dos topes (D15.13);
- los campos reales de la vista, los resultados de cada intento y los tipos de
  evento;
- las variables de entorno del sistema;
- cómo correr las cuatro suites (§4.10);
- tres límites conocidos: el actor del almacén no se reinicia, los
  trabajadores no vuelven solos a un nodo de control reiniciado aparte (D14.6),
  y `wait` comparte sus códigos de salida con los fallos de una petición
  (D15.7).

Cada valor nuevo del manual sale del código: plazos, topes, límites de tamaño,
nombres de campos y de eventos, y códigos de salida.
