# 18 — Fase 8, parte B: verificación en Linux y entrega

- **Fecha:** 2026-11-28
- **Estado:** cerrada el 2026-11-29 con el corte C8 (§9) y la versión
  `v1.0.0` (D18.7); `v1.0.1` corrige los envíos demasiado grandes (D18.8, §10)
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
| Códigos de salida del cliente sin solapes | D18.3 |
| T6: demostración desde un clon limpio | D18.4 |
| T3: publicación de la imagen | D18.5 |
| README con lo básico | D18.6 |
| Versión etiquetada | D18.7 |
| Un envío demasiado grande sale con su código (`v1.0.1`) | D18.8 |
| Un fallo del trabajo nunca cuenta como de infraestructura (`v1.0.1`) | D18.9 |
| El cliente no lee de más ni sale con un código que no le toca (`v1.0.1`) | D18.10 |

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

### D18.3 — Los códigos de salida del cliente no se solapan

- **Contexto:** `wait` sale con 0, 1 o 2 según el trabajo termine
  `SUCCEEDED`, `FAILED` o `ERROR` (D07.10). D15.7 daba a todos los comandos 1
  para un error HTTP, 2 para un `404` y 3 para la falta de respuesta: los
  mismos números con otro sentido. Al repasar el manual contra el código
  aparecieron los solapes:

  | Caso | Código | Lo que entiende un script |
  |------|:------:|---------------------------|
  | `wait` de un trabajo que no existe (`404`) | 2 | Falló la infraestructura |
  | Error de uso (`argparse`) | 2 | Falló la infraestructura |
  | Coordinador sin responder tras los 60 s de `wait` (`503`) | 1 | Falló la tarea |
  | Fichero del trabajo con JSON inválido | 1, con una traza sin capturar | Falló la tarea |
  | `artifacts` de una tarea que el trabajo no tiene | 1, con una traza sin capturar | Falló la tarea |
  | Fichero del trabajo que no existe | 3 | No hay pasarela |
  | Artefacto que no coincide con su digest | 3 | No hay pasarela |

  Un script de CI que decide por el código confunde justo lo que R6 distingue:
  un coordinador caído sale como «falló tu tarea», y un identificador mal
  copiado como «falló la infraestructura», que invita a reenviar sin fin.
- **Opciones:**
  - (a) cambiar solo `wait`: 0, 1 o 2 si vio un estado final, y 3 para
    cualquier otra cosa, como `grep`;
  - (b) separar los fallos de petición de los resultados de un trabajo en
    todos los comandos, con un código por lo que debe hacer quien llama;
  - (c) dejarlo así y documentarlo: el estado impreso, o su ausencia,
    distingue los casos.
- **Decisión:** (b). D15.7 queda reescrita con la tabla completa.
- **Porqué:** (a) arregla `wait`, pero los demás comandos siguen juntando
  rechazos y faltas de respuesta, y los errores locales seguirían saliendo
  como 3 o con una traza. (c) obliga a cada script a leer la salida y deja sin
  cerrar la mezcla que R6 prohíbe. Con (b), 0, 1 y 2 son solo resultados de un
  trabajo, y cada fallo dice a quién le toca actuar: 3, esperar y reintentar;
  4, corregir la petición; 5, revisar el identificador; 6, arreglar los
  ficheros locales; 7, desconfiar de la respuesta, porque no pasó su
  verificación (S3). Un `5xx` cuenta como falta de respuesta: dice que el
  sistema no pudo contestar, no que la petición sea mala, y para quien llama
  es tan ambiguo como el silencio (D14.5). 64 y 130 son las convenciones de
  Unix para el uso incorrecto (`EX_USAGE`, `sysexits.h`) y la interrupción
  (128 + SIGINT); `argparse` sale con 2 por defecto, que en `wait` es `ERROR`.
- **Por qué ahora:** no hay versión etiquetada, así que el cambio no rompe el
  script de nadie. Después de `v1.0.0` sería incompatible.
- **Consecuencias:** cambian `_failure_code` y `main` en `dpes/cli.py`. Un
  fichero de trabajo ilegible y una interrupción dejan de salir con una traza.
  Las pruebas que fijaban 1 y 2 para los fallos de petición esperan ahora 3, 4
  y 5. El informe pierde el límite conocido de los códigos compartidos. El
  orden de D18.2 no cambia: este arreglo va antes de T6.

### D18.4 — Demostración desde un clon limpio: un guion de Python

- **Contexto:** el corte C8 pide que, desde un clon limpio, un comando levante
  el clúster y ejecute los guiones de C1 a C7 ([03](03-fases-y-dependencias.md));
  según D03.4, los guiones acumulados de los cortes son la demostración. El
  equipo trabaja en Windows y en Linux. El informe hablaba de un `demo.sh` o de
  `make demo`.
- **Opciones:**
  - (a) un `demo.sh` en bash;
  - (b) `make demo`;
  - (c) un guion de Python con la biblioteca estándar;
  - (d) dejar la secuencia de comandos escrita en el manual.
- **Decisión:** (c), `scripts/demo.py`. Recorre, en orden:
  1. construir la imagen y levantar el clúster (`up -d --build --wait`), y
     esperar a que Ray vea los tres nodos;
  2. el ejemplo como lo hace un usuario: enviar `examples/hola`, esperarlo,
     descargar el binario y ejecutarlo si el anfitrión es Linux, y
     reenviarlo y comprobar que la caché sirve todas sus tareas (C7);
  3. los cortes: las pruebas de extremo a extremo dentro del nodo de control
     (C0 a C7 y el reinicio del coordinador) y las de desde el anfitrión
     (caída real de un trabajador y traza de logs).

  Se detiene en el primer paso que falla, con código distinto de 0, y deja el
  clúster en marcha.
- **Porqué:** Python ya es un requisito del cliente y corre igual en Windows y
  en Linux. bash no está en PowerShell, y `make` no viene ni en Windows ni en
  un Ubuntu de escritorio: (a) y (b) añadirían un requisito solo para la
  demostración. (d) no es «un comando». El binario se ejecuta solo en un
  anfitrión Linux: es un ELF compilado en los trabajadores, y en Linux los
  contenedores corren con la arquitectura del anfitrión. En Windows y macOS
  corren dentro de una máquina virtual, y lo ejecuta la tarea `test` del
  propio trabajo.
- **Evidencia continua:** en la CI, el guion sustituye a los pasos separados de
  extremo a extremo y desde el anfitrión, con los mismos comandos. La copia que
  obtiene la CI es un clon limpio, así que cada push vuelve a demostrar T6.
- **Consecuencias:** cambian los nombres de esos pasos de la CI. El guion no
  entra en la imagen: el `Dockerfile` copia solo `dpes`, `tests`,
  `experiments` y `examples`.

### D18.5 — La CI publica la misma imagen que probó

- **Contexto:** D02.14 fija la entrega continua: con la rama principal en verde
  y en cada etiqueta de versión, la imagen se publica en el registro de
  contenedores de GitHub (GHCR). La imagen se construye en el trabajo
  `cluster` de la CI y ahí pasa las cuatro suites.
- **Opciones:**
  - (a) un flujo aparte que construye y publica al etiquetar;
  - (b) un trabajo de publicación que depende de `cluster` y vuelve a
    construir;
  - (c) un último paso de `cluster` que etiqueta y sube la imagen que acaba de
    pasar las pruebas.

  Y para ejecutarlo: las acciones oficiales de Docker, aprobadas en
  [04](04-plan-de-implementacion.md), o la CLI de `docker`.
- **Decisión:** (c), con la CLI de `docker`. El nombre es
  `ghcr.io/<propietario>/<repositorio>`, en minúsculas como exige Docker. Cada
  push en verde a `main` publica la etiqueta `main`; cada etiqueta de versión
  `vX.Y.Z` publica `vX.Y.Z` y `latest`. El trabajo `cluster` recibe el permiso
  `packages: write`, y el `Dockerfile`, la etiqueta OCI
  `org.opencontainers.image.source`, que enlaza el paquete con el repositorio.
- **Porqué:** (a) publicaría aunque las pruebas fallen. (b) reconstruye, y la
  construcción no es reproducible bit a bit: `requirements.txt` fija solo Ray,
  y los paquetes de apt y las dependencias de Ray se resuelven al construir,
  así que la imagen publicada no sería la probada. (c) publica los mismos
  bytes que pasaron todas las suites. Con la CLI son tres órdenes
  (`login`, `tag` y `push`) y no hace falta ninguna acción más.
- **Cómo se usa:** quien no quiera construir descarga la imagen, la renombra
  como la del clúster y lo levanta sin `--build`:
  `docker pull <imagen>:v1.0.0`, `docker tag <imagen>:v1.0.0 dpes:dev` y
  `docker compose -f docker/compose.yaml up -d --wait`. El fichero de
  composición no cambia.
- **Lo que la CI no puede hacer:** un paquete nuevo de GHCR es privado. Su
  dueño (la persona B, dueña del repositorio) lo hace público una vez, desde
  la configuración del paquete. Publicado con `GITHUB_TOKEN`, el paquete queda
  enlazado al repositorio y hereda sus permisos de acceso.
- **Consecuencias:** el primer push en verde a `main` tras este cambio publica
  `main`; la etiqueta `v1.0.0` (D18.2) publica `v1.0.0` y `latest`.

### D18.6 — README en inglés, con su versión en español enlazada

- **Contexto:** el README solo tenía el título, y es la portada del repositorio
  en GitHub: lo primero que ve quien lo evalúa o lo clona. D0.2 pone la
  documentación en español y el código en inglés; el README ya estaba en
  inglés, igual que el informe y la comparación arquitectónica. Se pidió la
  versión base en inglés, con la opción de leerla en español desde el
  principio de la página.
- **Opciones:**
  - (a) solo en inglés;
  - (b) un único fichero con las dos lenguas;
  - (c) `README.md` en inglés y `README.es.md` en español, cada uno con un
    enlace al otro en su primera línea;
  - (d) solo en español.
- **Decisión:** (c). Las dos versiones tienen las mismas secciones: resumen y
  encuadre del curso, motivación, R1–R9 con su mecanismo y su corte, modelo de
  fallos y garantías, arquitectura, primeros pasos, pruebas, mapa de la
  documentación, límites conocidos, autores y licencia.
- **Porqué:** GitHub muestra `README.md` como portada, y un enlace relativo en
  la primera línea funciona en su previsualización sin depender de nada
  externo. (b) duplica la portada y mezcla los idiomas en cada sección. (a)
  deja fuera a quien lee en el idioma del curso y de `plan/`. (d) se aparta del
  resto de la documentación de entrega, que está en inglés.
- **Alcance:** el README resume y remite al informe para el detalle; no repite
  el manual. Así, un cambio del sistema se documenta en el informe y, como
  mucho, cambia una cifra del README.
- **Consecuencias:** las dos versiones se mantienen a la par: un cambio en una
  va también a la otra, con las mismas secciones y los mismos enlaces.

### D18.7 — La versión entregada es `v1.0.0`, una etiqueta anotada

- **Contexto:** el corte C8 pide la versión etiquetada. D18.2 la deja para el
  final, y D18.5 publica la imagen cuando se sube una etiqueta `v*`.
- **Opciones:**
  - (a) una etiqueta ligera o (b) una anotada;
  - numerarla `v1.0.0` o dentro de `v0.x`;
  - además, una página de *release* en GitHub.
- **Decisión:** (b), `v1.0.0`, sobre el commit que cierra la Fase 8. La página
  de *release* es opcional y no forma parte del corte.
- **Porqué:** una etiqueta anotada guarda quién la puso, cuándo y por qué, y
  es la que `git describe` toma por defecto como versión. 1.0.0 porque es la
  primera versión entregada: cumple R1–R9 y su interfaz queda fijada (el
  formato del trabajo, la API HTTP y los códigos de salida), así que desde
  aquí un cambio incompatible es una versión mayor; es el mismo argumento que
  usó D18.3 para cambiar los códigos antes. El prefijo `v` es el que espera
  el paso de publicación.
- **Consecuencias:** el commit etiquetado no puede citar la ejecución de la CI
  de su propia etiqueta, que todavía no existe. La evidencia del cierre es la
  ejecución sobre `main` (§9); la de la etiqueta repite todas las suites antes
  de publicar `v1.0.0` y `latest`.

### D18.8 — El cliente comprueba los límites de tamaño antes de enviar (`v1.0.1`)

- **Contexto:** la pasarela rechaza con `413` un blob de más de 16 MiB y un
  trabajo de más de 1 MiB mirando `Content-Length`, antes de leer el cuerpo:
  los blobs viajan enteros en memoria (D11.5), y leer para descartar gastaría
  la memoria y la red que el límite protege. El cliente, que sigue enviando,
  recibe un `Broken pipe` cuando se cierra la conexión y no llega a leer el
  `413`. Lo trata como falta de respuesta: sale con 3 y «cannot reach the
  gateway», cuando D15.7 da 4 a un cuerpo demasiado grande, y `submit`
  reintenta tres veces reenviando el cuerpo. Reproducido contra el clúster:

  | Envío | Código | Mensaje |
  |-------|:------:|---------|
  | Entrada de 16 MiB + 1 byte | 3 | `cannot reach the gateway … Broken pipe` |
  | Entrada de 16 MiB justos | 0 | Aceptada |
  | Trabajo de 2 MiB | 4 | `HTTP 413: body over 1048576 bytes`: el cuerpo cupo en los búferes del socket |
  | Trabajo de 20 MiB | 3 | `cannot reach the gateway … Broken pipe` |
- **Opciones:**
  - (a) el cliente compara el tamaño con los límites antes de enviar;
  - (b) la pasarela lee y descarta el cuerpo antes de contestar `413`;
  - (c) `Expect: 100-continue`, para que la pasarela conteste antes de
    recibir el cuerpo;
  - (d) subir los límites o trocear los blobs.
- **Decisión:** (a). Los límites siguen definidos en la pasarela (`MAX_BLOB` y
  `MAX_BODY`) y el cliente los importa de ahí, así que no hay una segunda
  copia que mantener. Una entrada o un trabajo demasiado grandes salen con 4 y
  un mensaje con su tamaño y el límite, sin enviar nada y sin reintentar.
- **Porqué:** (b) obliga al cliente a mandar hasta el último byte para nada,
  justo lo que el límite quiere evitar. (c) no lo implementa `urllib`, y
  rodearlo exigiría escribir el cliente HTTP a mano. (d) cambia la
  arquitectura (D11.5) y no es un arreglo. La pasarela sigue siendo la frontera
  de confianza: la comprobación del cliente es un adelanto, no un sustituto, y
  un cliente que no la haga sigue recibiendo el `413` o el corte.
- **Versión:** la interfaz no cambia, porque el código 4 ya era el previsto
  para un cuerpo demasiado grande, así que es `v1.0.1` (D18.7).
- **Consecuencias:** el tamaño del trabajo se comprueba después de subir sus
  entradas, porque el cuerpo lleva sus digests. Un trabajo que no quepa puede
  dejar subidas entradas que nadie usará; como se guardan por contenido, un
  reenvío las reutiliza. Importar la pasarela no arrastra Ray al cliente: Ray
  solo se importa dentro de su `main`.

### D18.9 — Un fallo del trabajo nunca cuenta como de infraestructura (`v1.0.1`)

- **Contexto:** al probar los bordes del sistema contra el clúster aparecieron
  trabajos que se aceptan, y cuyo intento lanza una excepción que el ejecutor
  no captura. Ray la entrega como `RayTaskError`, el clasificador la cuenta como
  `WORKER` (D09.1) y se gastan cuatro intentos antes de terminar en `ERROR`:
  justo la confusión entre fallo de la tarea y de la infraestructura que R6
  prohíbe.

  | Caso | Excepción en el trabajador |
  |------|----------------------------|
  | Carácter nulo en un argumento, una variable de entorno o una ruta | `ValueError: embedded null byte` |
  | Nombre de programa de 300 caracteres | `OSError: File name too long` |
  | Entradas `a` y `a/b` en la misma tarea | `FileExistsError` al colocarlas |
  | Salida `x` de una dependencia y entrada `x/y` propia | `IsADirectoryError` al colocarlas |
- **Opciones:**
  - (a) rechazar en la pasarela, la frontera de confianza, lo que no puede
    llegar a un proceso: caracteres nulos y rutas que exigen que un fichero
    sea a la vez un directorio;
  - (b) capturar en el ejecutor cualquier excepción y devolverla como fallo de
    la tarea;
  - (c) enseñar al clasificador a mirar el tipo de excepción dentro de
    `RayTaskError`.
- **Decisión:** (a) para lo que se puede saber al recibir el trabajo, y en el
  espacio aislado, clasificar por `errno` el fallo al lanzar el programa:
  - la validación rechaza, con todos los errores a la vez, los caracteres nulos
    en argumentos, valores de entorno y rutas, y que una ruta que llega al
    espacio de trabajo (entrada propia o salida de una dependencia) esté dentro
    de otra;
  - el espacio aislado devuelve 127 si el programa no se encuentra (`ENOENT`,
    `ENOTDIR`, `ENAMETOOLONG`) y 126 si no puede ejecutarse (`EACCES`, `EPERM`,
    `ENOEXEC`, `EISDIR`, `ELOOP`), como un intérprete de órdenes. Cualquier otro
    `errno` sigue siendo del trabajador.
- **Porqué:** (b) convertiría en fallo de la tarea también los del trabajador,
  como quedarse sin procesos o sin descriptores (`EAGAIN`, `EMFILE`, `ENOMEM`),
  que deben reintentarse: el error contrario. (c) ata el clasificador a los
  detalles del ejecutor y solo actúa después de lanzar un intento que ya se
  sabía condenado. Con (a), el trabajo se rechaza con 4 antes de gastar nada, y
  lo único que el espacio aislado decide es si el programa que nombra el
  trabajo puede ejecutarse o no.
- **Lo ya aceptado:** el coordinador vuelve a validar cada trabajo al repetir
  su diario (D14.1), y un constructor que falla deja al coordinador sin
  arrancar (D14.3). Si las reglas nuevas se aplicaran también ahí, un trabajo
  aceptado antes de ellas dejaría al sistema respondiendo `503` para siempre.
  Por eso `parse_job` las aplica solo al admitir; el diario se lee sin ellas,
  porque lo que guarda ya se aceptó. Una regla de admisión decide qué entra a
  partir de ahora, no reescribe lo que ya entró.
- **Consecuencias:** cambian `spec.py`, `sandbox.py` y la lectura del diario en
  `store.py`. Un trabajo con esos casos sale con 4 al enviarlo. Los trabajos de
  ese tipo que ya estén en un diario se siguen leyendo, y sus intentos en vuelo
  vuelven a fallar como antes.

### D18.10 — El cliente no lee de más ni sale con un código que no le toca (`v1.0.1`)

- **Contexto:** en la misma revisión de bordes, el cliente se salía de la
  tabla de D15.7 en cuatro casos, y en uno leía lo que no debía:

  | Caso | Visto | Esperado |
  |------|-------|----------|
  | Entrada con un carácter nulo en su ruta | Traza de Python, código 1 | 4, sin traza |
  | Entrada `../fuera.txt` o una ruta absoluta | 4, pero el cliente ya había leído y subido un fichero de fuera de la carpeta del trabajo | 4, sin leer nada |
  | `wait --interval -1`, `nan` o `inf` | Traza de Python, código 1 | 64, uso incorrecto |
  | `artifacts` de una tarea que no terminó bien (`RUNNING`, `FAILED`…) | 0, sin descargar nada ni avisar | 5, diciendo en qué estado está |
- **Opciones:**
  - para las rutas: (a) que el cliente valide cada entrada antes de leerla, o
    (b) dejarlo en manos de la pasarela, que la rechaza después de que el
    cliente la haya subido;
  - para `artifacts`: (c) devolver 5 si la tarea no terminó bien, o (d) seguir
    con 0 y avisar por la salida de error.
- **Decisión:** (a) y (c). El cliente comprueba cada entrada con la misma regla
  de rutas que la pasarela (`is_workspace_path`), más el carácter nulo, antes
  de abrirla, y lista todas las inválidas a la vez: código 4, sin leer ni
  enviar nada. `--interval` admite solo segundos finitos y no negativos, y lo
  demás es un error de uso. `artifacts` de una tarea en un estado distinto de
  `SUCCEEDED` sale con 5 y nombra el estado; una tarea que terminó bien sin
  salidas declaradas sigue saliendo con 0.
- **Porqué:** (b) ya era lo que pasaba: el rechazo llegaba tarde, después de
  leer un fichero que el trabajo no tenía por qué tocar. Una ruta de entrada es
  a la vez una ruta local y una del espacio de trabajo, así que la regla que
  protege al trabajador también protege al cliente. (d) deja a un script sin
  forma de saber que no descargó nada: los artefactos que pide no existen, y
  eso es un «no encontrado».
- **Consecuencias:** cambia `dpes/cli.py`, y D15.7 recoge los casos nuevos en
  los códigos 4, 5 y 64.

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
| Código 3 también para un `503` | `submit` y `wait` reintentan ante un `503` (D14.5); el código con que salen si sigue lo fija D18.3 |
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

## 6. Pruebas de D18.3

| Nivel | Fichero | Qué comprueba |
|-------|---------|---------------|
| Unitarias | `tests/unit/test_cli.py` (`ExitCodesTest`) | Un código por caso y comando. `wait` de un trabajo inexistente es 5, no `ERROR`; un `503` que no cesa es 3, no `FAILED`. Fichero del trabajo ausente o con JSON inválido, y carpeta de destino donde no se puede escribir: 6, sin petición y sin traza. Una lista JSON como trabajo llega a la pasarela y es 4. Una tarea que el trabajo no tiene es 5. Argumentos que faltan: 64; `--help` sigue en 0. Ctrl+C en `wait`: 130; en `logs -f`: 0 |
| Unitarias | `tests/unit/test_cli.py` (`LogsTest`), `tests/unit/test_gateway.py` | Los mismos códigos a través de la pasarela real: rechazo 4, coordinador que falla 3, inexistente 5, uso de `-n` con `-f` 64, entrada ausente 6, artefacto alterado o con ruta fuera de la carpeta 7 |
| Extremo a extremo | `tests/e2e/test_logs.py`, `tests/e2e/test_dag.py` | Contra el clúster: petición rechazada 4, trabajo o tarea inexistente 5, pasarela ausente 3; un ciclo y un recurso que ningún nodo tiene se rechazan con 4 |

La prueba que espera a un coordinador mudo ya no consume los 60 s de margen
de `wait`: lo fija a 0, como la del `503`. La suite unitaria pasa de unos 70 s
a unos 10 s.

## 7. Pruebas de D18.4 y D18.5

| Qué | Cómo | Resultado |
|-----|------|-----------|
| D18.4 desde un clon limpio | `git clone` del repositorio con los cambios de este paso aplicados, idéntico al árbol de trabajo (`diff -r`), y `python3 scripts/demo.py` desde él | En verde en 132 s: el ejemplo `SUCCEEDED`, el binario imprime `hola, mundo` en el anfitrión, el reenvío sale entero de la caché (4 aciertos), 37 pruebas de extremo a extremo y 9 desde el anfitrión |
| D18.4: un paso que falla detiene la demostración | Sin `docker` en el `PATH` | Sale con 1 y `demo: cannot run docker`, sin traza |
| D18.4 en la CI | El paso de demostración sustituye a los de extremo a extremo y desde el anfitrión | Se comprueba con el siguiente push |
| D18.5: el flujo es válido | El YAML de la CI, leído con `yaml.safe_load` | Válido; `cluster` con `packages: write` y la publicación tras la demostración |
| D18.5: nombres y etiquetas | El paso de publicación ejecutado con `bash`, con `docker` sustituido por `echo` y el entorno de GitHub simulado | Push a `main`: `…/distributed-process-execution-system:main`. Etiqueta `v1.0.0`: `:v1.0.0` y `:latest`. Nombre en minúsculas |
| D18.5: publicación real | La CI de GitHub | El siguiente push a `main` publica `main`; la etiqueta `v1.0.0`, la versión |

En una máquina que ya ejecutó el ejemplo, también el primer envío sale de la
caché: el volumen `dpes-data` guarda los resultados entre ejecuciones. La
comprobación del guion solo exige que el reenvío no ejecute nada.

## 8. Pruebas de D18.6

| Qué | Cómo | Resultado |
|-----|------|-----------|
| Las dos versiones van a la par | Secciones y enlaces de cada una | 11 secciones y 24 enlaces en cada versión |
| Los enlaces llevan a algo | Cada enlace relativo, contra el árbol del repositorio | Todos existen |
| El índice funciona | Cada entrada, contra el ancla que GitHub genera para su encabezado, acentos incluidos | Ninguna rota, tampoco las que apuntan al manual |
| El ejemplo es un trabajo válido | El bloque JSON, leído con `json.loads` | Válido |
| El paso a paso funciona | `submit`, `wait`, `artifacts` y `logs` tal como están escritos, contra el clúster | Todos salen con 0; el log de `test` imprime `hola, mundo` |
| Lo que solo se ve en GitHub | El diagrama Mermaid y la insignia de la CI | Al subir el cambio |

## 9. Cierre de la Fase 8: el corte C8

La ejecución 46775176933 de la CI, sobre `4aa3e0a` en `main`, pasó entera:
unitarias y cobertura; en el clúster, unitarias como root, integración, la
demostración desde la copia limpia (117 s) y la publicación de la imagen.

| Criterio de C8 ([03](03-fases-y-dependencias.md)) | Evidencia |
|---------------------------------------------------|-----------|
| Desde un clon limpio, un comando levanta el clúster y ejecuta los guiones de C1 a C7 | `scripts/demo.py` (D18.4): en esa ejecución, desde la copia limpia de la CI; en Ubuntu, desde un clon (§7) |
| La imagen está publicada | El paso de publicación de esa ejecución subió `main` a `ghcr.io/sebagonz106/distributed-process-execution-system`; su manifiesto se lee sin credenciales (HTTP 200) |
| La versión está etiquetada | `v1.0.0` sobre el commit que cierra la fase (D18.7); la ejecución de la etiqueta publica `v1.0.0` y `latest` |
| Reiniciar el coordinador a mitad de un trabajo no impide que termine | `tests/e2e/test_restart.py`, dentro de la demostración de esa ejecución |

El commit de cierre solo cambia documentación: el código etiquetado es el que
pasó esa ejecución.

**Tras etiquetar.** El commit de cierre es `f82cbc3`, y `v1.0.0` es una
etiqueta anotada sobre él. Las dos ejecuciones de la CI sobre ese commit
pasaron enteras: la de `main` (46781607932) y la de la etiqueta (46781695362),
que publicó `v1.0.0` y `latest`. En GHCR, consultado sin credenciales:

| Etiqueta | Digest | Publicada por |
|----------|--------|---------------|
| `v1.0.0` | `sha256:768c0718f4e1bc16c1b2b8d21e3ad6f5f1cf8425d2d3ac5e6a889bc8431af2b6` | 46781695362 |
| `latest` | `sha256:768c0718f4e1bc16c1b2b8d21e3ad6f5f1cf8425d2d3ac5e6a889bc8431af2b6` | 46781695362 |
| `main` | `sha256:1ff361af44045c79e6e2e490dc1d25fbdecb9129bfb85055a361ea069dde8cf5` | 46781607932 |

`v1.0.0` y `latest` son la misma imagen: la que pasó las suites de la
ejecución de la etiqueta. `main` tiene otro digest aunque sale del mismo
commit: dos construcciones del mismo código no dan los mismos bytes, que es el
motivo de D18.5 para publicar la imagen probada en vez de reconstruirla.

## 10. Pruebas de D18.8 (`v1.0.1`)

| Nivel | Qué | Resultado |
|-------|-----|-----------|
| Unitarias, contra la pasarela real en proceso (`tests/unit/test_gateway.py`, `CliTest`) | Entrada de 16 MiB + 1 byte; entrada de 16 MiB justos; trabajo de 20 MiB | Antes del arreglo, las dos que se pasan salían con 3 por `Broken pipe`. Ahora salen con 4, sin que la pasarela reciba nada y sin reintentos; la de 16 MiB justos se envía |
| Contra el clúster, con el cliente | Los cuatro envíos de D18.8 | 16 MiB + 1: 4. 16 MiB: 0. Trabajo de 2 MiB: 4. Trabajo de 20 MiB: 4. Todos con el tamaño y el límite, en menos de medio segundo |
| Suites, en Ubuntu, con la imagen reconstruida | Unitarias como root, integración y `scripts/demo.py` (ejemplo, extremo a extremo y desde el anfitrión) | 412, 55, 37 y 9 en verde; la demostración sale con 0 |

## 11. Pruebas de D18.9 (`v1.0.1`)

| Nivel | Qué | Resultado |
|-------|-----|-----------|
| Unitarias (`test_spec.py`, `AdmissionTest`) | Carácter nulo en argumento, entorno, entrada y salida; entradas `a` y `a/b`; salida `x` de una dependencia y entrada `x/y`; rutas vecinas `a/b`, `a/c` y `ab`; lectura sin las reglas de admisión | Rechazados con todos sus errores; las vecinas pasan; lo ya aceptado se lee |
| Unitarias (`test_store.py`) | El diario devuelve un trabajo aceptado antes de una regla más estricta | Lo devuelve igual |
| Unitarias (`test_sandbox.py`) | Nombre de programa de 300 caracteres; un fichero ejecutable que no es un programa; `EAGAIN` al lanzar | 127 y 126 como fallo de la tarea; `EAGAIN` sigue saliendo como fallo del trabajador |
| Contra el clúster, con el diario de esta máquina | El coordinador nuevo arranca repitiendo un diario con trabajos que las reglas nuevas rechazarían | Arranca; `status` sirve esos trabajos |
| Contra el clúster, los casos de D18.9 | Los mismos envíos que gastaban cuatro intentos `WORKER` | Nulos y rutas anidadas: 4 al enviar, con el campo y la ruta. Programa de 300 caracteres: un único intento, `TASK`, código 127 |
| Suites, con la imagen reconstruida | Unitarias como root, integración y `scripts/demo.py` | 420, 55, 37 y 9 en verde; la demostración sale con 0 |

## 12. Pruebas de D18.10 (`v1.0.1`)

| Nivel | Qué | Resultado |
|-------|-----|-----------|
| Unitarias, contra la pasarela real en proceso (`test_gateway.py`, `CliTest`) | Entrada por ruta absoluta y por `../`, ambas hacia un fichero que existe; entrada con un carácter nulo | 4, sin que el almacén reciba nada y sin traza |
| Unitarias (`test_cli.py`, `ExitCodesTest`) | `artifacts` en `PENDING`, `RUNNING`, `FAILED`, `ERROR` y `SKIPPED`; tarea que terminó bien sin salidas; `--interval` de `-1`, `nan`, `inf` y `abc` | 5 nombrando el estado; 0; 64 sin hacer ninguna petición |
| Contra el clúster, con el cliente | Las sondas de la revisión: `artifacts` en `RUNNING` y en `FAILED`; `wait --interval -1`; entradas `../fuera.txt` y con un carácter nulo | 5 y 5; 64; 4 y 4, sin leer el fichero de fuera. Al terminar la tarea, `artifacts` descarga su salida con 0 |
| Suites, con la imagen reconstruida | Unitarias como root, integración y `scripts/demo.py` | 425, 55, 37 y 9 en verde; la demostración sale con 0 |
