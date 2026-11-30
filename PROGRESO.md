# Progreso

**Entrega:** martes 1 dic 2026 · **Actualizado:** 29 nov 2026

✅ hecho · 🟡 en curso · ⬜ pendiente

## Avance

`██████████` **10 de 10** — plan aprobado, 9 de 9 fases cerradas, versión `v1.0.1`

## Fases

| | Fase | Está cerrada cuando… | Requisitos | Quién | Cierre |
|:-:|------|----------------------|:----------:|:-----:|:------:|
| ✅ | Plan | Análisis, arquitectura, fases, calendario y diagramas aprobados | — | A | 14 nov |
| ✅ | 0 · Cimientos | Clúster de 3 nodos, CI en verde, experimento de fallos de Ray | — | A y B | 15 nov |
| ✅ | 1 · Una tarea | Se envía una tarea, corre aislada, se ve su estado y su salida | R1 R3 R5 | A y B | 15 nov |
| ✅ | 2 · DAG y recursos | Rombo en paralelo, ciclo rechazado, dependientes omitidos | R1 R2 | A | 15 nov |
| ✅ | 3 · Artefactos | Compila en un nodo, enlaza en otro, se descarga el binario | R3 R4 | B | 15 nov |
| ✅ | 4 · Logs | `logs -f` en vivo; el log sobrevive al trabajador muerto | R5 | B | 20 nov |
| ✅ | 5 · Fallos | Un guion por clase de fallo, con su reintento | R6 R8 | A | 15 nov |
| ✅ | 6 · Confirmación | El trabajador muere tras guardar: una sola ejecución | R7 | A | 16 nov |
| ✅ | 7 · Caché | Reenviar no ejecuta nada; cambiar un fichero recompila solo ese | R9 | B | 27 nov |
| ✅ | 8 · Entrega | Demo desde un clon limpio, imagen publicada, coordinador que sobrevive a su reinicio | — | A y B | 29 nov |

## Requisitos

| | R1 | R2 | R3 | R4 | R5 | R6 | R7 | R8 | R9 |
|---|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| Estado | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Se cumple al cerrar la fase | 2 | 2 | 3 | 3 | 4 | 5 | 6 | 5 | 7 |

## Transversal

| | Qué | Quién |
|:-:|-----|:-----:|
| ✅ | Sistema de logs descriptivo, con la traza de un trabajo verificada en la CI ([plan/10](plan/10-sistema-de-logs.md)) | A |
| ✅ | Trazas de lo construido después: artefactos, almacén de resultados e idempotencia ([plan/10 §2.1](plan/10-sistema-de-logs.md)) | B |
| ✅ | Comparación arquitectónica con GitHub Actions, Buildkite, HTCondor y Bazel, T5 ([docs/ARCHITECTURE_COMPARISON.md](docs/ARCHITECTURE_COMPARISON.md)) | B |
| ✅ | Informe técnico y manual de uso ([docs/TECHNICAL_REPORT.md](docs/TECHNICAL_REPORT.md)) | B |

## Entregado: `v1.0.1`

**Versión `v1.0.0`**, una etiqueta anotada sobre el commit que cierra la Fase 8
con el corte C8 ([plan/18](plan/18-fase-8-verificacion-y-entrega.md) §9,
D18.7). La CI de `main` está en verde sobre ese commit, `f82cbc3` (ejecución
46781607932), con la demostración desde la copia limpia y la publicación de la
imagen; la ejecución de la etiqueta (46781695362) pasó entera y publicó
`v1.0.0` y `latest` en GHCR, la misma imagen, que se descarga sin
credenciales.

**Verificado también en Linux, fuera de la CI** (Ubuntu 24.04): las cuatro
suites en verde y la demostración manual completa, con la compilación repartida
entre los dos trabajadores, los artefactos, la caché con su clave encadenada y
un fallo de cada clase. La imagen se construye también con una red lenta
(D18.1).

La Fase 8 deja, además del coordinador que sobrevive a su reinicio (A,
[plan/14](plan/14-fase-8-recuperacion-del-coordinador.md)), la comparación
arquitectónica y el informe con el manual (B):

- el informe y su manual, al día con el código
  ([plan/18](plan/18-fase-8-verificacion-y-entrega.md) §5);
- códigos de salida del cliente sin solapes: 0, 1 y 2 son solo el resultado de
  un trabajo, y cada fallo del cliente tiene el suyo (D18.3, D15.7);
- la demostración desde un clon limpio en un comando, `scripts/demo.py`, que
  la CI ejecuta en cada push (T6, D18.4);
- la publicación en GHCR de la misma imagen que probó la CI: `main` con cada
  push en verde y `vX.Y.Z` con cada etiqueta (T3, D18.5); el paquete es
  público y se descarga sin credenciales;
- el README en inglés, con su versión en español enlazada desde la primera
  línea (D18.6).

**`v1.0.1`** corrige un fallo hallado al probar el sistema a mano: una entrada
de más de 16 MiB o un trabajo de más de 1 MiB salían con el código 3 («cannot
reach the gateway»), porque la pasarela los rechaza sin leerlos y corta la
conexión. Ahora el cliente comprueba los dos límites antes de enviar y sale con
4, con el tamaño y el límite (D18.8). Corrige además que un fallo del propio
trabajo contara como de infraestructura: un carácter nulo, un programa que no
se puede lanzar o dos rutas que chocan gastaban cuatro intentos `WORKER` hasta
`ERROR`. Ahora se rechazan al enviarlos o fallan como `TASK` (D18.9). Y el
cliente ya no lee ficheros de fuera de la carpeta del trabajo, ni sale con una
traza o con 0 cuando le toca otro código: entradas con rutas inválidas (4),
`--interval` inválido (64) y `artifacts` de una tarea que no terminó bien (5)
(D18.10).

Pruebas, en verde en Linux: 425 unitarias (367 en Windows), 55 de integración,
37 de extremo a extremo y 9 desde el anfitrión.

Los contratos de `dpes/messages.py` quedaron congelados al cerrar la Fase 1
sin que B los revisara; cambiarlos ahora requiere una decisión escrita
([plan/07](plan/07-fase-1-una-tarea.md)).

Hallazgo de la Fase 0: con un trabajador pausado o sin red, Ray no avisa en
3 minutos; el plazo propio del coordinador es la única señal
([plan/06](plan/06-fase-0-cimientos.md), D06.14).

---

Para actualizar: cambiar el icono de la fila, un bloque de la barra y la fecha.
El detalle de cada fase está en
[plan/03-fases-y-dependencias.md](plan/03-fases-y-dependencias.md) y el
calendario en [plan/04-plan-de-implementacion.md](plan/04-plan-de-implementacion.md).
