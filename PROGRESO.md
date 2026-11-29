# Progreso

**Entrega:** martes 1 dic 2026 · **Actualizado:** 1 dic 2026

✅ hecho · 🟡 en curso · ⬜ pendiente

## Avance

`█████████░` **9 de 10** — plan aprobado, 8 de 9 fases cerradas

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
| 🟡 | 8 · Entrega | Demo desde un clon limpio, imagen publicada, coordinador que sobrevive a su reinicio | — | A y B | 30 nov |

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

## Siguiente: 8 · Entrega (A y B)

**La CI de `main` vuelve a estar en verde** (ejecución 46711724701, sobre
`17db1da`). Estuvo en rojo del 26 nov al 1 dic: dos pruebas de extremo a
extremo de `test_dag` esperaban el código de salida 3 al rechazarse un trabajo,
y el cliente da 1 desde la unificación de los códigos de salida (`974f7f5`,
D15.7); al caer ese paso, las pruebas desde el anfitrión no corrían.

**Verificado también en Linux, fuera de la CI** (Ubuntu 24.04, sobre
`45dd65d`): las cuatro suites en verde y la demostración manual completa, con
la compilación repartida entre los dos trabajadores, los artefactos, la caché
con su clave encadenada y un fallo de cada clase. Con una red lenta, la
construcción de la imagen fallaba al descargar Ray; ahora `pip` espera más y
reintenta ([plan/18](plan/18-fase-8-verificacion-y-entrega.md), D18.1).

El informe técnico y su manual están al día con el código
([plan/18](plan/18-fase-8-verificacion-y-entrega.md) §5). Los códigos de
salida del cliente ya no se solapan: 0, 1 y 2 son solo el resultado de un
trabajo, y cada fallo del cliente tiene el suyo (D18.3, D15.7).

La demostración desde un clon limpio es un comando, `scripts/demo.py`, y la
CI la ejecuta en cada push (T6, D18.4). La CI publica en GHCR la misma imagen
que probó: `main` con cada push en verde y `vX.Y.Z` con cada etiqueta (T3,
D18.5); el dueño del paquete lo hace público una vez.

El README presenta el proyecto en inglés, con su versión en español enlazada
desde la primera línea, y remite al informe para el detalle (D18.6).

De la Fase 8 solo falta la versión etiquetada, que va al final (D18.2). Ya
están el
coordinador que sobrevive a su reinicio (A, [plan/14](plan/14-fase-8-recuperacion-del-coordinador.md)),
la comparación arquitectónica y el informe con el manual (B).

Pruebas hoy, en verde en Linux: 409 unitarias (354 en Windows), 55 de
integración, 37 de extremo a extremo y 9 desde el anfitrión.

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
