# Hackathon: mantenimiento predictivo en un parque eólico

Un agente de IA que ve el fallo de un aerogenerador **antes de que ocurra** y decide qué hacer según **lo que el equipo de mantenimiento puede enviar en ese momento**.

Está construido sobre **[Confluent Intelligence](https://www.confluent.io/product/confluent-intelligence/)**, el servicio gestionado de Confluent Cloud para construir sistemas de IA en tiempo real con Kafka y Flink. Usa sus tres componentes:

| Componente de Confluent Intelligence | Qué hace aquí |
|---|---|
| **AI/ML Functions** | Detectan la deriva de la turbina: `ML_DETECT_ANOMALIES` por señal y `ML_DETECT_ANOMALIES_ROBUST` multivariante (vibración + temperatura juntas). `AI_FORECAST` estima cuándo cruzará la alarma |
| **Streaming Agents** | `maintenance_agent` corre dentro de Flink y decide por cada ventana anómala |
| **Real-Time Context Engine (RTCE)** | El agente consulta cuadrillas, repuestos y grúas **en vivo** por MCP |

Es la misma idea que el lab *Agentic Pit Decisions*, cambiando el coche por una turbina:

| Lab F1 (`walkthrough.md`) | Este proyecto |
|---|---|
| `car_telemetry`, sensores del coche | `turbine_telemetry`, 12 turbinas cada 2 s |
| `ML_DETECT_ANOMALIES` sobre la temperatura del neumático | `ML_DETECT_ANOMALIES` por señal **y** `ML_DETECT_ANOMALIES_ROBUST` multivariante sobre vibración y temperatura del aceite |
| `pit_strategy_agent` decide `PIT NOW / PIT SOON / STAY OUT` | `maintenance_agent` decide `STOP_TURBINE / REDUCE_LOAD / MONITOR / ESCALATE` |
| El agente solo ve el estado del coche | **El agente consulta equipos, repuestos y grúas en vivo vía RTCE** |

Esa última fila es el valor añadido con Confluent Intelligence. El agente F1 no usa herramientas; este sí.

## El problema de negocio

Un fallo de rodamiento en el multiplicador sin avisar cuesta mucho más que repararlo a tiempo. Las cifras son **supuestos** que debes sustituir por datos de un operador real y citar la fuente en el pitch:

| Concepto | Valor por defecto | Dónde cambiarlo |
|---|---|---|
| Fallo no planificado (multiplicador, grúa urgente, ~3 semanas sin producir) | 450.000 € | [`sql/07-business-value.sql`](./sql/07-business-value.sql) |
| Misma reparación planificada | 80.000 € | [`sql/07-business-value.sql`](./sql/07-business-value.sql) |

Con esos supuestos, cada fallo evitado ahorra unos 370.000 €. Las alarmas fijas por umbral generan falsas alertas, porque el viento mueve la vibración y la potencia con normalidad. Aquí el detector aprende el rango normal de **cada turbina** y solo avisa cuando se sale de él.

## Qué hace cada pieza de Confluent

| Pieza | Dónde | Qué aporta |
|---|---|---|
| **Flink SQL** | [`03-turbine-state.sql`](./sql/03-turbine-state.sql) | Agrega lecturas en ventanas de 20 s |
| **`ML_DETECT_ANOMALIES`** | `03` | Detecta la deriva en dos señales independientes, sin entrenar nada a mano |
| **`ML_DETECT_ANOMALIES_ROBUST`** (multivariante, Open Preview) | `03` | Mira vibración y temperatura **a la vez** y detecta cuando derivan juntas |
| **Modelo alojado en Confluent** | [`04`](./sql/04-model-and-rtce-tool.sql) | Claude sin claves ni cuenta cloud adicional |
| **Real-Time Context Engine (RTCE) como herramienta** | `04` | El agente consulta datos vivos por MCP en vez de fiarse del prompt |
| **Streaming Agent (`CREATE AGENT`, `AI_RUN_AGENT`)** | [`05`](./sql/05-agent-maintenance.sql), [`06`](./sql/06-insert-maintenance-decisions.sql) | Decide por cada ventana anómala y deja la decisión en un topic |
| **`AI_FORECAST` (opcional, Early Access)** | [`08`](./sql/08-optional-vibration-forecast.sql) | Convierte "hay desgaste" en "cruzará la alarma en N ventanas" |

## La historia que debe verse en la demo

1. Doce turbinas sanas. Durante el primer 35 % de la ejecución nadie se sale de su rango.
2. **WT-07** empieza a derivar: la vibración sube de ~2 a ~8 mm/s y el aceite se calienta.
3. El detector marca la anomalía en las dos señales.
4. El agente consulta `maintenance_resources`. La cuadrilla de su zona (**SUR**) está ocupada entre el 50 % y el 90 % de la ejecución, así que **envía a la del NORTE** y lo explica en `reason`.
5. Cada decisión queda en `maintenance_decisions`, con la acción, la cuadrilla, el repuesto y las horas hasta empezar.

El paso 4 es lo que demuestra el valor del contexto en vivo. Un agente sin herramienta enviaría siempre a la cuadrilla "correcta" aunque no estuviera libre.

## Cómo ejecutarlo

Necesitas el lab *Agentic Pit Decisions* desplegado (`uv run deploy`, opción 2). Reutilizamos su clúster, su Flink, su modelo y su tarjeta de credenciales (`tmp/agentic-pit-decisions-card.env`). Todo se lanza desde la raíz del repo.

```bash
# 0. Sin clúster: comprueba que la simulación es la que esperas
uv run python hackathon-wind-farm/turbine_sim.py --dry-run | head -3

# 1. Crear las dos tablas de entrada
uv run f1-sql --file hackathon-wind-farm/sql/01-source-turbine-telemetry.sql
uv run f1-sql --file hackathon-wind-farm/sql/02-source-maintenance-resources.sql

# 2. Crear turbine_state ANTES de arrancar el simulador (necesita 12 ventanas de historia normal)
uv run f1-sql --file hackathon-wind-farm/sql/03-turbine-state.sql

# 3. Modelo y herramienta RTCE
uv run setup-rtce --agent-connection
uv run f1-sql --file hackathon-wind-farm/sql/04-model-and-rtce-tool.sql

# 4. Arrancar el simulador (déjalo corriendo; una ejecución dura 20 min)
uv run python hackathon-wind-farm/turbine_sim.py
```

5. En la consola de Confluent Cloud, abre **Topics** y activa **Lightning Tables** en `maintenance_resources` y `turbine_state`. Es el mismo paso que la sección 5 del walkthrough. Sin él el agente no puede leer los recursos.
6. Crea el agente y empieza a decidir:

```bash
uv run f1-sql --file hackathon-wind-farm/sql/05-agent-maintenance.sql
uv run f1-sql --file hackathon-wind-farm/sql/06-insert-maintenance-decisions.sql
```

7. Revisa las decisiones y el valor:

```sql
SELECT turbine_id, window_time, action, crew, part, start_in_hours, reason
FROM maintenance_decisions;
```

Luego ejecuta [`sql/07-business-value.sql`](./sql/07-business-value.sql) para ver los euros.

Para repetir la demo: borra las tablas y los statements creados con `f1-sql` (o usa el SQL workspace) y relanza el simulador. La misma `--seed` genera siempre la misma ejecución.

## Pitch de 3 minutos

1. **Problema (30 s).** Un fallo de multiplicador sin avisar cuesta ~450 k€. Las alarmas fijas avisan tarde o gritan por nada.
2. **Solución (60 s).** Flink detecta que *esta* turbina se sale de *su* rango normal. Un agente decide parar, reducir carga o vigilar.
3. **Diferencial (60 s).** El agente consulta cuadrillas, repuestos y grúas en vivo por RTCE. Si la cuadrilla sur está ocupada, reencamina. Mostrar `reason` de WT-07.
4. **Valor (30 s).** Resultado de `07-business-value.sql`, aclarando que las cifras son supuestos y de dónde salen.

## Lo que no está comprobado

Sé exactamente qué se ha probado y qué no:

- **Comprobado:** el simulador (10 tests, determinista con semilla), el reparto de statements en cada `.sql`, y que `uv run pytest` y `ruff` pasan en el repo.
- **No ejecutado contra un clúster real.** No tengo acceso a tu Confluent Cloud, así que los SQL no se han corrido. Están construidos sobre la sintaxis de los ficheros del propio repo y de la documentación de Confluent, pero espera ajustar detalles en la primera ejecución. Los puntos con más riesgo:
  - Tres llamadas `OVER` (dos `ML_DETECT_ANOMALIES` y una `ML_DETECT_ANOMALIES_ROBUST`) en la misma consulta (`03`). `ML_DETECT_ANOMALIES_ROBUST` es Open Preview: si tu organización no la tiene, quita su bloque y la columna `multivariate_anomaly` y el resto funciona igual.
  - El `INSERT` con `AI_RUN_AGENT` y el formato de la respuesta (`06`). Si los campos salen nulos, mira `raw_response`.
  - `AI_FORECAST` es Early Access y puede no estar activo en tu organización (`08`, opcional).
- **Los euros son supuestos**, no medidos. Un jurado lo notará si no citas una fuente.

## Siguientes mejoras

- Añadir un segundo fallo (otra turbina) para demostrar que el agente prioriza cuando hay una sola cuadrilla libre.
- Publicar `maintenance_decisions` con Tableflow a Iceberg y consultar el histórico, como en la escena 3 del lab de aerolíneas.
- Sustituir los supuestos de coste por datos públicos de un operador real.
