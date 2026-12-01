# Wind Farm: mantenimiento predictivo con Confluent Intelligence

Proyecto de hackathon. Un agente de Confluent decide si parar, reducir carga o programar mantenimiento de un aerogenerador cuando detecta anomalías en sus sensores.

La documentación completa (caso de negocio, pasos, pitch y limitaciones) está en [`hackathon-wind-farm/README.md`](./hackathon-wind-farm/README.md).

## Requisito

Este proyecto reutiliza el lab *Agentic Pit Decisions* de [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse): su clúster, Flink, modelo y tarjeta de credenciales. Para ejecutarlo:

```bash
git clone https://github.com/confluentinc/quickstart-streamhouse.git
cd quickstart-streamhouse
uv run deploy            # opción 2: Agentic Pit Decisions
# copia la carpeta hackathon-wind-farm/ de este repo a la raíz del clon y sigue su README
```

Sin clúster puedes ver la simulación: `python hackathon-wind-farm/turbine_sim.py --dry-run | head`.
