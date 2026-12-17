# Taller 01 · Dos productos de datos con arquitectura medallón

Proyecto final de *Ingeniería de Datos e IA con Databricks* (19.ª edición). Se ejecuta completo en **Databricks Free Edition** con cómputo serverless.

| Producto | Tipo | Ejecución |
|---|---|---|
| **Comercial** | Batch (clientes, productos y ventas; SCD2) | Job programado cada 24 horas |
| **Telemetría** | Real time (lecturas de sensores) | Job con trigger de llegada de archivo |

## Estructura

```
ProductosDeDatos/
├── Comercial/resources/notebook/
│   ├── 0.Nb_Configuracion
│   ├── 1.Nb_Bronce_Comercial
│   ├── 2.1.Nb_Plata_Clientes_SCD2
│   ├── 2.2.Nb_Plata_Productos_SCD2
│   ├── 2.3.Nb_Plata_Ventas
│   ├── 3.Nb_Oro_Comercial
│   └── 9.Nb_Reiniciar_Comercial
└── Telemetria/resources/notebook/
    ├── 0.Nb_Configuracion
    ├── 1.Nb_Bronce_Telemetria
    ├── 2.Nb_Plata_Telemetria
    ├── 3.Nb_Oro_Telemetria
    └── 9.Nb_Reiniciar_Telemetria
```

## Convenciones

- Tablas de plata y oro con columnas en **PascalCase** y `COMMENT` en cada columna.
- Bronce guarda el dato como llega más `_archivo` y `_fecha_ingesta`.
- Cada notebook empieza con una celda Markdown (qué hace, qué lee, qué escribe).
- Catálogo y volúmenes se pasan por **widgets**, no escritos a mano.
- Los archivos viven en **volúmenes de Unity Catalog** (nada de `dbfs:/`).

## Idempotencia

- Bronce Comercial: `COPY INTO` no vuelve a cargar archivos ya cargados.
- Plata Comercial: marca de agua en `plata.control_procesamiento` + `MERGE`.
- Bronce/Plata Telemetría: checkpoint de Structured Streaming + `MERGE` por `LecturaId`.
- Oro: `CREATE OR REPLACE TABLE ... AS SELECT` desde plata.
