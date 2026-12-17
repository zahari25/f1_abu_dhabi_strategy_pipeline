# F1 Abu Dhabi 2023 - Race Strategy & Pace Analysis

Proyecto de Data Engineering con **Databricks** y arquitectura **Medallion** aplicado al análisis de estrategia y ritmo de carrera del Gran Premio de Abu Dhabi 2023.

## Objetivo
Analizar el ritmo de carrera, la degradación de neumáticos y las estrategias de stints de los pilotos usando datos reales de Fórmula 1, siguiendo buenas prácticas
de ingeniería de datos.

## Arquitectura Medallion

| Capa             | Tabla                                                                                      | Descripción                   
|
|---------------|-----------------------------------------------------------------|-----------------------------------------------------------------|
| Bronze          | `bronze_laps_abu_dhasi_2023`                                           |  Datos crudos de vueltas
| 
| Silver             |  `silver_laps_abu_dhasi_2023`                                          |  Datos limpios y preparados
|  Gold             |  `gold_pace_by_compound`                                                   |  Ritmo promedio por compuesto de neumático                  |
|
|  Gold             |  `gold_pace_by_driver`                                                       |  Ritmo promedio por piloto
|
|  Gold             |  `gold_pace_by_team`                                                          |  Ritmo promedio por equipo
|
|  Gold             |  `gold_fastest_lap_by_driver`                                         |  Mejor vuelta por piloto
|
|  Gold             |  `gold_stint_strategy`                                                      |  Análisis de stints y estrategia
|  Gold             |  `gold_strategy_summary`                                                   |  Resumen de número de stints
|  Gold             |  `gold_green_flag_pace`                                                     |  Ritmo solo en vueltas de bandera verde

## Dashboard
Se creó un Dashboard interactivo en Databricks con las siguientes visualizaciones: 
- Ritmo promedio por compuesto de neumático
- Ritmo promedio por piloto
- Ritmo promedio por equipo
- Mejor vuelta por piloto
- Número de stints por piloto
- Ritmo en vueltas de bandera verde

## Principales hallazgos
- El compuesto **HARD** fue el más utilizado y mostró buen ritmo.
- La mayoría de los pilotos realizaron **3 stints** (2 paradas).
- Se identificaron diferencias claras de ritmo entre equipos.

## Tecnologías utilizadas
- Databricks Free Edition
- Apache Spark / PySpark
- Delta Lake
- Unity Catalog
- Databricks Dashboards

## Dataset
- **Fuente** : F1 2023 Abu Dhabi GP - Telemetry and Lap Data (Kaggle)
- **Registros** : 1,157 vueltas
- **Contenido** : Tiempos de vuelta, compuestos de neumáticos, vida del neumático, stints, equipos y pilotos.

## Captura del Dashboards

![[Captura de pantalla 2026-12-16 233531.png]]

#### 1. Ritmo Promedio por Compuesto de Neumático
Muestra el tiempo promedio de vuelta según el tipo de neumático (HARD, MEDIUM, y SOFT).
El compuesto HARD fue el más utilizado y presentó un ritmo competitivo, mientras que el SOFT tiene muy pocos registros.

Barra más baja = más rápido
Barra más alta = más lento

#### 2. Ritmo Promedio por Piloto
Compara el ritmo medio de cada piloto durante la carrera.
Permite identificar quiénes mantuvieron el mejor pace a lo largo del Gran Premio.

![[Captura de pantalla 2026-12-16 233626.png]]

#### 3. Ritmo promedio por Equipo
Agrupa el rendimiento por escudería.
Ayuda a ver qué equipos tuvieron mejor ritmo de carrera de forma general. 

#### 4. Mejor Vuelta por Piloto
Muestra la vuelta más rápida de cada piloto.
Útil para identificar el potencial máximo de cada auto y piloto en condiciones ideales.

![[Captura de pantalla 2026-12-16 233656.png]]

#### 5. Número de Stints por Piloto
Indica cuántos stints realizó cada piloto (estrategia de paradas).
La mayoría usó 3 stints (2 paradas), mientras que algunos pilotos hicieron estrategias diferentes.

#### 6. Ritmo en Vueltas de Banderas Verde
Analiza solo las vueltas disputadas en condiciones normales (sin Safety Car).
Da una visón más limpia del verdadero ritmo de carrera de cada piloto.
## Estructura del proyecto
notebooks/
|---- Ingestion_F1.ipynb
|
images/
|--- Dashboard_capture/



## Autor
ErickaA
