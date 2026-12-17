# Databricks notebook source
# MAGIC %sql
# MAGIC Create schema if not exists devsquad_bt.f1_strategy_project
# MAGIC comment 'Proyecto Portfolio - F1 Race Strategy & Pace Analysis (Abu Dhabi 2023)';

# COMMAND ----------

# MAGIC %sql
# MAGIC show schemas in devsquad_bt;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * 
# MAGIC from devsquad_bt.f1_strategy_project.bronze_laps_abu_dhabi_2023
# MAGIC limit 10;

# COMMAND ----------

df = spark.table("devsquad_bt.f1_strategy_project.bronze_laps_abu_dhabi_2023")

print("Total de registros:", df.count())
print("Total de columnas:", len(df.columns))
print("\nNombres de columnas:")
print(df.columns)

# COMMAND ----------

from pyspark.sql.functions import col, when, round as spark_round

# Leer Bronze
df_bronze = spark.table("devsquad_bt.f1_strategy_project.bronze_laps_abu_dhabi_2023")

print("Registros originales:", df_bronze.count())

# Limpieza basica
df_silver = df_bronze.filter(
    (col("LapTimeSeconds").isNotNull()) &
    (col("LapTimeSeconds") > 0)
)

# Opcional: quitar vueltas bajo Safety Car / VSC (TrackStatus normalmente 1 = verde)
# Ajusta segun los valores reales que tengas en TrackStatus
df_silver = df_silver.withColumn(
    "IsGreenFlag",
    when(col("TrackStatus") == "1", True).otherwise(False)
)

# Guardar Silver
df_silver.write.mode("overwrite").option("overwriteShema", "true").saveAsTable(
    "devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023"
)

print("Tabla Silver creada")
print("Registros en Silver:", df_silver.count())

# COMMAND ----------

# Gold 1: Ritmo promedio por compuesto de neumatico 
# Que compuesto dio el mejor ritmo?

from pyspark.sql.functions import col, avg, count, round as spark_round

df = spark.table("devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023")

df_compound = df.groupBy("Compound") \
    .agg(
        spark_round(avg("LapTimeSeconds"), 3).alias("avg_laps_time"),
        count("*").alias("total_laps")
    ).orderBy("avg_laps_time")

df_compound.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_pace_by_compound"
)

print("Tabla Gold creada: gold_pace_by_compound")
display(df_compound)

# COMMAND ----------

# Gold 2: Degradacion de neumaticos (tiempo vs vida del neumatico)
# Como se degrada el ritmo segun la vida del neumatico?

df_degradation = df.groupBy("Compound", "TyreLife").agg(
    spark_round(avg("LapTimeSeconds"), 3).alias("avg_laps_time"),
    count("*").alias("laps")
).orderBy("Compound", "TyreLife")

df_degradation.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_tyre_degradation"
)

print("Tabla Gold creada: gold_tyre_degradation")
display(df_degradation.limit(20))


# COMMAND ----------

# Gold útil: Ritmo por piloto
# Quien tuvo el mejor ritmo de carrera?

from pyspark.sql.functions import avg, count, round as spark_round

df = spark.table("devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023")

df_driver = (df.groupBy("Driver", "Team") 
    .agg(
        spark_round(avg("LapTimeSeconds"), 3).alias("avg_lap_time"),
        count("*").alias("laps_completed")
    )
    .orderBy("avg_lap_time")
)

df_driver.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_pace_by_driver"
)

print("Tabla Gold creada: gold_pace_by_driver")
display(df_driver)

# COMMAND ----------

# Gold 4: Analisis de Stints (estrategia de neumaticos)
# cuantas vueltas duro cada stint?
# Que compuesto uso cada piloto en cada stint?

from pyspark.sql.functions import avg, count, min, max, round as spark_round

df = spark.table("devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023")

df_stint = (df.groupBy("Driver", "Team", "Stint", "Compound")
             .agg(
                 count("*").alias("stint_laps"),
                 spark_round(avg("LapTimeSeconds"), 3).alias("avg_lap_time"),
                 min("TyreLife").alias("tyre_life_start"),
                 max("TyreLife").alias("tyre_life_end")
             ).orderBy("Driver", "Stint")
             )

df_stint.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_stint_strategy"
)

print("Tabla Gold creada: gold_stint_strategy")
display(df_stint)


# COMMAND ----------

# Gold 5: Mejor vuelta por piloto (Fastest Lap)

from pyspark.sql.functions import min as spark_min, col

df = spark.table("devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023")

df_fastest = (df.groupBy("Driver", "Team")
              .agg(
                  spark_min("LapTimeSeconds").alias("best_lap_time")
              )
              .orderBy("best_lap_time"))

df_fastest.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_fastest_lap_by_driver"
)

print("Tabla creada: gold_fastest_lap_by_driver")
display(df_fastest)

# COMMAND ----------

# Gold 6: Comparacion de ritmo por equipo

from pyspark.sql.functions import avg, count, round as spark_round

df_team = (df.groupBy("Team")
           .agg(
               spark_round(avg("LapTimeSeconds"), 3).alias("avg_lap_time"),
               count("*").alias("total_laps")
           ).orderBy("avg_lap_time"))

df_team.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_pace_by_team"
)

print("Tabla creada: gold_pace_by_team")
display(df_team)


# COMMAND ----------

# Gold 7: Resumen de estrategia por piloto (numero de stints)

from pyspark.sql.functions import countDistinct, max as spark_max

df_strategy_summary = (df.groupBy("Driver", "Team")
                       .agg(
                           countDistinct("Stint").alias("total_stints"),
                           spark_max("Stint").alias("max_stint")
                       ).orderBy("Driver"))

df_strategy_summary.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_strategy_summary"
)

print("Tabla creada: gold_strategy_summary")
display(df_strategy_summary)

# COMMAND ----------

# Gold 8: Ritmo solo en vueltas de bandera verde (mas limpio)

df_green = df.filter(col("IsGreenFlag") == True)

df_green_pace = (df_green.groupBy("Driver", "Team")
                 .agg(
                     spark_round(avg("LapTimeSeconds"), 3).alias("avg_green_lap_time"),
                     count("*").alias("green_laps")
                 ).orderBy("avg_green_lap_time"))

df_green_pace.write.mode("overwrite").saveAsTable(
    "devsquad_bt.f1_strategy_project.gold_green_flag_pace"
)

print("Tabla creada: gold_green_flag_pace")
display(df_green_pace)

# COMMAND ----------

# DBTITLE 1,Report chart: team race pace
# MAGIC %sql
# MAGIC SELECT Team, ROUND(AVG(LapTimeSeconds), 3) AS avg_lap_time, COUNT(*) AS laps
# MAGIC FROM devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023
# MAGIC GROUP BY Team
# MAGIC ORDER BY avg_lap_time

# COMMAND ----------

# DBTITLE 1,Report chart: tyre compound sensitivity
# MAGIC %sql
# MAGIC SELECT Compound,
# MAGIC        COUNT(*) AS total_laps,
# MAGIC        ROUND(AVG(LapTimeSeconds), 3) AS all_laps_avg,
# MAGIC        ROUND(AVG(CASE WHEN TyreLife > 1 THEN LapTimeSeconds END), 3) AS settled_laps_avg,
# MAGIC        COUNT(CASE WHEN TyreLife > 1 THEN 1 END) AS settled_laps
# MAGIC FROM devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023
# MAGIC WHERE Compound IN ('HARD', 'MEDIUM')
# MAGIC GROUP BY Compound
# MAGIC ORDER BY Compound

# COMMAND ----------

# DBTITLE 1,Report chart: tyre degradation
# MAGIC %sql
# MAGIC SELECT Compound, CAST(TyreLife AS INT) AS tyre_life,
# MAGIC        ROUND(AVG(LapTimeSeconds), 3) AS avg_lap_time,
# MAGIC        COUNT(*) AS laps
# MAGIC FROM devsquad_bt.f1_strategy_project.silver_laps_abu_dhabi_2023
# MAGIC WHERE Compound IN ('HARD', 'MEDIUM') AND TyreLife > 1
# MAGIC GROUP BY Compound, CAST(TyreLife AS INT)
# MAGIC ORDER BY Compound, tyre_life

# COMMAND ----------

# DBTITLE 1,Abu Dhabi 2023: F1 Race Strategy & Pace Report
# MAGIC %md
# MAGIC # Abu Dhabi 2023: F1 Race Strategy & Pace Report
# MAGIC
# MAGIC ## Executive summary
# MAGIC
# MAGIC - **Red Bull set the benchmark:** its 90.187-second average lap was 0.339 seconds faster than McLaren and 0.696 seconds faster than Ferrari. Verstappen also led the driver averages at 90.045 seconds and recorded the race's fastest lap at 86.993 seconds. :citation[notebook_cell.77dfba51-7903-4d23-b828-e8c51e12eb31] :citation[notebook_cell.99c89d64-7ed5-482b-9aad-ca9a52d7190f] :citation[notebook_cell.fca6c5be-312d-4987-9799-c5bd51114111]
# MAGIC - **Hard tyres were the strongest comparison group:** excluding first-on-tyre laps (`TyreLife = 1`) gives 90.033 seconds on Hard versus 91.122 on Medium—a 1.089-second average advantage. Soft has only one recorded lap (110.847 seconds), so it does not support a compound conclusion. :citation[notebook_cell.9b7a0d6d-a526-49aa-a834-0ad4853bc5a6] :citation[notebook_cell.b87df715-c7e1-420d-9187-2f43b4b51dcf]
# MAGIC - **Most strategies used three stints:** 17 of 20 drivers used three, while Bottas, Ocon and Tsunoda used two. :citation[notebook_cell.a5ed8e4d-fe55-4199-8744-d1194f4a70bb]
# MAGIC - **The evidence has limits:** all 1,157 valid laps have `TrackStatus = 1`, so the notebook's green-flag filter adds no further restriction. Team and driver averages include out-laps and low-sample tyre-life points; the report therefore separates descriptive pace from like-for-like tyre comparisons. :citation[notebook_cell.0d90c3ee-d385-4ce1-a5d2-28fd45a4a1bb]
# MAGIC
# MAGIC ## 1. Race pace
# MAGIC
# MAGIC Red Bull's team advantage was consistent across its drivers: Verstappen (90.045 seconds) and Perez (90.329) occupied the first two positions in the driver averages, with Leclerc next at 90.355. The fastest drivers' averages are tightly clustered, so a single fast lap should not be confused with consistent race pace.
# MAGIC
# MAGIC | Driver | Team | Average lap (s) | Fastest lap (s) |
# MAGIC | --- | --- | ---: | ---: |
# MAGIC | VER | Red Bull Racing | 90.045 | 86.993 |
# MAGIC | PER | Red Bull Racing | 90.329 | 87.493 |
# MAGIC | LEC | Ferrari | 90.355 | 88.199 |
# MAGIC | RUS | Mercedes | 90.396 | 88.187 |
# MAGIC | NOR | McLaren | 90.464 | 88.164 |
# MAGIC
# MAGIC Red Bull's team average was 0.339 seconds per lap quicker than the next-fastest team, McLaren. Over a 58-lap race distance, that is approximately 19.7 seconds of reference pace—not a predicted finishing-gap result, because safety cars, pit stops and track position are outside this dataset.
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/98402885-0c81-4733-ba15-d3ff1671f69b/visualization/bd58f009-ae07-4a13-b7f3-77a39d5be34c
# MAGIC :::
# MAGIC
# MAGIC ## 2. Tyre compounds and strategy
# MAGIC
# MAGIC The unadjusted compound averages are 90.766 seconds for Hard and 91.590 for Medium. After removing first-on-tyre laps, Hard improves to 90.033 and Medium to 91.122. This sensitivity check does not remove every pit-related or context effect, but it shows why the raw 0.824-second gap should not be treated as a controlled tyre test.
# MAGIC
# MAGIC | Compound | All laps | All-lap average (s) | Settled laps | Settled average (s) |
# MAGIC | --- | ---: | ---: | ---: | ---: |
# MAGIC | HARD | 850 | 90.766 | 818 | 90.033 |
# MAGIC | MEDIUM | 306 | 91.590 | 288 | 91.122 |
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/9b7a0d6d-a526-49aa-a834-0ad4853bc5a6/visualization/e8fbecaf-73d3-4407-8303-b0b8aac15a13
# MAGIC :::
# MAGIC
# MAGIC Among well-sampled Hard-tyre lives (2–15), average pace stays near 89.7–90.0 seconds, with no monotonic deterioration: the fastest grouped average is at tyre life 4 (89.754), while life 2 is slower at 91.666. From life 23 onward, samples fall to 17 or fewer per group and the averages become less reliable. Medium shows a softer early phase (life 2: 92.428) but varies around 90.7–91.5 for lives 3–13 before samples decline. These are observational patterns, not evidence that tyre age independently caused the changes.
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/d3959c8b-18fe-4519-994a-fedafb22c3dd/visualization/c977b47c-d167-4d28-a68b-700b114e9344
# MAGIC :::
# MAGIC
# MAGIC ## 3. What the report does—and does not—show
# MAGIC
# MAGIC - The 1,157 valid laps cover 20 drivers and 115–116 laps per team. Most drivers have 58 recorded laps; the green-flag tables do not provide a stricter measure because every supplied lap is marked `TrackStatus = 1`. :citation[notebook_cell.23ab939d-cc5e-4027-9686-45f44a130e99]
# MAGIC - Compound averages mix drivers, stints, fuel loads and race context. The settled-average view is a useful screening metric, not a causal tyre-performance estimate.
# MAGIC - The single Soft-tyre observation should be excluded from compound rankings.
# MAGIC - Pit stops and track position are not modelled, so the report characterizes recorded pace rather than predicting race outcomes.
# MAGIC
# MAGIC **Bottom line:** the data consistently identifies Red Bull and Verstappen as the pace benchmark. Hard compounds dominate the recorded strategy and produce the better-supported averages, but the Medium and Hard samples are not matched well enough for a definitive tyre-versus-tyre verdict.