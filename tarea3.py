from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when, isnan, regexp_replace
import sys
import time

def main(wait_time=0):
    spark = SparkSession.builder.appName('Tarea3_Analisis').getOrCreate()

    file_path = "hdfs://localhost:9000/Tarea3/morbilidad.csv"

    df = spark.read.format('csv') \
        .option('header', 'true') \
        .option('inferSchema', 'true') \
        .load(file_path)

    # Limpieza y conversión de columnas
    df = df.withColumn("Año", regexp_replace(col("Año"), ",", "").cast("int"))
    df = df.withColumn("Porcentaje (%)", regexp_replace(col("Porcentaje (%)"), "%", "").cast("float"))
    df = df.withColumn("Latitud (decimal)", regexp_replace(col("Latitud (decimal)"), ",", ".").cast("float"))
    df = df.withColumn("Longitud (decimal)", regexp_replace(col("Longitud (decimal)"), ",", ".").cast("float"))

    print("=== Esquema del DataFrame ===")
    df.printSchema()

    print("=== Resumen estadístico de 'Porcentaje (%)' ===")
    df.describe("Porcentaje (%)").show()

    print("=== Conteo de registros por Año ===")
    df.groupBy("Año").count().orderBy("Año").show()

    print("=== Diagnósticos con porcentaje mayor a 5% ===")
    df.filter(col("Porcentaje (%)") > 5.0) \
      .select("Año", "Diagnóstico", "Porcentaje (%)") \
      .orderBy(col("Porcentaje (%)").desc()) \
      .show(truncate=False)

    print("=== Top 10 diagnósticos promedio por porcentaje ===")
    df.groupBy("Diagnóstico") \
      .agg(avg("Porcentaje (%)").alias("Porcentaje Promedio")) \
      .orderBy(col("Porcentaje Promedio").desc()) \
      .show(10, truncate=False)

    print("=== Conteo de registros por Tipo de diagnostico ===")
    df.groupBy("Tipo de diagnostico") \
      .count() \
      .orderBy(col("count").desc()) \
      .show(truncate=False)

    print("=== Cantidad de valores nulos por columna ===")
    df.select([count(when(col(c).isNull() | isnan(col(c)), c)).alias(c) for c in df.columns]) \
      .show()

    print("=== Conteo de registros por Fuente ===")
    df.groupBy("Fuente").count().orderBy(col("count").desc()).show(truncate=False)

    print("=== Promedio de porcentaje por año ===")
    df.groupBy("Año").agg(avg("Porcentaje (%)").alias("Porcentaje Promedio")).orderBy("Año").show()

    if wait_time > 0:
        print(f"Manteniendo Spark activo por {wait_time} segundos para revisión...")
        time.sleep(wait_time)

    spark.stop()

if __name__ == "__main__":
    wait = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    main(wait)

