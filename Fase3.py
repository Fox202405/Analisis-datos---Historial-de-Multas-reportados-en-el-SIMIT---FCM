# Importamos librerias necesarias
from pyspark.sql import SparkSession, functions as F

# Inicializa la sesión de Spark
spark = SparkSession.builder.appName('Fase3').getOrCreate()

# Define la ruta del archivo .csv en HDFS
file_path = 'hdfs://localhost:9000/Fase3/72nf-y4v3.csv'

#Lee el archivo .csv
df = spark.read.format('csv').option('header','true').option('inferSchema', 'true').load(file_path)

#imprimimos el esquema
print("\n=== ESQUEMA ===")
df.printSchema()

# Muestra las primeras filas del DataFrame
print("\n=== DATOS ===")
df.show()

# Estadisticas básicas
print("\n=== ESTADÍSTICAS ===")
df.summary().show()


# LIMPIEZA DE DATOS
df_clean = df.dropna().dropDuplicates()
print("\n=== DATOS LIMPIOS ===")
df_clean.show()

# TRANSFORMACIÓN DE DATOS
# Convertir fecha (formato irregular)
df_trans = df_clean.withColumn(
    "FECHA_MULTA",
    F.to_date("FECHA_MULTA", "d/M/yyyy")
)

# Clasificar valor de la multa
df_trans = df_trans.withColumn(
    "CATEGORIA_VALOR",
    F.when(F.col("VALOR_MULTA") > 500000, "ALTO")
     .otherwise("BAJO")
)
# Normalizar columna de pago
df_trans = df_trans.withColumn(
    "PAGADO_SI_NO",
    F.upper(F.col("PAGADO_SI_NO"))
)

print("\n=== DATOS TRANSFORMADOS ===")
df_trans.show()


# CONSULTAS PRINCIPALES

print("\nMultas mayores a 500000\n")
multas_altas = df_trans.filter(F.col("VALOR_MULTA") > 500000)
multas_altas.show()

print("\nMultas ordenadas de mayor a menor\n")
df_trans.orderBy(F.col("VALOR_MULTA").desc()).show()


# EDA (ANÁLISIS EXPLORATORIO)
print("\n=== PROMEDIO DE MULTAS ===")
df_trans.select(F.avg("VALOR_MULTA").alias("PROMEDIO")).show()

print("\n=== MÁXIMO Y MÍNIMO ===")
df_trans.select(
    F.max("VALOR_MULTA").alias("MAXIMO"),
    F.min("VALOR_MULTA").alias("MINIMO")
).show()

print("\n=== CONTEO PAGADAS VS NO PAGADAS ===")
conteo_pago = df_trans.groupBy("PAGADO_SI_NO").count()
conteo_pago.show()

print("\n=== MULTAS POR CIUDAD ===")
df_trans.groupBy("CIUDAD").count().show()


# Finalizacion Spark
spark.stop()
