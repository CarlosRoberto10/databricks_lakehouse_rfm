# Databricks notebook source
# MAGIC %md
# MAGIC ### Camada Bronze

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, col, to_timestamp, round, count, sum, max, datediff, countDistinct

# COMMAND ----------

# Ler o dataset
origin_table = 'lakehouse.bronze.online_retail_ii'
df_raw = spark.read.table(origin_table)

# COMMAND ----------

# Corrigir nome de coluna
df_raw_corrigido = df_raw.withColumnRenamed("Customer ID", "Customer_ID")


# COMMAND ----------

# Adicionar metadados - Data de processamento e de onde veio
df_bronze = df_raw_corrigido.withColumn("ingestion_date", current_timestamp()).withColumn("source", lit(origin_table))
display(df_bronze)

# COMMAND ----------

# Salvar a tabela
df_bronze.write.format("delta").mode("overwrite").saveAsTable("bronze_vendas")
print("Tabela Bronze salva com sucesso!")

# COMMAND ----------

display(spark.sql("SELECT * FROM bronze_vendas LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC Camada Silver

# COMMAND ----------

# Ler a tabela bronze_vendas
df_bronze = spark.read.table('bronze_vendas')

# COMMAND ----------

df_silver = df_bronze \
    .filter(col("Customer_ID").isNotNull()) \
    .filter(col("Quantity") > 0) \
    .filter(col("Price") > 0) \
    .withColumn("InvoiceDate", to_timestamp(col("InvoiceDate") , "M/d/yyyy H:mm")) \
    .withColumn("TotalAmount", round(col("Quantity") * col("Price"),2)) \
    .dropDuplicates()

# COMMAND ----------

# Check de Qualidade

print(f"Linhas na Bronze: {df_bronze.count()}")
print(f"Linhas na Silver (Limpas): {df_silver.count()}")

# COMMAND ----------

# Salvar a tabela

df_silver.write.format("delta").mode("overwrite").saveAsTable("lakehouse.silver.silver_vendas")
print("Tabela Silver salva com sucesso!")

# COMMAND ----------

# Visualizar
display(spark.sql("SELECT * FROM silver_vendas LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC Camada Gold

# COMMAND ----------

# Ler a camada silver
df_silver = spark.read.table("silver_vendas")

# COMMAND ----------

# Definir Data de Referência (Simulando o "Hoje" da época dos dados)
# Pegamos a data máxima do dataset para usar como base de cálculo da Recência
max_date = df_silver.select(max(col("InvoiceDate"))).collect()[0][0]
print(f"Tabela de referência para o cálculo de RFM: {max_date}")

# COMMAND ----------

# Agregação por Cliente
df_gold = df_silver.groupBy("Customer_ID").agg(
    max("InvoiceDate").alias("Last_Transaction_Date"),  # Data da última compra
    countDistinct("Invoice").alias("Frequency"),  # Quantas compras únicas (F)
    round(sum("TotalAmount"),2).alias("Monetary") # Valor total gasto pelo cliente (M) 
)

# COMMAND ----------

# Calcular a Recência (R)
# Diferença em dias entre a Data de Referência e a Última Compra do cliente

df_gold = df_gold.withColumn("Recency", datediff(lit(max_date), col("Last_Transaction_Date")))

# COMMAND ----------

# Salvar tabela
df_gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("lakehouse.gold.gold_rfm")
print("Tabela gold salva com sucesso!")

# COMMAND ----------

# Visualizar
display(spark.sql("SELECT * FROM gold_rfm LIMIT 10"))