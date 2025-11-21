# 🏗️ Databricks Lakehouse: Pipeline de Engenharia de Dados (RFM)

### 1. Visão Geral
Este projeto implementa uma arquitetura **Lakehouse** completa no Databricks, utilizando a metodologia **Medallion (Bronze, Silver, Gold)**. O objetivo foi ingerir dados brutos de e-commerce, tratá-los e criar uma camada de inteligência de negócio para segmentação de clientes via análise **RFM (Recência, Frequência, Monetário)**.

### 2. Tecnologias & Arquitetura
* **Plataforma:** Databricks Community Edition
* **Processamento:** Apache Spark (PySpark)
* **Storage:** Delta Lake 
* **Linguagem:** Python & SQL

### 3. O Pipeline (Arquitetura Medalhão)

O projeto segue estritamente a separação de responsabilidades em camadas:

#### 🧱 Camada Bronze (Raw)
* **Objetivo:** Ingestão fiel dos dados de origem com metadados de auditoria.
* **Técnicas:** Leitura via `spark.read.table`, saneamento de nomes de colunas (remoção de espaços para compatibilidade Delta) e adição de `ingestion_timestamp`.

#### 🥈 Camada Silver (Cleaned)
* **Objetivo:** Limpeza, tipagem e deduplicação.
* **Técnicas:** * Tratamento de Schema (`cast` de tipos).
    * Regras de Qualidade: Remoção de `Customer_ID` nulos e quantidades negativas.
    * Padronização de datas (`Timestamp`).
    * Armazenamento em formato **Delta** para garantir ACID transactions.

#### 🥇 Camada Gold (Business)
* **Objetivo:** Agregação para consumo analítico (BI).
* **Lógica de Negócio (RFM):**
    * **Recência:** Cálculo dias desde a última compra (utilizando Data de Referência dinâmica).
    * **Frequência:** Contagem distinta de pedidos (`countDistinct`).
    * **Monetário:** Soma total gasta pelo cliente.
    
### 4. Evidências e Resultados

**Resultado da Camada Gold (Consulta SQL):**
Os dados finais permitem identificar rapidamente os clientes VIPs:
![alt text](image.png)

**Estrutura do Data Lake:**
Tabelas persistidas no Catálogo do Databricks:
![alt text](image-1.png)

---
*Projeto desenvolvido para fins de estudo em Engenharia de Dados.*