# E8. Formatos de datos con Spark

## C1. Spark e o CSV

### 1. Le o CSV con `inferSchema=True` e mide o tempo. Mostra o esquema con `printSchema()`.

### 2. Leo de novo cun esquema explícito (StructType, como nos apuntes), con noite de tipo DateType e os números IntegerType.

### 3. Mostra o número de particións (df.rdd.getNumPartitions()) e o número de reservas.

### Os dous tempos de lectura e por que son distintos. Cantas particións hai e por que ese número?


## C2. Transformacións e accións

### 1. Calcula por camiño o número de reservas, os ingresos (suma do prezo) e o prezo medio, ordenado de máis a menos reservas. Escríbeo con DataFrames.

### 2. Fai o mesmo con Spark SQL (createOrReplaceTempView e spark.sql).

### 3. Mide o tempo de: (a) a liña que define o groupBy, sen show(); (b) o show().

### A táboa resultante. Por que a liña do groupBy tarda case 0 segundos? Que diferenza hai entre unha transformación e unha acción?


## C3. CSV, JSON e Parquet

### 1. Garda o DataFrame en JSON (e8/json) e en Parquet (e8/parquet).

### 2. Mira canto ocupa cada un:
hdfs dfs -du -s -h e8/csv e8/json e8/parquet
hdfs dfs -ls e8/parquet

### 3. Le cada formato e mide o tempo destas dúas consultas en cada un:
– o agregado por camiño do C2;
– contar as reservas con prezo 0 usando só dúas columnas: df.select("camino",
"prezo").where(F.col("prezo") == 0).count().

### Preguntas
### 1. Unha táboa co tamaño e os tempos de cada formato.

#### 2. Por que JSON ocupa tanto? Por que Parquet ocupa tan pouco?

#### 3. En que consulta gaña máis Parquet? Por que?

#### 4. Que formato usarías para enviar os datos a outra empresa? E para analizalos cada noite?


## C4. Partición por ano

### 1. Garda o Parquet particionado por ano: withColumn("ano", F.year("noite")) e partitionBy("ano"), en e8/parquet_ano.

### 2. Lista o directorio e conta as reservas de 2024 lendo e8/parquet_ano. Mira o plan con explain().

### Que directorios aparecen? Que pon o plan sobre os filtros de partición (PartitionFilters)?


## C5. Preguntas

### 1. Que fai o driver e que fan os executores? Onde se executan neste exercicio?

### 2. Por que Spark adoita ser máis rápido ca MapReduce para un cálculo de varios pasos?


## Ao rematar
Garda o notebook coas saídas e descárgao (File → Download as → Notebook) para entregalo. Despois executa a última cela, que pecha a sesión e libera os recursos de YARN, e borra os datos:
hdfs dfs -rm -r -skipTrash e8