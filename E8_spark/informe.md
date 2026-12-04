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
Táboa resultante: (Copia e pega aquí a táboa dos 6 camiños que imprimiu show()).

Por que o groupBy tarda case 0 segundos? Porque en Spark as operacións de preparación de datos son preguiceiras (lazy evaluation). Ao escribir groupBy(...), Spark non le os datos de HDFS nin calcula nada; simplemente anota o paso no plan lóxico de execución (o grafo DAG) para saber que terá que facer despois.

Diferenza entre transformación e acción:

Transformación (ex. select, where, groupBy, orderBy): toma un DataFrame e define un novo DataFrame derivado sen executar ningún cálculo real no clúster (tarda ~0 s).

Acción (ex. show(), count(), collect(), write): obriga a Spark a materializar o resultado; nese momento optimiza todo o plan acumulado, reparte as tarefas entre os executores de YARN, le os datos de HDFS e devolve ou garda o resultado.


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
2. Por que JSON ocupa tanto? Por que Parquet ocupa tan pouco?

JSON é un formato de texto orientado a filas que repite o nome de todas as claves ("reserva_id":, "noite":, "albergue_id":...) en cada un dos 7,6 millóns de rexistros, ademais de engadir chaves, comiñas e dous puntos, multiplicando o tamaño respecto ao CSV.

Parquet é un formato binario orientado a columnas. Ao gardar todos os valores dunha mesma columna xuntos (por exemplo, todos os camino seguidos ou todos os prezo seguidos), hai moita repetición de valores seguidos, o que permite aplicar algoritmos de compresión (como Snappy, RLE ou dicionarios) de forma moito máis eficiente, ademais de gardar os números en binario en lugar de texto.

#### 3. En que consulta gaña máis Parquet? Por que?
3. En que consulta gaña máis Parquet? Por que?

Gaña proporcionalmente moito máis na segunda consulta (só 2 columnas: camino e prezo).

Porque ao ser columnar, Parquet fai column pruning (poda de columnas): Spark le de disco unicamente os bloques correspondentes ás columnas camino e prezo, ignorando por completo as outras 4 columnas. En cambio, CSV e JSON teñen que ler do disco todas as liñas enteiras (as 6 columnas) e parsealas para poder extraer só esas dúas. Adicionalmente, Parquet usa predicate pushdown (empurra o filtro prezo == 0 aos metadatos dos bloques para descartar datos aínda máis rápido).

#### 4. Que formato usarías para enviar os datos a outra empresa? E para analizalos cada noite?
4. Que formato usarías para enviar os datos a outra empresa? E para analizalos cada noite?

Para enviar a outra empresa: CSV (ou JSON se ten estrutura aniñada), porque son formatos de texto estándar, lexibles por humanos e compatibles con calquera ferramenta, folla de cálculo ou linguaxe de programación sen precisar librarías especiais de Big Data.

Para analizalos cada noite en Spark: Parquet, porque ocupa unha fracción do espazo en HDFS e reduce drasticamente os tempos de lectura e procesamento nas consultas analíticas ao ler só as columnas necesarias.


## C4. Partición por ano

### 1. Garda o Parquet particionado por ano: withColumn("ano", F.year("noite")) e partitionBy("ano"), en e8/parquet_ano.

### 2. Lista o directorio e conta as reservas de 2024 lendo e8/parquet_ano. Mira o plan con explain().

### Que directorios aparecen? Que pon o plan sobre os filtros de partición (PartitionFilters)?
Que directorios aparecen? Aparecen subdirectorios co formato clave=valor para cada ano presente nos datos (desde ano=2020 ata ano=2026 ou ano=2027), ademais do ficheiro _SUCCESS. Dentro de cada cartafol ano=XXXX están unicamente os ficheiros Parquet correspondentes ás reservas dese ano, sen repetir a columna ano dentro dos ficheiros.

Que pon o plan sobre os filtros de partición (PartitionFilters)? No plan físico (FileScan parquet) aparece unha liña similar a PartitionFilters: [isnotnull(ano#...), (ano#... = 2024)]. Isto indica que Spark aplica poda de particións (partition pruning): grazas á estrutura de directorios, Spark descarta directamente todos os demais anos e le de HDFS unicamente os ficheiros contidos dentro do subdirectorio ano=2024, aforrando moita entrada/saída de disco.


## C5. Preguntas

### 1. Que fai o driver e que fan os executores? Onde se executan neste exercicio?
Driver: É o proceso principal que coordina a aplicación Spark. Executa o código Python do notebook, mantén a SparkSession, traduce as transformacións nun plan lóxico/físico (grafo DAG), divide o traballo en tarefas (tasks) e repárteas entre os executores recollendo os resultados finais. Neste exercicio (en modo yarn client por defecto de Jupyter) execútase no nodo onde corre o servidor de Jupyter (nodo edge / gateway do clúster).

Executores (executors): Son os procesos traballadores que executan realmente as tarefas en paralelo sobre cada partición dos datos (len de HDFS, filtran, agregan) e almacenan datos na súa memoria RAM se se fai caché. Execútanse dentro de contedores YARN repartidos polos nodos traballadores (worker nodes) do clúster Hadoop.

### 2. Por que Spark adoita ser máis rápido ca MapReduce para un cálculo de varios pasos?
En MapReduce, cada paso (un traballo Map + Reduce) ten que escribir obrigatoriamente os seus resultados intermedios en disco (HDFS) e o seguinte paso ten que volver lelos desde disco, serializalos e iniciar novos contedores, o que xera moita latencia de entrada/saída (I/O).

En Spark, o motor DAG encadea todas as transformacións nun único fluxo optimizado e mantén os datos intermedios en memoria RAM entre etapas (stages), evitando lecturas e escrituras innecesarias en disco.

## Ao rematar
Garda o notebook coas saídas e descárgao (File → Download as → Notebook) para entregalo. Despois executa a última cela, que pecha a sesión e libera os recursos de YARN, e borra os datos:
hdfs dfs -rm -r -skipTrash e8