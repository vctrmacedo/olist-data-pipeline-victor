# Imagem dos jobs PySpark. Versões fixadas e casadas entre si:
#   Spark 3.5.10 (Java 17, Scala 2.12) traz o Hadoop 3.3.4, então o hadoop-aws tem de ser o 3.3.4,
#   e este espera o SDK da AWS 1.12.262 (o bundle que o próprio Hadoop 3.3.4 usa).
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

COPY baixar_jar.py /tmp/baixar_jar.py
RUN python3 /tmp/baixar_jar.py /opt/spark/jars \
        org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
        com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
        org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    && rm /tmp/baixar_jar.py

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# Permite `import pyspark` fora do spark-submit (testes com pytest dentro desta imagem).
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /opt/app
COPY config.py bronze.py silver.py gold.py qualidade.py /opt/app/

USER 185
