FROM nedbank-de-challenge/base:1.0

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PYSPARK_PYTHON=python3
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV SPARK_LOCAL_HOSTNAME=127.0.0.1
ENV SPARK_LOCAL_IP=127.0.0.1
ENV SPARK_SUBMIT_OPTS="-Djava.net.preferIPv4Stack=true -Djava.rmi.server.hostname=127.0.0.1"

COPY jars/delta-spark_2.12-3.1.0.jar /usr/local/lib/python3.11/site-packages/pyspark/jars/
COPY jars/delta-storage-3.1.0.jar    /usr/local/lib/python3.11/site-packages/pyspark/jars/

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline/ pipeline/
COPY config/ config/

CMD ["python", "pipeline/run_all.py"]