FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir aiokafka==0.12.0 numpy pandas
COPY common ./common
COPY services ./services
COPY tools ./tools
COPY topology ./topology
COPY hhflex ./hhflex
COPY data/make_synthetic.py ./data/make_synthetic.py
ENV PYTHONUNBUFFERED=1 KAFKA_BOOTSTRAP=kafka-1:9092
