FROM python:3.9

WORKDIR /app

COPY . .

RUN pip install confluent-kafka

CMD ["python", "app.py"]