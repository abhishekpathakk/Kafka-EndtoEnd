📈 Stock Market Kafka Real Time Data Engineering Project

## Introduction

In this project, I am executing an end-to-end data engineering project on real-time stock market data using Kafka.

We are going to use different technologies such as Python, Microsoft Azure, AWS, Apache Kafka, AWS Athena, Glue, S3 Bucket, Azure Data Lake Storage, Azure Synapse Analytics, and SQL.

## Producer configuration

The Kafka/S3 producer is implemented in `producer.py`. Configure it with environment variables instead of hard-coded credentials or deployment values.

Required variables:

```dotenv
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=quickstart-events
INPUT_CSV_PATH=/path/to/indexProcessed.csv
S3_BUCKET_NAME=your-s3-bucket-name
```

Optional variable:

```dotenv
AWS_REGION=us-east-1
```

AWS access keys are not stored in the code. The producer calls `boto3.client("s3")` and lets boto3 use the default AWS credential provider chain, such as environment variables, an AWS shared credentials file, or an IAM role.

To run the producer:

```bash
python producer.py
```
