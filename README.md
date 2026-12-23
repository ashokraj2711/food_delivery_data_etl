# Event-Driven Food Delivery Data Processing Pipeline

## Project Overview

This project implements an event-driven data processing pipeline using AWS Lambda and other AWS services to process food delivery order data.

The pipeline automatically starts when a new CSV file is uploaded to an Amazon S3 raw data folder. Amazon EventBridge detects the upload event and invokes an AWS Lambda function.

The Lambda function performs data cleaning, validation, transformation, and loading. Valid and rejected records are stored separately in Amazon S3. Amazon Athena is used to perform business analytics and generate reports.

The project also includes failure monitoring and email notifications using AWS Lambda Destinations and Amazon SNS.

## Architecture

### Data Processing Flow

**Amazon S3 (Raw Orders) → Amazon EventBridge → AWS Lambda → Amazon S3 (Processed / Rejected) → Amazon Athena → Curated Reports**

### Failure Notification Flow

**AWS Lambda Failure → Lambda Failure Destination → Amazon SNS → Email Notification**

## AWS Services and Technologies

| Service / Technology | Purpose |
|---|---|
| Amazon S3 | Stores raw, processed, rejected, and curated data |
| Amazon EventBridge | Detects new S3 object creation events |
| AWS Lambda | Performs the complete ETL process |
| Amazon Athena | Executes analytical SQL queries |
| AWS Glue Data Catalog | Maintains the Athena table metadata |
| Amazon SNS | Sends failure notifications through email |
| Boto3 | Interacts with AWS services programmatically |
| AWS Wrangler | Simplifies S3 and Athena operations |
| Python | Implements ETL logic |
| Pandas | Performs data cleaning, validation, and transformation |
| SQL | Performs business analytics |

## Dataset Description

The pipeline processes food delivery order records with the following columns:

- `order_id`
- `customer_id`
- `restaurant_id`
- `order_date`
- `order_amount`
- `delivery_fee`
- `payment_method`
- `payment_status`
- `order_status`
- `delivery_duration_mins`

The sample dataset contains intentional data quality issues to test the validation process.

## ETL Process

### 1. Extraction

- Reads the uploaded CSV file from the Amazon S3 raw folder.
- Retrieves the source object's LastModified timestamp.
- Extracts year, month, day, hour, and minute for partitioning.

### 2. Data Cleaning

- Standardizes string values by removing unnecessary whitespace.
- Converts payment status and order status into consistent formats.
- Replaces common null-like string values with missing values.
- Converts date and numeric columns into appropriate data types.

### 3. Data Validation

The pipeline validates:

- Missing order, customer, and restaurant identifiers.
- Invalid or missing order dates.
- Missing or non-positive order amounts.
- Missing or non-positive delivery fees.
- Invalid payment statuses.
- Invalid order statuses.
- Missing or invalid delivery durations for delivered orders.
- Negative delivery durations.
- Duplicate order IDs.

### 4. Data Separation

Records are separated into two categories:

- **Valid records:** Stored in the processed S3 folder.
- **Invalid records:** Stored in the rejected S3 folder with rejection reasons.

### 5. Transformation

- Calculates the total order amount using order amount and delivery fee.
- Replaces missing delivery duration with zero for non-delivered orders, where duration is not applicable.
- Organizes processed data using time-based partitions.

### 6. Data Loading and Analytics

- Writes processed and rejected datasets to Amazon S3.
- Registers new processed partitions in the AWS Glue Data Catalog.
- Executes analytical SQL queries using Amazon Athena.
- Saves the generated reports in the curated S3 folder.

## Business Analytics

The pipeline generates ten analytical reports:

1. Total number of orders.
2. Number of orders by status.
3. Restaurant with the highest number of orders.
4. Average order value.
5. Most-used payment method.
6. Successful delivery percentage.
7. Restaurant with the highest average delivery duration.
8. Revenue by restaurant.
9. Total order amount by payment status.
10. Average delivery fee by restaurant.

**Business metric definitions:**

- Average order value includes order amount and delivery fee.
- Restaurant revenue is calculated from paid food order amounts, excluding delivery fees.
- Successful delivery percentage is calculated using delivered orders divided by total valid orders.
- Average delivery duration considers delivered orders only.

## Monitoring and Error Handling

- Amazon EventBridge automatically triggers Lambda when a new raw CSV file is uploaded.
- Lambda failures are routed through a configured failure destination.
- Amazon SNS sends email notifications when the Lambda invocation fails.
- Errors during Athena query execution are raised so that Lambda failures can be detected.

## Repository Structure

```text
event-driven-food-delivery-data-pipeline/
│
├── README.md
├── data/
│   └── food_delivery_orders.csv
├── lambda/
│   └── food_delivery_etl.py
├── sql/
│   └── analytics_queries.py
├── architecture/
│   ├── data_processing_flow.png
│   └── failure_notification_flow.png
└── screenshots/
```

## Project Objectives

- Build an event-driven ETL pipeline using AWS Lambda.
- Automate data processing through Amazon EventBridge.
- Implement data quality checks and rejection handling.
- Store partitioned datasets in Amazon S3.
- Perform business analytics using Amazon Athena.
- Implement failure monitoring and email notifications using Amazon SNS.

## Conclusion

This project demonstrates an end-to-end serverless data engineering workflow using AWS services and Python.

It covers event-driven processing, data quality management, transformation, partitioned storage, analytical reporting, and failure notifications.
