import pandas as pd
import boto3
import awswrangler as wr
from botocore.exceptions import ClientError

s3 = boto3.client("s3")
def get_partition(bucket,key):
    response = s3.head_object(Bucket=bucket,Key=key)
    timestamp = response["LastModified"]
    return {
        "year": f"{timestamp.year}",
        "month": f"{timestamp.month:02d}",
        "day": f"{timestamp.day:02d}",
        "hour": f"{timestamp.hour:02d}",
        "minute": f"{timestamp.minute:02d}"
    }
def lambda_handler(event,context):
    #Extraction
    bucket = event["bucket"]
    key = event["key"]
    partitions = get_partition(bucket=bucket,key=key)
    partition = f"year={partitions['year']}/month={partitions['month']}/day={partitions['day']}/hour={partitions['hour']}/minute={partitions['minute']}/"
    orders = wr.s3.read_csv(path=f"s3://{bucket}/{key}")

    #cleaning
    #standardize
    str_columns = [
        "order_id","customer_id","restaurant_id","order_date","payment_method","payment_status","order_status"
    ]
    for column in str_columns:
        orders[column] = orders[column].astype("string")
        orders[column] = orders[column].str.strip()
    orders["payment_status"] = orders["payment_status"].str.upper()
    orders["order_status"] = orders["order_status"].str.title()
    orders.replace(
        {
            "nan": pd.NA,
            "NaN": pd.NA,
            "None": pd.NA,
            "none": pd.NA,
            "Nil": pd.NA,
            "NIL": pd.NA,
            "nil": pd.NA,
            "N/A": pd.NA,
            "NA": pd.NA,
            "NONE": pd.NA,
            "UNKNOWN": pd.NA,
            "": pd.NA
        },inplace=True
    )
    #data type handling
    orders["order_date"] = pd.to_datetime(orders["order_date"],errors="coerce",format="mixed",dayfirst=True)
    orders["delivery_fee"] = pd.to_numeric(orders["delivery_fee"],errors="coerce")
    orders["delivery_duration_mins"] = orders["delivery_duration_mins"].astype("string")
    orders["delivery_duration_mins"] = orders["delivery_duration_mins"].str.strip()
    orders["delivery_duration_mins"] = pd.to_numeric(orders["delivery_duration_mins"],errors="coerce")
    #finds duplicates
    duplicate_mask = orders[((orders["order_id"].notna()) & (orders["order_id"].duplicated(keep="first")))].index
    #validation
    invalid_rows = (
        (orders["order_id"].isna())
        | (orders["customer_id"].isna())
        | (orders["restaurant_id"].isna())
        | (orders["order_date"].isna())
        | ((orders["order_amount"].isna()) | (orders["order_amount"] <= 0))
        | ((orders["delivery_fee"].isna()) | (orders["delivery_fee"] <= 0))
        | (orders["payment_method"].isna())
        | (orders["payment_status"].isna())
        | (~(orders["payment_status"].isin(["PAID","PENDING","REFUNDED"])))
        | (orders["order_status"].isna())
        | (~(orders["order_status"].isin(["Delivered","Cancelled","Preparing","Out For Delivery"])))
        | ((orders["order_status"] == "Delivered") & ((orders["delivery_duration_mins"].isna()) | (orders["delivery_duration_mins"]==0)))
        | (orders["delivery_duration_mins"] < 0)
        | ((orders["order_id"].notna()) & (orders.duplicated(subset=["order_id"])))
    )
    valid_orders = orders[~(invalid_rows)].copy()
    invalid_orders = orders[invalid_rows].copy()
    valid_orders["delivery_duration_mins"] = valid_orders["delivery_duration_mins"].fillna(0)
    #adds reason
    for row,record in invalid_orders.iterrows():
        reasons = []
        for column in str_columns:
            if pd.isna(record[column]):
                reasons.append(f"MISSING_{column.upper()}")
        if pd.isna(record["order_amount"]):
            reasons.append("MISSING_ORDER_AMOUNT")
        elif record["order_amount"] <= 0:
            reasons.append("INVALID_ORDER_AMOUNT")
        if pd.isna(record["delivery_fee"]):
            reasons.append("MISSING_DELIVERY_FEE")
        elif record["delivery_fee"] <= 0:
            reasons.append("INVALID_DELIVERY_FEE")
        if row in duplicate_mask:
            reasons.append("DUPLICATE_ORDER")
        if (pd.notna(record['payment_status'])) and (record["payment_status"] not in ["PAID","PENDING","REFUNDED"]):
            reasons.append("INVALID_PAYMENT_STATUS")
        if (pd.notna(record["order_status"])) and (record["order_status"] not in ["Delivered","Cancelled","Preparing","Out For Delivery"]):
            reasons.append("INVALID_ORDER_STATUS")
        if pd.notna(record["order_status"]) and record["order_status"] == "Delivered":
            if pd.isna(record["delivery_duration_mins"]):
                reasons.append("MISSING_DELIVERY_DURATION_MINS")
            elif record["delivery_duration_mins"] <= 0:
                reasons.append("INVALID_DELIVERY_DURATION_MINS")
        elif (
            pd.notna(record["delivery_duration_mins"])
            and record["delivery_duration_mins"] < 0
        ):
            reasons.append("INVALID_DELIVERY_DURATION_MINS")
        reason = ";".join(reasons)
        invalid_orders.loc[row,["reason"]] = reason
    #transformation
    if not valid_orders.empty:
        valid_orders["order_total"] = valid_orders['order_amount'] + valid_orders["delivery_fee"]
    #loading
    if not valid_orders.empty:
        wr.s3.to_csv(
            df=valid_orders,
            path=f"s3://{bucket}/processed/orders/{partition}",
            dataset=True,
            mode="overwrite",
            index=False
        )
    if not invalid_orders.empty:
        wr.s3.to_csv(
            df=invalid_orders,
            path=f"s3://{bucket}/rejected/orders/{partition}",
            dataset=True,
            mode="overwrite",
            index=False
        )
    #adds partition
    if not valid_orders.empty:
        try:
            wr.catalog.add_csv_partitions(
                database="ecommerce_db",
                table="orders",
                partitions_values={
                    f"s3://{bucket}/processed/orders/{partition}": [partitions["year"],partitions["month"],partitions["day"],partitions["hour"],partitions["minute"]]
                },
                serde_parameters={
                    "skip.header.line.count": "1"
                }
            )
        except ClientError as e:
            if e.response["Error"]["Code"] != "AlreadyExistsException":
                raise
        queries = {
            "total_orders": """
                SELECT COUNT(*) AS total_orders
                FROM orders
            """,
            "orders_by_status": """
                SELECT order_status,COUNT(*) AS total_orders
                FROM orders
                GROUP BY order_status
        """,
        "restaurant_performance": """
            WITH restaurant_with_orders AS (
                SELECT restaurant_id,COUNT(*) AS total_orders
                FROM orders
                GROUP BY restaurant_id
            ),ranked_restaurants AS (
                SELECT restaurant_id,total_orders,RANK() OVER(ORDER BY total_orders DESC) AS rnk
                FROM restaurant_with_orders
            )
            SELECT restaurant_id,total_orders
            FROM ranked_restaurants
            WHERE rnk = 1
        """,
        "Average_order_value": """
            SELECT AVG(order_total) AS average_order_amount
            FROM orders
        """,
        "payment_method_analysis": """
            WITH orders_by_payment_methods AS (
                SELECT payment_method,COUNT(*) AS total_orders
                FROM orders
                GROUP BY payment_method
            ),ranked_orders AS (
                SELECT *,RANK() OVER(ORDER BY total_orders DESC) AS rnk
                FROM orders_by_payment_methods
            )
            SELECT payment_method,total_orders
            FROM ranked_orders
            WHERE rnk = 1
        """,
        "successful_delivery_percentage": """
            WITH total_and_successful_orders AS (
                SELECT COUNT(*) AS total_orders,SUM(
                    CASE
                        WHEN order_status = 'Delivered' THEN 1
                        ELSE 0
                    END
                ) AS successful_orders
                FROM orders
            )
            SELECT ((CAST(successful_orders AS DOUBLE)/NULLIF(total_orders,0)) * 100) AS successful_delivery_percentage
            FROM total_and_successful_orders
        """,
        "delivery_efficiency": """
            WITH restaurants_with_average_duration AS (
                SELECT restaurant_id,AVG(delivery_duration_mins) AS average_delivery_duration
                FROM orders
                WHERE order_status = 'Delivered'
                GROUP BY restaurant_id
            ),ranked_orders AS (
                SELECT *,RANK() OVER(ORDER BY average_delivery_duration DESC) AS rnk
                FROM restaurants_with_average_duration 
            )
            SELECT restaurant_id,average_delivery_duration
            FROM ranked_orders
            WHERE rnk = 1
        """,
        "revenue_by_restaurant": """
            SELECT restaurant_id,SUM(order_amount) AS total_revenue
            FROM orders
            WHERE payment_status = 'PAID'
            GROUP BY restaurant_id
        """,
        "payment_status_analysis": """
            SELECT payment_status,SUM(order_total) AS total_amount
            FROM orders
            GROUP BY payment_status
        """,
        "delivery_fee_analysis": """
            SELECT restaurant_id,AVG(delivery_fee) AS average_delivery_fee
            FROM orders
            GROUP BY restaurant_id
        """
    }
    for name,query in queries.items():
        try:
            df = wr.athena.read_sql_query(
                sql=query,
                database="ecommerce_db",
                s3_output=f"s3://{bucket}/query_results/",
                ctas_approach=False,
                keep_files=False
            )
        except Exception as e:
            print(f"Query failed: {e}")
            raise
        else:
            wr.s3.to_csv(
                df=df,
                path=f"s3://{bucket}/curated/orders_reports/{partition}{name}.csv",
                dataset=False,
                index=False
            )
        
    return {
        "statusCode": 200,
        "body": "Data processed successfully"
    }