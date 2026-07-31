import requests
import pandas as pd
from pyspark.sql import SparkSession


def extract_transactions(spark, base_url, page_size ):

    url = base_url+"/purchases"

    print("page size is", page_size)

    print("printing the url inside the api_extract code!!",url)

    response = requests.get(url)

    purchase_data = response.json()
    print("within the api extract code!!")

    pdf = pd.DataFrame(purchase_data)

    purchase_df = spark.createDataFrame(pdf)

    print("1. within the api extract code!!")
    purchase_df.show()

    print("2. within the api extract code!!")
    return purchase_df