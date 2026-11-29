
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BankingCustomer360")
    .master("local[*]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

print("Spark Version:", spark.version)

data = [
    ("C000001", "SAVINGS", 15000.50),
    ("C000002", "CURRENT", 25000.75),
    ("C000003", "SAVINGS", 35000.00)
]

columns = [
    "customer_id",
    "account_type",
    "balance"
]

df = spark.createDataFrame(data, columns)

df.show()

print("Total Accounts:", df.count())

spark.stop()
