# Etihad KPI Pipeline - Delta to Azure Blob Storage
from pyspark.sql import SparkSession
from etihad_connector import AzureBlobWriter


def create_spark_session() -> SparkSession:
    """Create Spark session with Delta Lake support."""
    return (
        SparkSession.builder
        .appName("EtihadKPIPipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def read_gold_metrics(spark: SparkSession):
    """Read from the Delta table flights.gold.metrics."""
    return spark.read.format("delta").table("flights.gold.metrics")


def calculate_kpis(spark: SparkSession):
    """Call the calculate_etihad_kpis() SQL function."""
    return spark.sql("SELECT * FROM calculate_etihad_kpis()")


def write_to_blob(df, container: str, path: str):
    """Write results to Azure Blob Storage using etihad_connector."""
    writer = AzureBlobWriter()
    writer.write(df, container=container, path=path, format="parquet", mode="overwrite")


def main():
    spark = create_spark_session()

    # Read source data
    metrics_df = read_gold_metrics(spark)
    print(f"Read {metrics_df.count()} rows from flights.gold.metrics")

    # Calculate KPIs
    kpi_df = calculate_kpis(spark)
    kpi_df.show()

    # Write to Azure Blob Storage
    write_to_blob(kpi_df, container="etihad-kpis", path="output/kpi_results")
    print("KPI results written to Azure Blob Storage successfully.")


if __name__ == "__main__":
    main()
