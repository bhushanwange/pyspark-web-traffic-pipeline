import os
import matplotlib.pyplot as plt
import seaborn as sns
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_sample_logs(csv_path: str) -> None:
    """Create a sample web traffic log CSV if none exists."""
    if os.path.exists(csv_path):
        return

    sample_rows = [
        "192.168.1.10,2026-12-07 08:15:22,GET https://example.com/home?ref=nav HTTP/1.1,200,Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "192.168.1.11,2026-12-07 08:42:10,GET https://example.com/products?cat=books HTTP/1.1,200,Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
        "192.168.1.12,2026-12-07 09:05:45,GET https://example.com/home HTTP/1.1,200,Mozilla/5.0 (Linux; Android 14)",
        "192.168.1.13,2026-12-07 09:30:12,GET https://example.com/pricing HTTP/1.1,404,Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "192.168.1.14,2026-12-07 10:12:00,GET https://example.com/products HTTP/1.1,200,Googlebot/2.1 (+http://www.google.com/bot.html)",
        "192.168.1.15,2026-12-07 10:25:33,GET https://example.com/about HTTP/1.1,200,Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)",
        "192.168.1.16,2026-12-07 11:08:19,GET https://example.com/products?page=2 HTTP/1.1,200,Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "192.168.1.17,2026-12-07 11:47:50,GET https://example.com/checkout HTTP/1.1,500,Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
        "192.168.1.18,2026-12-07 12:10:05,GET https://example.com/home HTTP/1.1,200,Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "192.168.1.19,2026-12-07 12:55:41,GET https://example.com/blog/spark-tips HTTP/1.1,200,bingbot/2.0 (+http://www.bing.com/bingbot.htm)",
        "192.168.1.20,2026-12-07 13:18:27,GET https://example.com/pricing HTTP/1.1,200,Mozilla/5.0 (X11; Linux x86_64)",
        "192.168.1.21,2026-12-07 13:49:02,GET https://example.com/products HTTP/1.1,200,Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "192.168.1.22,2026-12-07 14:15:11,GET https://example.com/home HTTP/1.1,200,Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X)",
        "192.168.1.23,invalid-timestamp,GET https://example.com/home HTTP/1.1,200,Mozilla/5.0",
        "192.168.1.24,2026-12-07 14:40:38,GET https://example.com/contact HTTP/1.1,200,Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "192.168.1.25,2026-12-07 15:05:19,GET https://example.com/products HTTP/1.1,200,Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
    ]

    with open(csv_path, "w", encoding="utf-8") as f:
        for line in sample_rows:
            f.write(line + "\n")


def main() -> None:
    os.makedirs("output", exist_ok=True)
    log_file = "sample_web_traffic_logs.csv"
    create_sample_logs(log_file)

    # 1. Initialize SparkSession and load log files
    spark = (
        SparkSession.builder
        .appName("WebTrafficLogsPipeline")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw_df = (
        spark.read
        .option("header", "false")
        .csv(log_file)
        .toDF("ip", "raw_timestamp", "request", "status_code", "user_agent")
    )

    # 2. Parse timestamps and extract URL paths
    parsed_df = (
        raw_df
        .withColumn("event_ts", F.to_timestamp(F.col("raw_timestamp"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("raw_url", F.regexp_extract(F.col("request"), r"^(?:GET|POST|PUT|DELETE|HEAD|PATCH)\s+(\S+)", 1))
        .withColumn(
            "url_path",
            F.regexp_extract(
                F.regexp_replace(F.col("raw_url"), r"^https?://[^/]+", ""),
                r"^([^?#]+)",
                1,
            ),
        )
        .withColumn("status_int", F.col("status_code").cast("int"))
    )

    # 3. Filter out bots and erroneous records
    bot_pattern = r"(?i)(bot|crawler|spider|slurp|curl|wget|headless)"
    clean_df = (
        parsed_df
        .filter(F.col("event_ts").isNotNull())
        .filter(F.col("url_path").isNotNull() & (F.col("url_path") != ""))
        .filter(F.col("status_int").isNotNull() & (F.col("status_int") >= 200) & (F.col("status_int") < 400))
        .filter(~F.col("user_agent").rlike(bot_pattern))
    )

    # 4. Aggregate visits per hour and per page
    hourly_sdf = (
        clean_df
        .withColumn("hour", F.date_format(F.col("event_ts"), "yyyy-MM-dd HH:00"))
        .groupBy("hour")
        .agg(F.count("*").alias("visits"))
        .orderBy("hour")
    )

    page_sdf = (
        clean_df
        .groupBy("url_path")
        .agg(F.count("*").alias("visits"))
        .orderBy(F.desc("visits"), F.asc("url_path"))
    )

    # 5. Convert results to pandas for seaborn line plot and save CSV
    hourly_df = hourly_sdf.toPandas()
    page_df = page_sdf.toPandas()

    hourly_df.to_csv("output/visits_per_hour.csv", index=False)
    page_df.to_csv("output/visits_per_page.csv", index=False)

    plt.figure(figsize=(10, 6))
    sns.set_style("whitegrid")
    sns.lineplot(data=hourly_df, x="hour", y="visits", marker="o")
    plt.title("Hourly Visits")
    plt.xlabel("Hour")
    plt.ylabel("Visits")
    plt.xticks(rotation=35, ha="right")
    plt.tight_layout()
    plt.savefig("output/hourly_visits.png", dpi=150)
    plt.close()

    spark.stop()
    print("Pipeline completed: output/visits_per_hour.csv, output/visits_per_page.csv, and output/hourly_visits.png")


if __name__ == "__main__":
    main()