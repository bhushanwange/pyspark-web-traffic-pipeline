import os
import re
from urllib.parse import urlparse
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns


def create_sample_logs(csv_path: str) -> None:
    """Create a sample web traffic log CSV if none is provided."""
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
        "192.168.1.19,2026-12-07 12:55:41,GET https://example.com/blog/pyspark-tips HTTP/1.1,200,bingbot/2.0 (+http://www.bing.com/bingbot.htm)",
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


def extract_url_path(request_str: str) -> str | None:
    """Extract clean path from a request string like 'GET https://example.com/home?a=1 HTTP/1.1'."""
    if not isinstance(request_str, str):
        return None
    match = re.search(r"^(?:GET|POST|PUT|DELETE|HEAD|PATCH)\s+(\S+)", request_str.strip())
    if not match:
        return None
    raw_target = match.group(1)
    parsed = urlparse(raw_target)
    path = parsed.path if parsed.path else raw_target.split("?")[0].split("#")[0]
    return path if path else None


def main() -> None:
    os.makedirs("output", exist_ok=True)
    log_file = "sample_web_traffic_logs.csv"
    create_sample_logs(log_file)

    # 1. Load log file
    raw_df = pd.read_csv(
        log_file,
        header=None,
        names=["ip", "raw_timestamp", "request", "status_code", "user_agent"],
    )

    # 2. Parse timestamps and extract URL paths
    raw_df["event_ts"] = pd.to_datetime(
        raw_df["raw_timestamp"], format="%Y-%m-%d %H:%M:%S", errors="coerce"
    )
    raw_df["url_path"] = raw_df["request"].apply(extract_url_path)
    raw_df["status_int"] = pd.to_numeric(raw_df["status_code"], errors="coerce")

    # 3. Filter out bots and erroneous records
    bot_regex = re.compile(r"(bot|crawler|spider|slurp|curl|wget|headless)", re.IGNORECASE)
    is_bot = raw_df["user_agent"].fillna("").apply(lambda ua: bool(bot_regex.search(str(ua))))

    clean_df = raw_df[
        raw_df["event_ts"].notna()
        & raw_df["url_path"].notna()
        & (raw_df["url_path"] != "")
        & raw_df["status_int"].notna()
        & (raw_df["status_int"] >= 200)
        & (raw_df["status_int"] < 400)
        & (~is_bot)
    ].copy()

    # 4. Aggregate visits per hour and per page
    clean_df["hour"] = clean_df["event_ts"].dt.strftime("%Y-%m-%d %H:00")

    hourly_pd = (
        clean_df.groupby("hour", as_index=False)
        .size()
        .rename(columns={"size": "visits"})
        .sort_values("hour")
    )

    page_pd = (
        clean_df.groupby("url_path", as_index=False)
        .size()
        .rename(columns={"size": "visits"})
        .sort_values(["visits", "url_path"], ascending=[False, True])
    )

    # 5. Save summary CSVs and plot Seaborn line chart
    hourly_pd.to_csv("output/visits_per_hour.csv", index=False)
    page_pd.to_csv("output/visits_per_page.csv", index=False)

    print("=== Visits Per Hour ===")
    print(hourly_pd.to_string(index=False))
    print("\n=== Visits Per Page ===")
    print(page_pd.to_string(index=False))

    plt.figure(figsize=(9, 4.5))
    sns.set_style("whitegrid")
    ax = sns.lineplot(data=hourly_pd, x="hour", y="visits", marker="o", linewidth=2.2)
    ax.set_title("Web Traffic Visits Per Hour (Bots & Errors Filtered)")
    ax.set_xlabel("Hour")
    ax.set_ylabel("Number of Visits")
    plt.xticks(rotation=35, ha="right")
    plt.tight_layout()
    plt.savefig("output/hourly_traffic_lineplot.png", dpi=150)
    plt.close()

    print("\nSaved output/visits_per_hour.csv, output/visits_per_page.csv, and output/hourly_traffic_lineplot.png")


if __name__ == "__main__":
    main()