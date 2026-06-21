# Databricks notebook source
spark.sql("Create catalog if not exists market")
spark.sql("Create schema if not exists market.raw")
spark.sql("Create volume if not exists market.raw.landing")

# COMMAND ----------

# MAGIC %sh 
# MAGIC pip install yfinance

# COMMAND ----------

import yfinance as yf
import pandas as pd
import time

# A broad basket of liquid large/mid-cap tickers across sectors.
tickers = [
    "AAPL","MSFT","GOOGL","AMZN","META","NVDA","TSLA","AVGO","ORCL","ADBE",
    "CRM","CSCO","INTC","AMD","QCOM","TXN","IBM","NOW","INTU","AMAT",
    "JPM","BAC","WFC","C","GS","MS","BLK","SCHW","AXP","USB",
    "UNH","JNJ","LLY","PFE","MRK","ABBV","TMO","ABT","DHR","BMY",
    "PG","KO","PEP","WMT","COST","MCD","NKE","SBUX","HD","LOW",
    "GE","HON","UNP","UPS","CAT","DE","LMT","RTX","BA","MMM",
    "XOM","CVX","COP","SLB","EOG","PSX","MPC",
    "NEE","DUK","SO","D","AEP",
    "DIS","CMCSA","NFLX","BKNG","TJX"
]

all_data = []
chunk_size = 20

for i in range(0, len(tickers), chunk_size):
    chunk = tickers[i:i+chunk_size]
    print(f"Fetching {chunk}")
    data = yf.download(
        tickers=chunk,
        period="max",
        interval="1d",
        group_by="ticker",
        auto_adjust=False
    )
    for t in chunk:
        try:
            df = data[t].reset_index()
            df["symbol"] = t
            all_data.append(df)
        except:
            print(f"skipped {t} (no data)")
    time.sleep(2)

full_df = pd.concat(all_data, ignore_index=True)

# COMMAND ----------

full_df.columns = [c.lower() for c in full_df.columns]
print(f"Total rows: {len(full_df)}")

# COMMAND ----------

full_df = full_df.rename(columns={"adj close": "adj_close"})
sdf = spark.createDataFrame(full_df)
sdf.write.format("delta").mode("overwrite").partitionBy("symbol").saveAsTable("market.raw.ticks_daily")

# COMMAND ----------

print(spark.table("market.raw.ticks_daily").count())

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from market.raw.ticks_daily order by date desc