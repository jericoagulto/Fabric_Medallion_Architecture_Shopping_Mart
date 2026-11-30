#!/usr/bin/env python
# coding: utf-8

# ## Notebook_Silvertransformation_ShoppingMartData
# 
# New notebook

# # SILVER Layer Notebook: Data Cleaning and Integration
# 
# 

# ## Load Bronze Data

# In[55]:


from pyspark.sql.functions import *


# In[56]:


# Define the file paths for all Bronze datasets

file_paths = {
    "customers": "Files/ShoppingMart_Bronze_Customers/ShoppingMart_customers.csv",
    "orders": "Files/ShoppingMart_Bronze_Orders/ShoppingMart_orders.csv",
    "products": "Files/ShoppingMart_Bronze_Products/ShoppingMart_products.csv",
    "review": "Files/ShoppingMart_Bronze_Reviews/ShoppingMart_review.json",
    "social_media": "Files/ShoppingMart_Bronze_Social_Media/ShoppingMart_social_media.json",
    "web_logs": "Files/ShoppingMart_Bronze_Web_Logs/ShoppingMart_web_logs.json"
}


# Create a dictionary to store the DataFrames

dataframes = {}


# Load each dataset

for name, path in file_paths.items():

    if path.endswith(".csv"):

        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(path)
        )

    elif path.endswith(".json"):

        df = spark.read.json(path)

    dataframes[name] = df

    #print(f"Successfully loaded: {name}")


# In[63]:


# Structured data
# Easy calling

df_customers = dataframes["customers"]
df_orders = dataframes["orders"]
df_products = dataframes["products"]
df_review = dataframes["review"]
df_social_media = dataframes["social_media"]
df_web_logs = dataframes["web_logs"]

#df_customers.printSchema()
#df_orders.printSchema()
#df_products.printSchema()
#df_review.printSchema()
#df_social_media.printSchema()
#df_web_logs.printSchema()
#
#display(df_customers.limit(5))
#display(df_orders.limit(5))
#display(df_products.limit(5))
#display(df_review.limit(5))
#display(df_social_media.limit(5))
#display(df_web_logs.limit(5))



# # Data Cleaning

# In[58]:


# Drop null values and reformat date in orders

df_orders = df_orders.dropna(subset=["OrderID", "CustomerID", "ProductID","OrderDate", "TotalAmount"] )
df_orders = df_orders.withColumn("OrderDate", to_date(col("OrderDate")))

# Count null values
#df_orders.select([
#    sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
#    for c in df_orders.columns
#]).show()
#
# Check date format
#display(df_orders)


# # Joining Tables

# In[59]:


# Join the three tables
df_orders = df_orders \
            .join(df_customers, on = "CustomerID", how="inner") \
            .join(df_products, on = "ProductID", how="inner")

#display(df_orders)


# # Save file to Silver Layer 

# #### Structured Data

# In[60]:


# Create another lakehouse first in Silver layer
# Change default lakehouse and create shortcut
# Save as parquet
df_orders.write.mode("overwrite").parquet("Files/ShoppingMart_Silver_Orders/ShoppingMart_customers_orderdata")


# #### Unstructured Data

# In[64]:


# Save as parquet
df_review.write.mode("overwrite").parquet("Files/ShoppingMart_Silver_Reviews/ShoppingMart_review")
df_social_media.write.mode("overwrite").parquet("Files/ShoppingMart_Silver_Social_Media/ShoppingMart_social_media")
df_web_logs.write.mode("overwrite").parquet("Files/ShoppingMart_Silver_Web_Logs/ShoppingMart_web_logs")

