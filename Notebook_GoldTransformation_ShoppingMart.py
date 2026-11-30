#!/usr/bin/env python
# coding: utf-8

# ## Notebook_GoldTransformation_ShoppingMart
# 
# New notebook

# # GOLD LAYER TRANSFORMATIONS & AGGREGATIONS: SHOPPING MART

# In[1]:


from pyspark.sql.functions import *


# In[7]:


Orders_df = spark.read.parquet("Files/ShoppingMart_Silver_Orders/ShoppingMart_customers_orderdata")
reviews_df = spark.read.parquet("Files/ShoppingMart_Silver_Reviews/ShoppingMart_review")
social_df = spark.read.parquet("Files/ShoppingMart_Silver_Social_Media/ShoppingMart_social_media")
weblogs_df = spark.read.parquet("Files/ShoppingMart_Silver_Web_Logs/ShoppingMart_web_logs")

#display(Orders_df)
#display(reviews_df)
#display(social_df)
#display(weblogs_df)


# In[3]:


# KPI 1: Aggregate web log data to measure engagement
weblogs_df = weblogs_df.groupBy("user_id","page", "action").count()
#weblogs_df.show()


# In[4]:


# KPI 2: Aggregates unstructured social media data to track sentiment trends across different platforms
social_df = social_df.groupBy("platform", "sentiment").count()
#social_df.show()


# In[5]:


#KPI 3: Aggregates product reviews to calculate the average rating per product

reviews_df = reviews_df.groupBy("product_id").agg(avg("rating").alias("AvgRating"))

#reviews_df.show()
#reviews_df.printSchema()


# In[ ]:


# Save to Gold Layer Lakehouse
Orders_df.write.mode("overwrite").parquet("Files/ShoppingMart_Gold_Orders/ShoppingMart_customers_orderdata")
reviews_df.write.mode("overwrite").parquet("Files/ShoppingMart_Gold_Reviews/ShoppingMart_review")
social_df.write.mode("overwrite").parquet("Files/ShoppingMart_Gold_Social_Media/ShoppingMart_social_media")
weblogs_df.write.mode("overwrite").parquet("Files/ShoppingMart_Gold_Web_Logs/ShoppingMart_web_logs")


# In[11]:


# Add separate table for Product Name and Product ID
products_df = Orders_df.select(
    "ProductID",
    "ProductName"
).distinct()

#display(products_df)

# Duplicate check and null
#products_df.groupBy("ProductID") \
#    .count() \
#    .filter(col("count") > 1) \
#    .show()

#products_df.filter(col("ProductID").isNull()).show()


# In[12]:


products_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("shoppingmart_gold_products")

#spark.table("shoppingmart_gold_products").show(10)
#spark.table("shoppingmart_gold_products").printSchema()

