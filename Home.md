## Objective
This dataset was generously provided by Olist, the largest department store in Brazilian marketplaces. Olist connects small businesses from all over Brazil to channels without the hassle and with a single contract. Those merchants are able to sell their products through the Olist Store and ship them directly to the customers using Olist logistics partners. See more on our website: www.olist.com

After a customer purchases the product from Olist Store a seller gets notified to fulfill that order. Once the customer receives the product, or the estimated delivery date is due, the customer gets a satisfaction survey by email where he can give a note for the purchase experience and write down some comments.

## Data Cleansing Rules (ADF Dataflow) 
An order might have multiple items - > Suppress Duplicates  
Each item might be fulfilled by a distinct seller - > Add code for this check 

## Data Aggregation ETL Rules (ADF)
* How many orders are processed on daily, weekly, monthly,yearly basis 
* What are our top regions form where orders are received on daily, weekly, monthly,yearly basis 
* What are top online sellers  on daily, weekly, monthly,yearly basis 
* What are top products been sold on daily, weekly, monthly,yearly basis 
* Total revenue and drilled down revenue for orders on daily, weekly, monthly,yearly basis 

## Data Storage (ADFmust connect to these data stores) 
* Input (Raw files) to be stored at 1) ADLS and 2) BLOB(Api dumps data)  -> just 2 options to be tried 
* Final output to be stored at 1) SQL DB and 2) ADLS DBX Delta files - you must write at both places 

### Dataset used 
https://www.kaggle.com/olistbr/brazilian-ecommerce

* olist_customers_dataset.csv
* olist_geolocation_dataset.csv
* olist_order_items_dataset.csv
* olist_order_payments_dataset.csv
* olist_order_reviews_dataset.csv
* olist_orders_dataset.csv
* olist_products_dataset.csv
* olist_sellers_dataset.csv
* product_category_name_tran

![Database Design](https://raw.githubusercontent.com/AzureDataAnalytics/ETL/main/HRhd2Y0.png?token=GHSAT0AAAAAABPJK2GGONV6OFMV2FFXCHSQYPKRV4Q)
![ER Diagram](https://raw.githubusercontent.com/AzureDataAnalytics/ETL/main/image_2022_01_14T15_05_07_139Z.png?token=GHSAT0AAAAAABPJK2GGHVAQ2QACZO2SELM4YPK2IOQ)


| Template |Details|
|----------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| AA| Add CODE url |



## DataFlow
Pipeline created to generate required tables and the function used are:
- Derived column: To derive the WEEK , MONTH and YEAR column
- Select: To remove duplicate columns and to select only the required columns
- Aggregate: To find the value of the total quantity sold and total revenue.

![Database Design](https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/dataflow1.png)

# Testing Done 
Write a process on how we should test ADF pipeline zone and what tests are done 
## Step1: Creating the Main table for using the Aggregation function to answer our questions.
- Ingesting all the tables with the help of multiple "SOURCE" function.
- Joining all table with the help of "JOIN" function and using "SELECT"  function to remove the duplicate value and columns
- Creating table schema in SQL and storing the MAIN table in SQL database using "SINK" function for further use.


> ![Database Design]( https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/dataflow_creation.png )

## Step2 : Creating Dataflow using "MAIN" table from SQL database as a "SOURCE".

> ![Database Design]( https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/dataflow2_creation.png)

- Derive MONTH , YEAR , WEEK columns using Derived Columns function
> ![Database Design]( https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/Groupby.png)


- ARM template for the  Final result DATAFLOW

> ![Database Design]()

```sh
{
    "name": "Aggregation_dataflow",
    "properties": {
        "description": "We have created this Dataflow to get desired results in Pipeline.",
        "type": "MappingDataFlow",
        "typeProperties": {
            "sources": [
                {
                    "dataset": {
                        "referenceName": "mainTableSource",
                        "type": "DatasetReference"
                    },
                    "name": "source1"
                }
            ],
            "sinks": [
                {
                    "dataset": {
                        "referenceName": "AzureSqlTable1",
                        "type": "DatasetReference"
                    },
                    "name": "sink1"
                },
                {
                    "dataset": {
                        "referenceName": "table5",
                        "type": "DatasetReference"
                    },
                    "name": "sink2"
                },
                {
                    "dataset": {
                        "referenceName": "table4",
                        "type": "DatasetReference"
                    },
                    "name": "sink3"
                },
                {
                    "dataset": {
                        "referenceName": "table3",
                        "type": "DatasetReference"
                    },
                    "name": "sink4"
                },
                {
                    "dataset": {
                        "referenceName": "table2",
                        "type": "DatasetReference"
                    },
                    "name": "sink5"
                }
            ],
            "transformations": [
                {
                    "name": "DerivedColumn1"
                },
                {
                    "name": "Aggregate1"
                },
                {
                    "name": "Sort1"
                },
                {
                    "name": "Aggregate2"
                },
                {
                    "name": "Sort2"
                },
                {
                    "name": "Aggregate3"
                },
                {
                    "name": "Sort3"
                },
                {
                    "name": "Aggregate4"
                },
                {
                    "name": "Sort4"
                },
                {
                    "name": "Aggregate5"
                },
                {
                    "name": "Sort6"
                }
            ],
            "script": "source(output(\n\t\torder_id as string,\n\t\torder_item_id as string,\n\t\tproduct_id as string,\n\t\tseller_id as string,\n\t\tprice as string,\n\t\tfreight_value as string,\n\t\tseller_city as string,\n\t\tseller_state as string,\n\t\tcustomer_id as string,\n\t\tcustomer_city as string,\n\t\tcustomer_state as string,\n\t\tproduct_category as string,\n\t\tday as string,\n\t\tmonth as string,\n\t\tyear as string\n\t),\n\tallowSchemaDrift: true,\n\tvalidateSchema: false,\n\tisolationLevel: 'READ_UNCOMMITTED',\n\tformat: 'table') ~> source1\nsource1 derive(week = weekOfYear(toDate(day)),\n\t\tdate = toDate(day)) ~> DerivedColumn1\nDerivedColumn1 aggregate(groupBy(date,\n\t\tyear,\n\t\tmonth,\n\t\tweek),\n\tTotal_orders = countDistinct(order_id),\n\t\tTotal_products = count(product_id)) ~> Aggregate1\nAggregate1 sort(asc(date, true)) ~> Sort1\nDerivedColumn1 aggregate(groupBy(seller_city,\n\t\tdate,\n\t\tyear,\n\t\tmonth,\n\t\tweek),\n\tTotal_orders = countDistinct(order_id)) ~> Aggregate2\nAggregate2 sort(asc(date, true)) ~> Sort2\nDerivedColumn1 aggregate(groupBy(seller_id,\n\t\tdate,\n\t\tyear,\n\t\tmonth,\n\t\tweek),\n\tTotal_orders = countDistinct(order_id),\n\t\tTotal_revenue = sum(toInteger(price))) ~> Aggregate3\nAggregate3 sort(asc(date, true)) ~> Sort3\nDerivedColumn1 aggregate(groupBy(product_category,\n\t\tdate,\n\t\tyear,\n\t\tmonth,\n\t\tweek),\n\tTotal_sold = count(product_id),\n\t\tTotal_revenue = sum(toInteger(price))) ~> Aggregate4\nAggregate4 sort(asc(date, true)) ~> Sort4\nDerivedColumn1 aggregate(groupBy(date,\n\t\tyear,\n\t\tmonth,\n\t\tweek),\n\tRevenue = sum (toInteger(price))) ~> Aggregate5\nAggregate5 sort(asc(date, false)) ~> Sort6\nSort6 sink(allowSchemaDrift: true,\n\tvalidateSchema: false,\n\tinput(\n\t\tdate as string,\n\t\tyear as string,\n\t\tmonth as string,\n\t\tweek as string,\n\t\tRevenue as string\n\t),\n\tdeletable:false,\n\tinsertable:true,\n\tupdateable:false,\n\tupsertable:false,\n\tformat: 'table',\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true,\n\tsaveOrder: 1,\n\terrorHandlingOption: 'stopOnFirstError') ~> sink1\nSort4 sink(allowSchemaDrift: true,\n\tvalidateSchema: false,\n\tinput(\n\t\tproduct_category as string,\n\t\tdate as string,\n\t\tyear as string,\n\t\tmonth as string,\n\t\tweek as string,\n\t\tTotal_sold as string,\n\t\tTotal_revenue as string\n\t),\n\tdeletable:false,\n\tinsertable:true,\n\tupdateable:false,\n\tupsertable:false,\n\tformat: 'table',\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true,\n\tsaveOrder: 1,\n\terrorHandlingOption: 'stopOnFirstError') ~> sink2\nSort3 sink(allowSchemaDrift: true,\n\tvalidateSchema: false,\n\tinput(\n\t\tseller_id as string,\n\t\tdate as string,\n\t\tyear as string,\n\t\tmonth as string,\n\t\tweek as string,\n\t\tTotal_orders as string,\n\t\tTotal_revenue as string\n\t),\n\tdeletable:false,\n\tinsertable:true,\n\tupdateable:false,\n\tupsertable:false,\n\tformat: 'table',\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true,\n\tsaveOrder: 1,\n\terrorHandlingOption: 'stopOnFirstError') ~> sink3\nSort2 sink(allowSchemaDrift: true,\n\tvalidateSchema: false,\n\tinput(\n\t\tseller_city as string,\n\t\tdate as string,\n\t\tyear as string,\n\t\tmonth as string,\n\t\tweek as string,\n\t\tTotal_orders as string\n\t),\n\tdeletable:false,\n\tinsertable:true,\n\tupdateable:false,\n\tupsertable:false,\n\tformat: 'table',\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true,\n\tsaveOrder: 1,\n\terrorHandlingOption: 'stopOnFirstError') ~> sink4\nSort1 sink(allowSchemaDrift: true,\n\tvalidateSchema: false,\n\tinput(\n\t\tdate as string,\n\t\tyear as string,\n\t\tmonth as string,\n\t\tweek as string,\n\t\tTotal_orders as string,\n\t\tTotal_products as string\n\t),\n\tdeletable:false,\n\tinsertable:true,\n\tupdateable:false,\n\tupsertable:false,\n\tformat: 'table',\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true,\n\tsaveOrder: 1,\n\terrorHandlingOption: 'stopOnFirstError') ~> sink5"
        }
    }
}

```

- ARM template Maintable

```sh
{
    "name": "Olistmaintable",
    "properties": {
        "type": "MappingDataFlow",
        "typeProperties": {
            "sources": [
                {
                    "dataset": {
                        "referenceName": "saleolist",
                        "type": "DatasetReference"
                    },
                    "name": "source1"
                },
                {
                    "dataset": {
                        "referenceName": "olistproducts",
                        "type": "DatasetReference"
                    },
                    "name": "source2"
                },
                {
                    "dataset": {
                        "referenceName": "DelimitedText6",
                        "type": "DatasetReference"
                    },
                    "name": "source3"
                },
                {
                    "dataset": {
                        "referenceName": "DelimitedText4",
                        "type": "DatasetReference"
                    },
                    "name": "source4"
                },
                {
                    "dataset": {
                        "referenceName": "olistcustomersdataset",
                        "type": "DatasetReference"
                    },
                    "name": "source5"
                },
                {
                    "dataset": {
                        "referenceName": "olistorders",
                        "type": "DatasetReference"
                    },
                    "name": "source6"
                }
            ],
            "sinks": [
                {
                    "dataset": {
                        "referenceName": "AzureSqlTable4",
                        "type": "DatasetReference"
                    },
                    "name": "sink1"
                }
            ],
            "transformations": [
                {
                    "name": "Select1"
                },
                {
                    "name": "Join1"
                },
                {
                    "name": "Join4"
                },
                {
                    "name": "Join6"
                },
                {
                    "name": "Sel1"
                },
                {
                    "name": "Sel3"
                },
                {
                    "name": "Join8"
                },
                {
                    "name": "Sel2"
                },
                {
                    "name": "Join9"
                },
                {
                    "name": "Select2"
                }
            ],
            "script": "source(output(\n\t\torder_id as string,\n\t\torder_item_id as short,\n\t\tproduct_id as string,\n\t\tseller_id as string,\n\t\tshipping_limit_date as timestamp,\n\t\tprice as double,\n\t\tfreight_value as double\n\t),\n\tallowSchemaDrift: true,\n\tvalidateSchema: false,\n\tignoreNoFilesFound: false) ~> source1\nsource(output(\n\t\tproduct_id as string,\n\t\tproduct_category_name as string,\n\t\tproduct_name_lenght as short,\n\t\tproduct_description_lenght as short,\n\t\tproduct_photos_qty as short,\n\t\tproduct_weight_g as short,\n\t\tproduct_length_cm as short,\n\t\tproduct_height_cm as short,\n\t\tproduct_width_cm as short\n\t),\n\tallowSchemaDrift: true,\n\tvalidateSchema: false,\n\tignoreNoFilesFound: false) ~> source2\nsource(output(\n\t\tproduct_category_name as string,\n\t\tproduct_category_name_english as string\n\t),\n\tallowSchemaDrift: true,\n\tvalidateSchema: false,\n\tignoreNoFilesFound: false) ~> source3\nsource(output(\n\t\tseller_id as string,\n\t\tseller_zip_code_prefix as integer,\n\t\tseller_city as string,\n\t\tseller_state as string\n\t),\n\tallowSchemaDrift: true,\n\tvalidateSchema: false,\n\tignoreNoFilesFound: false) ~> source4\nsource(output(\n\t\tcustomer_id as string,\n\t\tcustomer_unique_id as string,\n\t\tcustomer_zip_code_prefix as string,\n\t\tcustomer_city as string,\n\t\tcustomer_state as string\n\t),\n\tallowSchemaDrift: true,\n\tvalidateSchema: false,\n\tignoreNoFilesFound: false) ~> source5\nsource(output(\n\t\torder_id as string,\n\t\tcustomer_id as string,\n\t\torder_status as string,\n\t\torder_purchase_timestamp as timestamp,\n\t\torder_approved_at as timestamp,\n\t\torder_delivered_carrier_date as timestamp,\n\t\torder_delivered_customer_date as timestamp,\n\t\torder_estimated_delivery_date as timestamp\n\t),\n\tallowSchemaDrift: true,\n\tvalidateSchema: false,\n\tignoreNoFilesFound: false) ~> source6\nsource2 select(mapColumn(\n\t\tproduct_id,\n\t\tproduct_category_name\n\t),\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true) ~> Select1\nSelect1, source3 join(Select1@product_category_name == source3@product_category_name,\n\tjoinType:'outer',\n\tbroadcast: 'auto')~> Join1\nsource5, source6 join(source5@customer_id == source6@customer_id,\n\tjoinType:'outer',\n\tbroadcast: 'auto')~> Join4\nsource1, source4 join(source1@seller_id == source4@seller_id,\n\tjoinType:'outer',\n\tbroadcast: 'auto')~> Join6\nJoin6 select(mapColumn(\n\t\torder_id,\n\t\torder_item_id,\n\t\tproduct_id,\n\t\tseller_id = source1@seller_id,\n\t\tshipping_limit_date,\n\t\tprice,\n\t\tfreight_value,\n\t\tseller_id = source4@seller_id,\n\t\tseller_zip_code_prefix,\n\t\tseller_city,\n\t\tseller_state\n\t),\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true) ~> Sel1\nJoin4 select(mapColumn(\n\t\tcustomer_id = source5@customer_id,\n\t\tcustomer_unique_id,\n\t\tcustomer_zip_code_prefix,\n\t\tcustomer_city,\n\t\tcustomer_state,\n\t\torder_id,\n\t\tcustomer_id = source6@customer_id,\n\t\torder_status,\n\t\torder_purchase_timestamp,\n\t\torder_approved_at,\n\t\torder_delivered_carrier_date,\n\t\torder_delivered_customer_date,\n\t\torder_estimated_delivery_date\n\t),\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true) ~> Sel3\nSel1, Sel3 join(Sel1@order_id == Sel3@order_id,\n\tjoinType:'left',\n\tbroadcast: 'auto')~> Join8\nJoin1 select(mapColumn(\n\t\tproduct_id,\n\t\tproduct_category_name = Select1@product_category_name,\n\t\tproduct_category_name = source3@product_category_name,\n\t\tproduct_category_name_english\n\t),\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true) ~> Sel2\nJoin8, Sel2 join(Sel1@product_id == Sel2@product_id,\n\tjoinType:'left',\n\tbroadcast: 'auto')~> Join9\nJoin9 select(mapColumn(\n\t\torder_id = Sel1@order_id,\n\t\torder_item_id,\n\t\tproduct_id = Sel1@product_id,\n\t\tseller_id,\n\t\tprice,\n\t\tfreight_value,\n\t\tseller_zip_code_prefix,\n\t\tseller_city,\n\t\tseller_state,\n\t\tcustomer_id,\n\t\tcustomer_unique_id,\n\t\tcustomer_zip_code_prefix,\n\t\tcustomer_city,\n\t\tcustomer_state,\n\t\torder_id = Sel3@order_id,\n\t\torder_status,\n\t\torder_approved_at,\n\t\tproduct_id = Sel2@product_id,\n\t\tproduct_category_name_english\n\t),\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true) ~> Select2\nSelect2 sink(allowSchemaDrift: true,\n\tvalidateSchema: false,\n\tinput(\n\t\torder_id as string,\n\t\torder_item_id as string,\n\t\tproduct_id as string,\n\t\tseller_id as string,\n\t\tprice as string,\n\t\tfreight_value as string,\n\t\tseller_zip_code_prefix as string,\n\t\tseller_city as string,\n\t\tseller_state as string,\n\t\tcustomer_id as string,\n\t\tcustomer_unique_id as string,\n\t\tcustomer_zip_code_prefix as string,\n\t\tcustomer_city as string,\n\t\tcustomer_state as string,\n\t\torder_status as string,\n\t\torder_approved_at as string,\n\t\tproduct_category_name_english as string\n\t),\n\tdeletable:false,\n\tinsertable:true,\n\tupdateable:false,\n\tupsertable:false,\n\tformat: 'table',\n\tskipDuplicateMapInputs: true,\n\tskipDuplicateMapOutputs: true,\n\terrorHandlingOption: 'stopOnFirstError') ~> sink1"
        }
    }
}



```

## Deployment Status 
What is needed to run this as a customized pipeline 
- Final Pipeline
> ![Database Design](https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/Data%20flow.png)

- Results 1
> ![Database Design](https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/result1.png )

- Results 2
> ![Database Design]( https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/result2.png)

- Results 3
> ![Database Design]( https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/result3.png)

- Results 4
> ![Database Design]( https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/result4.png)

- Results 5
> ![Database Design]( https://github.com/AzureDataAnalytics/ADF/blob/main/ADF%20pipeline%20results/Aggregation/resu%3Bt5.png)
