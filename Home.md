Welcome to the DataFrames wiki!


case class orders (

     | order_id: Int,

     | order_date: String,

     | order_customer_id: Int,

     | order_status: String);

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersRDDMap = ordersRDD.map( x => {

     | val r = x.split(",")

     | orders(r(0).toInt,r(1),r(2).toInt,r(3))

     | }).toDF()


ordersRDDMap.select("order_status").take(10).foreach(println)

ordersRDDMap.select("order_id","order_date","order_customer_id","order_status").take(10).foreach(println)

#### Filter:

ordersRDDMap.filter(ordersRDDMap("order_status") === "COMPLETE").take(10).foreach(println)

* show() will give you different look of data:

ordersRDDMap.filter(ordersRDDMap("order_status") === "COMPLETE").show(10)

ordersRDDMap.filter(ordersRDDMap("order_status") === "COMPLETE" or ordersRDDMap("order_status") === "CLOSED").show(10)

#### Register as Temp Table:

< import org.apache.spark.{SparkConf,SparkContext}

val conf = new SparkConf().setAppName("Data frames").setMaster("local")  OR  val conf = new org.apache.spark.SparkConf().setAppName("Data frames").setMaster("local")

val sc = new SparkContext(conf)  OR  val sc = new org.apache.spark.SparkContext(conf)

import org.apache.spark.sql.SQLContext

val sqlcontext = new SQLContext(sc)

import sqlcontext.implicits._ >

ordersRDDMap.registerTempTable("orders")

sqlContext.sql("select * from orders limit 10").collect().foreach(println)

### DataFrame Assignment:

#### Get the revenue for closed and completed order for each day:

* Orders Data frame

case class orders (

     | order_id: Int,

     | order_date: String,

     | order_customer_id: Int,

     | order_status: String);

val ordersRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")


val ordersDF = ordersRDD.map( x=> {

     | val r = x.split(",")

     | orders(r(0).toInt,r(1),r(2).toInt,r(3))

     | }).toDF()


* Order_items Data frame


case class order_items(

     | order_item_id: Int,

     | order_item_order_id: Int,

     | order_item_product_id: Int,

     | order_item_quantity: Int,

     | order_item_subtotal: Float,

     | order_item_product_price: Float);


val orderItemsRDD = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/order_items")


val orderItemsDF = orderItemsRDD.map(x => {

     | val r = x.split(",")

     | order_items(r(0).toInt,r(1).toInt,r(2).toInt,r(3).toInt,r(4).toFloat,r(5).toFloat)

     | }).toDF()


* Solution with DataFrame:

val ordersDFFilter = ordersDF.filter(ordersDF("order_status") === "COMPLETE" OR ordersDF("order_status") === "CLOSED")


val join = ordersDFFilter.join (orderItemsDF,ordersDFFilter("order_id") === orderItemsDF("order_item_order_id"))


val joinDF = join.groupBy("order_date").agg(sum("order_item_sub_total"))

joinDF.count()



* Solution With sqlContext:


ordersDF.registerTempTable("ordersT")

orderItemsDF.registerTempTable("orderItemsT")


sqlContext.sql("select ordersT.order_date,sum(orderItemsT.order_item_subtotal) daily_revenue from ordersT, orderItemsT where ordersT.order_id = orderItemsT.order_item_order_id and ordersT.order_status in ('COMPLETE','CLOSED') group by ordersT.order_date").count()

OR

sqlContext.sql("select ordersT.order_date,sum(orderItemsT.order_item_subtotal) daily_revenue from ordersT join orderItemsT on ordersT.order_id = orderItemsT.order_item_order_id and ordersT.order_status in ('COMPLETE','CLOSED') group by ordersT.order_date")