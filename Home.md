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

