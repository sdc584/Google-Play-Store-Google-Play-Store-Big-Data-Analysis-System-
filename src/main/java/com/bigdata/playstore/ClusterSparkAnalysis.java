package com.bigdata.playstore;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import static org.apache.spark.sql.functions.*;
import org.apache.spark.sql.expressions.Window;

/**
 * 独立的Spark分析应用程序，专门用于集群运行
 */
public class ClusterSparkAnalysis {
    
    public static void main(String[] args) {
        SparkSession spark = null;
        
        try {
            // 创建Spark会话，连接到集群
            spark = SparkSession.builder()
                    .appName("Google Play Store Cluster Analysis")
                    .config("spark.master", "spark://su1:7077")
                    .config("spark.sql.adaptive.enabled", "true")
                    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                    .config("spark.executor.memory", "2g")
                    .config("spark.executor.cores", "2")
                    .getOrCreate();
            
            System.out.println("=== Spark集群连接成功 ===");
            System.out.println("Spark版本: " + spark.version());
            System.out.println("Master URL: " + spark.sparkContext().master());
            
            // 读取HDFS上的数据
            System.out.println("=== 开始读取HDFS数据 ===");
            Dataset<Row> rawData = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "true")
                    .csv("hdfs://su1:8020/bigdata/playstore/Google-Playstore.csv");
            
            System.out.println("数据总行数: " + rawData.count());
            System.out.println("数据列数: " + rawData.columns().length);
            
            // 显示数据schema
            System.out.println("=== 数据Schema ===");
            rawData.printSchema();
            
            // 显示前10行数据
            System.out.println("=== 前10行数据 ===");
            rawData.show(10);
            
            // 数据清洗
            System.out.println("=== 开始数据清洗 ===");
            Dataset<Row> cleanedData = rawData
                    .filter(col("App Name").isNotNull())
                    .filter(col("Category").isNotNull())
                    .filter(col("Rating").isNotNull())
                    .filter(col("Rating").cast("double").between(0, 5))
                    .withColumn("Rating", col("Rating").cast("double"))
                    .withColumn("Rating Count", col("Rating Count").cast("long"))
                    .withColumn("Installs", regexp_replace(col("Installs"), "[+,]", "").cast("long"))
                    .withColumn("Free", col("Free").cast("boolean"));

            System.out.println("清洗后数据行数: " + cleanedData.count());

            // 分析1: 各类别的App数量 - category_count.csv
            System.out.println("=== 分析1: 各类别的App数量 ===");
            Dataset<Row> categoryCount = cleanedData
                    .groupBy("Category")
                    .count()
                    .orderBy(desc("count"));

            categoryCount.show(20);

            // 保存结果到HDFS
            categoryCount.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/category_count");
            
            // 分析2: 评分分布
            System.out.println("=== 分析2: 评分分布 ===");
            Dataset<Row> ratingStats = cleanedData
                    .groupBy("Rating")
                    .count()
                    .orderBy("Rating");
            
            ratingStats.show();
            
            // 保存评分分布结果
            ratingStats.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/rating_distribution");
            
            // 分析3: 各类别平均评分
            System.out.println("=== 分析3: 各类别平均评分 ===");
            Dataset<Row> avgRatingByCategory = cleanedData
                    .groupBy("Category")
                    .agg(
                            avg("Rating").alias("avg_rating"),
                            count("*").alias("app_count")
                    )
                    .orderBy(desc("avg_rating"));
            
            avgRatingByCategory.show(20);
            
            // 保存平均评分结果
            avgRatingByCategory.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/avg_rating_by_category");
            
            // 分析4: 免费vs付费应用
            System.out.println("=== 分析4: 免费vs付费应用 ===");
            Dataset<Row> freeVsPaid = cleanedData
                    .groupBy("Free")
                    .agg(
                            count("*").alias("total_apps"),
                            avg("Rating").alias("avg_rating")
                    )
                    .withColumn("app_type",
                            when(col("Free").equalTo("True"), "Free")
                            .otherwise("Paid"));

            System.out.println("免费vs付费分析:");
            freeVsPaid.show();

            // 保存免费vs付费分析结果
            freeVsPaid.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/free_vs_paid");

            // 分析5: 热门应用（按安装量）
            System.out.println("=== 分析5: 热门应用 ===");
            Dataset<Row> topApps = cleanedData
                    .select("App Name", "Category", "Rating", "Installs")
                    .orderBy(desc("Installs"))
                    .limit(50);

            System.out.println("前20个热门应用:");
            topApps.show(20);

            // 保存热门应用结果
            topApps.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/top_apps");

            // 分析6: 评论数分布
            System.out.println("=== 分析6: 评论数分布 ===");
            Dataset<Row> reviewsDistribution = cleanedData
                    .withColumn("ReviewBin",
                            when(col("Rating Count").geq(1000000), "1M+")
                            .when(col("Rating Count").geq(10000), "10K+")
                            .when(col("Rating Count").geq(100), "100+")
                            .when(col("Rating Count").gt(0), "0+")
                            .otherwise("0"))
                    .groupBy("ReviewBin")
                    .count()
                    .orderBy(desc("count"));

            reviewsDistribution.show();

            // 保存评论数分布结果
            reviewsDistribution.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/reviews_distrib");

            // 分析7: 安装量分布
            System.out.println("=== 分析7: 安装量分布 ===");
            Dataset<Row> installsDistribution = cleanedData
                    .withColumn("InstallBin",
                            when(col("Installs").geq(100000000), "100M+")
                            .when(col("Installs").geq(1000000), "1M+")
                            .when(col("Installs").geq(100000), "100K+")
                            .when(col("Installs").geq(100), "100+")
                            .when(col("Installs").gt(0), "0+")
                            .otherwise("0"))
                    .groupBy("InstallBin")
                    .count()
                    .orderBy(desc("count"));

            installsDistribution.show();

            // 保存安装量分布结果
            installsDistribution.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/installs_distrib");

            // 分析8: 每类别前5应用（按安装量）
            System.out.println("=== 分析8: 每类别前5应用 ===");
            Dataset<Row> top5EachCategory = cleanedData
                    .select("Category", "App Name", "Installs")
                    .withColumn("rank",
                            row_number().over(
                                    Window.partitionBy("Category")
                                            .orderBy(desc("Installs"))
                            ))
                    .filter(col("rank").leq(5))
                    .orderBy("Category", "rank");

            top5EachCategory.show(50);

            // 保存每类别前5应用结果
            top5EachCategory.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/top_5_install_each_category");

            // 分析9: 付费应用价格分析
            System.out.println("=== 分析9: 付费应用价格分析 ===");
            Dataset<Row> paidAppPricing = cleanedData
                    .filter(col("Free").equalTo(false))
                    .groupBy("Price")
                    .agg(
                            sum("Rating Count").alias("TotalReviews"),
                            sum("Installs").alias("TotalInstalls")
                    )
                    .orderBy("Price");

            paidAppPricing.show();

            // 保存付费应用价格分析结果
            paidAppPricing.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/price_reviews_installs");

            // 分析10: 评论数与安装量关系
            System.out.println("=== 分析10: 评论数与安装量关系 ===");
            Dataset<Row> reviewsInstallsRelation = cleanedData
                    .groupBy("Rating Count")
                    .agg(sum("Installs").alias("totalInstalls"))
                    .withColumnRenamed("Rating Count", "ratingCount")
                    .orderBy("ratingCount")
                    .limit(100);

            reviewsInstallsRelation.show();

            // 保存评论数与安装量关系结果
            reviewsInstallsRelation.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/reviews_installs");

            // 分析11: 评分与用户参与度关系
            System.out.println("=== 分析11: 评分与用户参与度关系 ===");
            Dataset<Row> ratingEngagement = cleanedData
                    .groupBy("Rating")
                    .agg(
                            sum("Rating Count").alias("TotalReviews"),
                            sum("Installs").alias("TotalInstalls")
                    )
                    .orderBy("Rating");

            ratingEngagement.show();

            // 保存评分与用户参与度关系结果
            ratingEngagement.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/rating_reviews_installs");

            // 创建汇总报告
            System.out.println("=== 创建汇总报告 ===");
            long totalCount = rawData.count();
            long cleanedCount = cleanedData.count();

            Dataset<Row> summary = spark.sql(
                "SELECT " +
                "'" + totalCount + "' as total_records, " +
                "'" + cleanedCount + "' as cleaned_records, " +
                "current_timestamp() as analysis_time"
            );

            summary.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv("/output3/summary_report");

            System.out.println("=== 分析完成！结果已保存到HDFS ===");
            System.out.println("结果路径:");
            System.out.println("- 类别统计: /output3/category_count");
            System.out.println("- 评分分布: /output3/rating_distribution");
            System.out.println("- 类别平均评分: /output3/avg_rating_by_category");
            System.out.println("- 免费vs付费: /output3/free_vs_paid");
            System.out.println("- 热门应用: /output3/top_apps");
            System.out.println("- 评论数分布: /output3/reviews_distrib");
            System.out.println("- 安装量分布: /output3/installs_distrib");
            System.out.println("- 每类别前5应用: /output3/top_5_install_each_category");
            System.out.println("- 付费应用价格分析: /output3/price_reviews_installs");
            System.out.println("- 评论数与安装量关系: /output3/reviews_installs");
            System.out.println("- 评分与用户参与度关系: /output3/rating_reviews_installs");
            System.out.println("- 汇总报告: /output3/summary_report");
            
        } catch (Exception e) {
            System.err.println("分析过程中发生错误: " + e.getMessage());
            e.printStackTrace();
        } finally {
            if (spark != null) {
                spark.stop();
                System.out.println("Spark会话已关闭");
            }
        }
    }
}
