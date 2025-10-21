package com.bigdata.playstore;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.spark.sql.functions.*;

/**
 * Google Play Store 数据分析主程序
 * 基于Apache Spark进行大数据处理和分析
 * 
 * @author BigData Team
 * @version 1.0.0
 */
public class SparkAnalysisApplication {
    
    private static final Logger logger = LoggerFactory.getLogger(SparkAnalysisApplication.class);
    
    private SparkSession spark;
    private Dataset<Row> rawData;
    private Dataset<Row> cleanedData;
    
    public static void main(String[] args) {
        SparkAnalysisApplication app = new SparkAnalysisApplication();
        try {
            app.initialize();
            app.loadData();
            app.preprocessData();
            app.performAnalysis();
            app.shutdown();
        } catch (Exception e) {
            logger.error("应用程序执行失败", e);
            System.exit(1);
        }
    }
    
    /**
     * 初始化Spark会话
     */
    public void initialize() {
        logger.info("初始化Spark会话...");
        
        spark = SparkSession.builder()
                .appName("Google Play Store Analysis")
                .master("local[*]")  // 使用本地模式
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.executor.memory", "2g")
                .config("spark.executor.cores", "2")
                .getOrCreate();
        
        // 设置日志级别
        spark.sparkContext().setLogLevel("WARN");
        
        logger.info("Spark会话初始化完成");
    }
    
    /**
     * 从HDFS加载原始数据
     */
    public void loadData() {
        logger.info("从HDFS加载数据...");
        
        try {
            rawData = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "true")
                    .csv("hdfs://su1:8020/bigdata/playstore/Google-Playstore.csv");
            
            logger.info("原始数据加载完成，记录数: {}", rawData.count());
            rawData.printSchema();
            
        } catch (Exception e) {
            logger.warn("从HDFS加载失败，尝试从本地加载...");
            // 如果HDFS不可用，从本地加载
            rawData = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "true")
                    .csv("data/Google-Playstore.csv");
            
            logger.info("本地数据加载完成，记录数: {}", rawData.count());
        }
    }
    
    /**
     * 数据预处理
     */
    public void preprocessData() {
        logger.info("开始数据预处理...");
        
        // 1. 删除完全重复的行
        long originalCount = rawData.count();
        Dataset<Row> distinctRaw = rawData.distinct();
        long afterDeduplication = distinctRaw.count();
        logger.info("原始数据量: {}, 去重后数据量: {}", originalCount, afterDeduplication);
        
        // 2. 基于App Id删除重复应用
        Dataset<Row> distinctApps = distinctRaw.dropDuplicates("App Id");
        logger.info("基于App Id去重后数据量: {}", distinctApps.count());
        
        // 3. 删除非必要字段
        Dataset<Row> df = distinctApps.drop(
                "Developer Website", "Developer Email", "Privacy Policy", "Scraped Time"
        );
        
        // 4. 字段异常值处理及格式转换
        
        // Category字段处理 - 过滤无效类别
        Dataset<Row> filteredDf = df.filter(not(col("Category").isin("1.9", "UNKNOWN")));
        
        // Rating字段处理
        Dataset<Row> ratingDf = filteredDf
                .withColumn("Rating", 
                        when(col("Rating").isNull(), 0.0)
                                .otherwise(col("Rating").cast("double")))
                .filter(col("Rating").between(0, 5));
        
        // Rating Count字段处理
        Dataset<Row> reviewDf = ratingDf
                .withColumn("Rating Count", 
                        when(col("Rating Count").isNull(), 0)
                                .otherwise(col("Rating Count")))
                .withColumn("Rating Count", col("Rating Count").cast("int"));
        
        // Installs字段处理（统一为数字）
        Dataset<Row> installDf = reviewDf
                .withColumn("Installs", 
                        regexp_replace(col("Installs"), "[^0-9]", ""))
                .withColumn("Installs", 
                        when(col("Installs").equalTo(""), 0)
                                .otherwise(col("Installs").cast("long")));
        
        // Free/Ad Supported/In App Purchases字段处理
        Dataset<Row> boolDf = installDf
                .withColumn("Free", col("Free").cast("boolean"))
                .withColumn("Ad Supported", col("Ad Supported").cast("boolean"))
                .withColumn("In App Purchases", col("In App Purchases").cast("boolean"));
        
        // 价格字段处理
        Dataset<Row> priceDf = boolDf
                .withColumn("Price", 
                        when(col("Free").equalTo(true), 0.0)
                                .otherwise(regexp_replace(col("Price"), "[^0-9.]", "")))
                .withColumn("Price", col("Price").cast("double"));
        
        // 日期字段格式化
        cleanedData = priceDf
                .withColumn("Released", to_date(col("Released"), "MMM dd, yyyy"))
                .withColumn("Last Updated", to_date(col("Last Updated"), "MMM dd, yyyy"));
        
        // 保存清洗后的数据
        try {
            cleanedData.write()
                    .option("header", "true")
                    .mode("overwrite")
                    .csv("hdfs://su1:8020/bigdata/output/cleaned_playstore_data");
            logger.info("清洗后的数据已保存到HDFS");
        } catch (Exception e) {
            logger.warn("保存到HDFS失败，保存到本地: {}", e.getMessage());
            cleanedData.write()
                    .option("header", "true")
                    .mode("overwrite")
                    .csv("output/cleaned_playstore_data");
        }
        
        logger.info("数据预处理完成，最终数据量: {}", cleanedData.count());
        
        // 验证最终数据结构
        logger.info("=== 最终数据摘要 ===");
        cleanedData.printSchema();
        cleanedData.show(5);
    }
    
    /**
     * 执行数据分析
     */
    public void performAnalysis() {
        logger.info("开始数据分析...");
        
        try {
            // 1. 按类别分组，统计各类别的App数量
            analyzeAppsByCategory();
            
            // 2. 评分分布分析
            analyzeRatingDistribution();
            
            // 3. 评论数分布分析
            analyzeReviewsDistribution();
            
            // 4. 安装量分布分析
            analyzeInstallsDistribution();
            
            // 5. 安装量超过1亿的App
            analyzeTopInstalls();
            
            // 6. 每个类别中安装量前5的App
            analyzeTop5InEachCategory();
            
            // 7. 免费App与付费App对比
            analyzeFreeVsPaid();
            
            // 8. 付费App价格分析
            analyzePaidAppPricing();
            
            // 9. 评论数与安装量关系
            analyzeReviewsInstallsRelation();
            
            // 10. 评分与用户参与度关系
            analyzeRatingEngagement();

            // 11. 各类别平均评分分析
            analyzeAvgRatingByCategory();

            // 12. 生成总体统计报告
            generateSummaryReport();

            logger.info("数据分析完成");
            
        } catch (Exception e) {
            logger.error("数据分析过程中发生错误", e);
            throw e;
        }
    }
    
    /**
     * 关闭Spark会话
     */
    public void shutdown() {
        if (spark != null) {
            spark.stop();
            logger.info("Spark会话已关闭");
        }
    }
    
    /**
     * 分析各类别App数量
     */
    private void analyzeAppsByCategory() {
        logger.info("分析各类别App数量...");

        Dataset<Row> categoryCount = cleanedData.groupBy("Category")
                .count()
                .sort(col("count").desc());

        saveAnalysisResult(categoryCount, "category_count");
        categoryCount.show(20);
    }

    /**
     * 分析评分分布
     */
    private void analyzeRatingDistribution() {
        logger.info("分析评分分布...");

        Dataset<Row> ratingBins = cleanedData.withColumn("RatingBin",
                when(col("Rating").geq(4.5), "[4.5, 5]")
                        .when(col("Rating").geq(4.0), "[4.0, 4.5)")
                        .when(col("Rating").geq(3.5), "[3.5, 4.0)")
                        .when(col("Rating").geq(3.0), "[3.0, 3.5)")
                        .otherwise("[0, 3.0)")
        );

        Dataset<Row> ratingDistrib = ratingBins.groupBy("RatingBin")
                .count()
                .sort(desc("RatingBin"));

        saveAnalysisResult(ratingDistrib, "rating_distribution");
        ratingDistrib.show();
    }

    /**
     * 分析评论数分布
     */
    private void analyzeReviewsDistribution() {
        logger.info("分析评论数分布...");

        Dataset<Row> reviewBins = cleanedData.withColumn("ReviewBin",
                when(col("Rating Count").geq(1000000), "1M+")
                        .when(col("Rating Count").geq(10000), "10K+")
                        .when(col("Rating Count").geq(100), "100+")
                        .when(col("Rating Count").gt(0), "0+")
                        .otherwise("0")
        );

        Dataset<Row> reviewsDistrib = reviewBins.groupBy("ReviewBin")
                .count()
                .sort(desc("ReviewBin"));

        saveAnalysisResult(reviewsDistrib, "reviews_distrib");
        reviewsDistrib.show();
    }

    /**
     * 分析安装量分布
     */
    private void analyzeInstallsDistribution() {
        logger.info("分析安装量分布...");

        Dataset<Row> installBins = cleanedData.withColumn("InstallBin",
                when(col("Installs").geq(100000000L), "100M+")
                        .when(col("Installs").geq(1000000L), "1M+")
                        .when(col("Installs").geq(100000L), "100K+")
                        .when(col("Installs").geq(100L), "100+")
                        .when(col("Installs").gt(0L), "0+")
                        .otherwise("0")
        );

        Dataset<Row> installsDistrib = installBins.groupBy("InstallBin")
                .count()
                .sort(desc("InstallBin"));

        saveAnalysisResult(installsDistrib, "installs_distrib");
        installsDistrib.show();
    }

    /**
     * 分析安装量超过1亿的App
     */
    private void analyzeTopInstalls() {
        logger.info("分析安装量超过1亿的App...");

        Dataset<Row> topInstalls = cleanedData
                .select("App Name", "Installs")
                .filter(col("Installs").geq(100000000L))
                .sort(desc("Installs"));

        saveAnalysisResult(topInstalls, "top_apps");
        topInstalls.show(50);
    }

    /**
     * 分析每个类别中安装量前5的App
     */
    private void analyzeTop5InEachCategory() {
        logger.info("分析每个类别中安装量前5的App...");

        WindowSpec windowSpec = Window.partitionBy("Category").orderBy(col("Installs").desc());
        Dataset<Row> top5Df = cleanedData
                .withColumn("rank", row_number().over(windowSpec))
                .filter(col("rank").leq(5))
                .select("Category", "App Name", "Installs", "rank");

        saveAnalysisResult(top5Df, "top_5_install_each_category");
        top5Df.show(100);
    }

    /**
     * 分析免费App与付费App对比
     */
    private void analyzeFreeVsPaid() {
        logger.info("分析免费App与付费App对比...");

        Dataset<Row> freeVsPaid = cleanedData.groupBy("Free")
                .agg(
                        round(avg("Rating"), 2).alias("AvgRating"),
                        sum("Rating Count").alias("TotalReviews"),
                        sum("Installs").alias("TotalInstalls")
                )
                .withColumn("Type", when(col("Free").equalTo(true), "Free").otherwise("Paid"))
                .select("Type", "AvgRating", "TotalReviews", "TotalInstalls");

        saveAnalysisResult(freeVsPaid, "free_vs_paid");
        freeVsPaid.show();
    }

    /**
     * 分析付费App价格
     */
    private void analyzePaidAppPricing() {
        logger.info("分析付费App价格...");

        Dataset<Row> priceAnalysis = cleanedData
                .filter(col("Free").equalTo(false))
                .groupBy("Price")
                .agg(
                        sum("Rating Count").alias("TotalReviews"),
                        sum("Installs").alias("TotalInstalls")
                )
                .sort("Price");

        saveAnalysisResult(priceAnalysis, "price_reviews_installs");
        priceAnalysis.show(50);
    }

    /**
     * 分析评论数与安装量关系
     */
    private void analyzeReviewsInstallsRelation() {
        logger.info("分析评论数与安装量关系...");

        Dataset<Row> reviewsInstalls = cleanedData
                .groupBy("Rating Count")
                .agg(sum("Installs").alias("TotalInstalls"))
                .sort(col("Rating Count"));

        saveAnalysisResult(reviewsInstalls, "reviews_installs");
        reviewsInstalls.show(50);
    }

    /**
     * 分析评分与用户参与度关系
     */
    private void analyzeRatingEngagement() {
        logger.info("分析评分与用户参与度关系...");

        Dataset<Row> ratingEngagement = cleanedData
                .groupBy("Rating")
                .agg(
                        sum("Rating Count").alias("TotalReviews"),
                        sum("Installs").alias("TotalInstalls")
                )
                .sort("Rating");

        saveAnalysisResult(ratingEngagement, "rating_reviews_installs");
        ratingEngagement.show();
    }

    /**
     * 分析各类别平均评分
     */
    private void analyzeAvgRatingByCategory() {
        logger.info("分析各类别平均评分...");

        Dataset<Row> avgRatingByCategory = cleanedData
                .groupBy("Category")
                .agg(
                        round(avg("Rating"), 2).alias("AvgRating"),
                        count("*").alias("AppCount"),
                        sum("Rating Count").alias("TotalReviews")
                )
                .sort(desc("AvgRating"));

        saveAnalysisResult(avgRatingByCategory, "avg_rating_by_category");
        avgRatingByCategory.show(20);
    }

    /**
     * 生成总体统计报告
     */
    private void generateSummaryReport() {
        logger.info("生成总体统计报告...");

        long totalRecords = cleanedData.count();
        long totalCategories = cleanedData.select("Category").distinct().count();
        double avgRating = cleanedData.agg(avg("Rating")).first().getDouble(0);
        long totalInstalls = cleanedData.agg(sum("Installs")).first().getLong(0);

        // 创建汇总数据
        Dataset<Row> summaryData = spark.createDataFrame(
                java.util.Arrays.asList(
                        org.apache.spark.sql.RowFactory.create(
                                totalRecords,
                                totalRecords, // cleaned_records 与 total_records 相同
                                totalCategories,
                                Math.round(avgRating * 100.0) / 100.0,
                                totalInstalls
                        )
                ),
                org.apache.spark.sql.types.DataTypes.createStructType(
                        new org.apache.spark.sql.types.StructField[]{
                                org.apache.spark.sql.types.DataTypes.createStructField("total_records", org.apache.spark.sql.types.DataTypes.LongType, false),
                                org.apache.spark.sql.types.DataTypes.createStructField("cleaned_records", org.apache.spark.sql.types.DataTypes.LongType, false),
                                org.apache.spark.sql.types.DataTypes.createStructField("total_categories", org.apache.spark.sql.types.DataTypes.LongType, false),
                                org.apache.spark.sql.types.DataTypes.createStructField("avg_rating", org.apache.spark.sql.types.DataTypes.DoubleType, false),
                                org.apache.spark.sql.types.DataTypes.createStructField("total_installs", org.apache.spark.sql.types.DataTypes.LongType, false)
                        }
                )
        );

        saveAnalysisResult(summaryData, "summary_report");
        summaryData.show();
    }

    /**
     * 保存分析结果
     */
    private void saveAnalysisResult(Dataset<Row> dataset, String fileName) {
        try {
            dataset.write()
                    .option("header", "true")
                    .mode("overwrite")
                    .csv("hdfs://su1:8020/bigdata/results/" + fileName + ".csv");
            logger.info("分析结果已保存到HDFS: {}", fileName);
        } catch (Exception e) {
            logger.warn("保存到HDFS失败，保存到本地: {}", e.getMessage());
            dataset.write()
                    .option("header", "true")
                    .mode("overwrite")
                    .csv("results/" + fileName + ".csv");
        }
    }

    // Getter方法供测试使用
    public SparkSession getSparkSession() {
        return spark;
    }

    public Dataset<Row> getCleanedData() {
        return cleanedData;
    }
}
