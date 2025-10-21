package com.bigdata.playstore;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.*;

/**
 * Google Play Store Analysis for YARN execution
 * Usage: spark-submit --class com.bigdata.playstore.YarnPlayStoreAnalysis --master yarn jar_file input_path output_path
 */
public class YarnPlayStoreAnalysis {
    
    public static void main(String[] args) {
        if (args.length != 2) {
            System.err.println("Usage: YarnPlayStoreAnalysis <input_path> <output_path>");
            System.err.println("Example: YarnPlayStoreAnalysis /input /output_playstore");
            System.exit(1);
        }
        
        String inputPath = args[0];
        String outputPath = args[1];
        
        SparkSession spark = null;
        
        try {
            System.out.println("=== Google Play Store Analysis on YARN ===");
            System.out.println("Input Path: " + inputPath);
            System.out.println("Output Path: " + outputPath);
            
            // Create Spark Session for YARN
            spark = SparkSession.builder()
                    .appName("Google Play Store Analysis - YARN Execution")
                    .config("spark.sql.adaptive.enabled", "true")
                    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                    .getOrCreate();
            
            System.out.println("SUCCESS: Spark session created on YARN");
            System.out.println("Application ID: " + spark.sparkContext().applicationId());
            System.out.println("Application Name: " + spark.sparkContext().appName());
            
            // Read data from HDFS input path
            System.out.println("\n=== Reading data from HDFS ===");
            Dataset<Row> rawData = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "true")
                    .csv(inputPath + "/Google-Playstore.csv");
            
            long totalCount = rawData.count();
            System.out.println("SUCCESS: Loaded " + totalCount + " records from " + inputPath);
            
            // Data cleaning
            System.out.println("\n=== Data Cleaning ===");
            Dataset<Row> cleanedData = rawData
                    .filter(col("App").isNotNull())
                    .filter(col("Category").isNotNull())
                    .filter(col("Rating").isNotNull())
                    .filter(col("Rating").between(0, 5));
            
            long cleanedCount = cleanedData.count();
            System.out.println("Cleaned data count: " + cleanedCount);
            
            // Analysis 1: Category Statistics
            System.out.println("\n=== Analysis 1: Category Statistics ===");
            Dataset<Row> categoryStats = cleanedData
                    .groupBy("Category")
                    .agg(
                            count("*").alias("app_count"),
                            avg("Rating").alias("avg_rating"),
                            max("Rating").alias("max_rating"),
                            min("Rating").alias("min_rating")
                    )
                    .orderBy(desc("app_count"));
            
            System.out.println("Top 10 Categories:");
            categoryStats.show(10);
            
            // Save category statistics
            categoryStats.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv(outputPath + "/category_statistics");
            
            // Analysis 2: Rating Distribution
            System.out.println("\n=== Analysis 2: Rating Distribution ===");
            Dataset<Row> ratingDistribution = cleanedData
                    .groupBy("Rating")
                    .count()
                    .orderBy("Rating");
            
            System.out.println("Rating Distribution:");
            ratingDistribution.show();
            
            // Save rating distribution
            ratingDistribution.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv(outputPath + "/rating_distribution");
            
            // Analysis 3: Free vs Paid Apps
            System.out.println("\n=== Analysis 3: Free vs Paid Apps ===");
            Dataset<Row> freeVsPaid = cleanedData
                    .groupBy("Free")
                    .agg(
                            count("*").alias("total_apps"),
                            avg("Rating").alias("avg_rating"),
                            sum("Installs").alias("total_installs")
                    )
                    .withColumn("app_type", 
                            when(col("Free").equalTo(true), "Free")
                            .otherwise("Paid"));
            
            System.out.println("Free vs Paid Analysis:");
            freeVsPaid.show();
            
            // Save free vs paid analysis
            freeVsPaid.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv(outputPath + "/free_vs_paid");
            
            // Analysis 4: Top Apps by Category
            System.out.println("\n=== Analysis 4: Top Apps by Category ===");
            Dataset<Row> topAppsByCategory = cleanedData
                    .select("Category", "App", "Rating", "Installs")
                    .filter(col("Installs").gt(1000000))
                    .orderBy(desc("Installs"))
                    .limit(50);
            
            System.out.println("Top 20 Apps by Installs:");
            topAppsByCategory.show(20);
            
            // Save top apps
            topAppsByCategory.coalesce(1)
                    .write()
                    .mode("overwrite")
                    .option("header", "true")
                    .csv(outputPath + "/top_apps");
            
            // Create summary report
            System.out.println("\n=== Creating Summary Report ===");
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
                    .csv(outputPath + "/summary_report");
            
            System.out.println("\n=== Analysis Complete ===");
            System.out.println("Results saved to: " + outputPath);
            System.out.println("- Category Statistics: " + outputPath + "/category_statistics");
            System.out.println("- Rating Distribution: " + outputPath + "/rating_distribution");
            System.out.println("- Free vs Paid: " + outputPath + "/free_vs_paid");
            System.out.println("- Top Apps: " + outputPath + "/top_apps");
            System.out.println("- Summary Report: " + outputPath + "/summary_report");
            
        } catch (Exception e) {
            System.err.println("ERROR: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        } finally {
            if (spark != null) {
                spark.stop();
                System.out.println("Spark session closed");
            }
        }
    }
}
