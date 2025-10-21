# Google Play Store 大数据分析项目 - 命令集合

## 项目执行命令

 

```bash
cd /home/spark-stand/
sbin/start-all.sh
hdp.sh start
sbin/start-history-server.sh
xcmd jps
#运行结果

[root@su1 spark-stand]# xcmd jps
============= su1 ===============
7617 Worker
8721 HistoryServer
13457 Jps
7506 Master
8583 JobHistoryServer
8073 DataNode
7882 NameNode
8399 NodeManager
============= su2 ===============
4019 ResourceManager
4215 NodeManager
3720 Worker
3835 DataNode
5259 Jps
============= su3 ===============
3409 Worker
3524 DataNode
3737 NodeManager
3644 SecondaryNameNode
4764 Jps

```







```bash
(更新后运行)
# Maven构建
mvn clean package -DskipTests

# PowerShell查看文件
Get-ChildItem target\*.jar | Format-Table Name, Length, LastWriteTime -AutoSize
```


```bash
# 上传文件到集群
scp target\google-playstore-analysis-1.0.0-jar-with-dependencies.jar root@su1:/root/

在hadoop上建立input文件夹把数据集放进去
```


```bash
#清理之前的输出目录
ssh root@su1 "hdfs dfs -rm -r /output3 2>/dev/null || true"

#执行spark分析作业
ssh root@su1 "cd /root && export HADOOP_CONF_DIR=/home/hadoop3/etc/hadoop && /home/spark-stand/bin/spark-submit --class com.bigdata.playstore.ClusterSparkAnalysis --master yarn --deploy-mode client --driver-memory 2g --executor-memory 2g --executor-cores 2 --num-executors 3 google-playstore-analysis-1.0.0-jar-with-dependencies.jar"

#运行指令解释
SSH登录：ssh root@su1
表示以root用户登录到su1主机。
在远程主机上执行的命令用双引号括起来，包含多个步骤：
cd /root：切换到root用户的home目录。
export HADOOP_CONF_DIR=/home/hadoop3/etc/hadoop：设置环境变量HADOOP_CONF_DIR，指向Hadoop的配置文件目录。
然后执行一个spark-submit命令提交一个Spark作业。
spark-submit命令的详细参数：
--class com.bigdata.playstore.ClusterSparkAnalysis：指定要运行的主类。
--master yarn：表示使用YARN作为集群管理器。
--deploy-mode client：部署模式为客户端模式（Driver程序运行在提交作业的机器上，即su1）。
--driver-memory 2g：Driver进程的内存为2GB。
--executor-memory 2g：每个Executor的内存为2GB。
--executor-cores 2：每个Executor使用的核心数为2。
--num-executors 3：启动3个Executor。
google-playstore-analysis-1.0.0-jar-with-dependencies.jar：应用程序的JAR文件。

```



```bash
# 把hadoop上的结果下载到本地results目录


ssh root@su1 "hdfs dfs -getmerge /output3/category_count category_count.csv"
scp root@su1:category_count.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/rating_distribution rating_distribution.csv"
scp root@su1:rating_distribution.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/avg_rating_by_category avg_rating_by_category.csv"
scp root@su1:avg_rating_by_category.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/free_vs_paid free_vs_paid.csv"
scp root@su1:free_vs_paid.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/top_apps top_apps.csv"
scp root@su1:top_apps.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/summary_report summary_report.csv"
scp root@su1:summary_report.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/reviews_distrib reviews_distrib.csv"
scp root@su1:reviews_distrib.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/installs_distrib installs_distrib.csv"
scp root@su1:installs_distrib.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/top_5_install_each_category top_5_install_each_category.csv"
scp root@su1:top_5_install_each_category.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/price_reviews_installs price_reviews_installs.csv"
scp root@su1:price_reviews_installs.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/reviews_installs reviews_installs.csv"
scp root@su1:reviews_installs.csv results\processed\

ssh root@su1 "hdfs dfs -getmerge /output3/rating_reviews_installs rating_reviews_installs.csv"
scp root@su1:rating_reviews_installs.csv results\processed\

```



```bash
#清理集群临时文件
ssh root@su1 "rm -f *.csv"

#运行convert-data.py脚本
生成dashboard-data.js

#双击打开real-data-dashboard.html查看可视化界面

#Hadoop端口
http://su1:9870/

#历史服务器
http://su1:18080/

#spark端口
http://su1:8080/
```

