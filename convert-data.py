#!/usr/bin/env python3
"""
CSV数据转换脚本
将results目录下的CSV文件转换为JavaScript数据文件供可视化使用
"""

import csv
import json
import os
from datetime import datetime

def read_csv_file(filepath):
    """读取单个CSV文件"""
    data = []
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                data.append(row)
        return data
    except Exception as e:
        print(f"❌ 读取失败: {filepath} - {e}")
        return []

def read_csv_files():
    """读取所有CSV文件"""
    results_dir = "results/processed"
    data = {}

    # 读取各个CSV文件
    files = {
        'summary': 'summary_report.csv',
        'category_count': 'category_count.csv',
        'rating_distribution': 'rating_distribution.csv',
        'free_vs_paid': 'free_vs_paid.csv',
        'top_apps': 'top_apps.csv',
        'avg_rating_by_category': 'avg_rating_by_category.csv',
        'reviews_distribution': 'reviews_distrib.csv',
        'installs_distribution': 'installs_distrib.csv',
        'top_5_each_category': 'top_5_install_each_category.csv',
        'paid_app_pricing': 'price_reviews_installs.csv',
        'reviews_installs_relation': 'reviews_installs.csv',
        'rating_engagement': 'rating_reviews_installs.csv'
    }

    for key, filename in files.items():
        filepath = os.path.join(results_dir, filename)
        if os.path.exists(filepath):
            csv_data = read_csv_file(filepath)
            if csv_data:
                data[key] = csv_data
                print(f"✅ 成功读取: {filename} ({len(csv_data)} 行)")
        else:
            print(f"⚠️  文件不存在: {filename}")

    return data

def process_summary_data(data):
    """处理总体统计数据"""
    if not data:
        return {}

    row = data[0]
    return {
        'totalRecords': int(row['total_records']),
        'cleanedRecords': int(row['cleaned_records']),
        'analysisTime': row['analysis_time']
    }


def process_category_data(data, top_n=10):
    """处理类别分布数据"""
    if not data:
        return []

    # 英文到中文的类别映射
    category_mapping = {
        'Education': '教育',
        'Music & Audio': '音乐音频',
        'Business': '商务办公',
        'Tools': '工具',
        'Entertainment': '娱乐',
        'Lifestyle': '生活方式',
        'Books & Reference': '图书参考',
        'Personalization': '个性化',
        'Health & Fitness': '健康健身',
        'Productivity': '效率办公',
        'Shopping': '购物',
        'Food & Drink': '美食佳饮',
        'Travel & Local': '旅游本地',
        'Finance': '金融理财',
        'Arcade': '街机游戏',
        'Puzzle': '益智游戏',
        'Casual': '休闲游戏',
        'Communication': '通讯社交',
        'Sports': '体育运动',
        'Social': '社交网络',
        'News & Magazines': '新闻杂志',
        'Photography': '摄影摄像',
        'Medical': '医疗',
        'Action': '动作游戏',
        'Maps & Navigation': '地图导航',
        'Adventure': '冒险游戏',
        'Simulation': '模拟游戏',
        'Educational': '教育游戏',
        'Art & Design': '艺术设计',
        'Auto & Vehicles': '汽车交通',
        'House & Home': '房屋家居',
        'Video Players & Editors': '视频播放',
        'Events': '活动票务',
        'Beauty': '美容美妆',
        'Trivia': '问答游戏',
        'Board': '棋牌游戏',
        'Racing': '竞速游戏',
        'Role Playing': '角色扮演',
        'Word': '文字游戏',
        'Strategy': '策略游戏',
        'Card': '卡牌游戏',
        'Weather': '天气',
        'Dating': '约会交友',
        'Libraries & Demo': '库和演示',
        'Casino': '博彩游戏',
        'Music': '音乐',
        'Parenting': '育儿亲子',
        'Comics': '漫画'
    }

    # 取前N个类别并转换为中文
    result = []
    for row in data[:top_n]:
        english_name = row['Category']
        chinese_name = category_mapping.get(english_name, english_name)
        result.append({
            'name': chinese_name,
            'count': int(row['count'])
        })
    return result


def process_rating_distribution(data):
    """处理评分分布数据，合并为区间"""
    if not data:
        return []

    # 定义评分区间
    ranges = {
        '[4.5-5.0]': (4.5, 5.0),
        '[4.0-4.4]': (4.0, 4.4),
        '[3.5-3.9]': (3.5, 3.9),
        '[3.0-3.4]': (3.0, 3.4),
        '[2.0-2.9]': (2.0, 2.9),
        '[0-1.9]': (0.0, 1.9)
    }

    colors = ['#1dd1a1', '#4ecdc4', '#45b7d1', '#feca57', '#ff9f43', '#ff6b6b']

    result = []
    for i, (range_name, (min_val, max_val)) in enumerate(ranges.items()):
        count = 0
        for row in data:
            rating = float(row['Rating'])
            if min_val <= rating <= max_val:
                count += int(row['count'])

        result.append({
            'range': range_name,
            'count': count,
            'color': colors[i % len(colors)]
        })

    return result

def process_free_vs_paid(data):
    """处理免费vs付费数据"""
    if not data:
        return {}

    result = {}
    total_apps = sum(int(row['total_apps']) for row in data)

    for row in data:
        is_free = row['Free'].lower() == 'true'
        app_type = 'free' if is_free else 'paid'
        count = int(row['total_apps'])

        result[app_type] = {
            'count': count,
            'avgRating': round(float(row['avg_rating']), 2),
            'percentage': round(count / total_apps * 100, 1)
        }

    return result

def process_top_apps(data, top_n=20):
    """处理热门应用数据"""
    if not data:
        return []

    # 英文到中文的类别映射
    category_mapping = {
        'Tools': '工具',
        'Video Players & Editors': '视频播放',
        'Communication': '通讯社交',
        'Travel & Local': '旅游本地',
        'Photography': '摄影摄像',
        'Productivity': '效率办公',
        'Social': '社交网络',
        'Health & Fitness': '健康健身',
        'Personalization': '个性化',
        'Casual': '休闲游戏',
        'Entertainment': '娱乐',
        'News & Magazines': '新闻杂志',
        'Books & Reference': '图书参考',
        'Auto & Vehicles': '汽车交通',
        'Business': '商务办公',
        'Music & Audio': '音乐音频'
    }

    def format_installs(installs):
        """格式化安装量"""
        if installs >= 10000000000:
            return '10B+'
        elif installs >= 5000000000:
            return '5B+'
        elif installs >= 1000000000:
            return '1B+'
        elif installs >= 500000000:
            return '500M+'
        elif installs >= 100000000:
            return '100M+'
        elif installs >= 10000000:
            return '10M+'
        elif installs >= 1000000:
            return '1M+'
        elif installs >= 100000:
            return '100K+'
        elif installs >= 10000:
            return '10K+'
        elif installs >= 1000:
            return '1K+'
        else:
            return str(installs)

    result = []
    for i, row in enumerate(data[:top_n]):
        english_category = row['Category']
        chinese_category = category_mapping.get(english_category, english_category)

        result.append({
            'rank': i + 1,
            'name': row['App Name'],
            'category': chinese_category,
            'installs': format_installs(int(row['Installs'])),
            'rating': float(row['Rating'])
        })
    return result


def process_category_ratings(data, top_n=10):
    """处理类别平均评分数据"""
    if not data:
        return []

    # 英文到中文的类别映射
    category_mapping = {
        'Education': '教育',
        'Music & Audio': '音乐音频',
        'Business': '商务办公',
        'Tools': '工具',
        'Entertainment': '娱乐',
        'Lifestyle': '生活方式',
        'Books & Reference': '图书参考',
        'Personalization': '个性化',
        'Health & Fitness': '健康健身',
        'Productivity': '效率办公',
        'Communication': '通讯社交',
        'Photography': '摄影摄像',
        'Travel & Local': '旅游本地',
        'Social': '社交网络',
        'Shopping': '购物比价',
        'News & Magazines': '新闻杂志',
        'Video Players & Editors': '视频播放',
        'Sports': '体育运动',
        'Finance': '金融理财',
        'Weather': '天气',
        'Food & Drink': '美食佳饮',
        'Maps & Navigation': '地图导航',
        'Dating': '约会交友',
        'Auto & Vehicles': '汽车交通',
        'House & Home': '房屋家居',
        'Parenting': '育儿亲子',
        'Art & Design': '艺术设计',
        'Events': '活动票务',
        'Comics': '漫画',
        'Libraries & Demo': '演示程序',
        'Medical': '医疗健康',
        'Role Playing': '角色扮演',
        'Casino': '博彩游戏',
        'Simulation': '模拟经营',
        'Card': '卡牌游戏',
        'Racing': '竞速游戏',
        'Strategy': '策略游戏',
        'Word': '文字游戏',
        'Arcade': '街机游戏',
        'Action': '动作游戏',
        'Adventure': '冒险游戏',
        'Puzzle': '益智游戏',
        'Casual': '休闲游戏',
        'Sports Games': '体育游戏',
        'Board': '棋类游戏',
        'Trivia': '问答游戏',
        'Educational': '教育游戏',
        'Music': '音乐游戏'
    }

    # 按平均评分排序，取前N个
    sorted_data = sorted(data, key=lambda x: float(x['avg_rating']), reverse=True)

    result = []
    for row in sorted_data[:top_n]:
        english_category = row['Category']
        chinese_category = category_mapping.get(english_category, english_category)

        result.append({
            'category': chinese_category,
            'avgRating': round(float(row['avg_rating']), 2),
            'appCount': int(row['app_count'])
        })
    return result


def process_reviews_distribution(data):
    """处理评论数分布数据"""
    if not data:
        return []

    result = []
    for row in data:
        result.append({
            'reviewBin': row['ReviewBin'],
            'count': int(row['count'])
        })
    return result


def process_installs_distribution(data):
    """处理安装量分布数据"""
    if not data:
        return []

    result = []
    for row in data:
        result.append({
            'installBin': row['InstallBin'],
            'count': int(row['count'])
        })
    return result


def process_top_5_each_category(data):
    """处理每类别前5应用数据"""
    if not data:
        return []

    # 英文到中文的类别映射
    category_mapping = {
        'Education': '教育',
        'Music & Audio': '音乐音频',
        'Business': '商务办公',
        'Tools': '工具',
        'Entertainment': '娱乐',
        'Lifestyle': '生活方式',
        'Books & Reference': '图书参考',
        'Personalization': '个性化',
        'Health & Fitness': '健康健身',
        'Productivity': '效率办公',
        'Communication': '通讯社交',
        'Photography': '摄影摄像',
        'Travel & Local': '旅游本地',
        'Social': '社交网络',
        'Shopping': '购物比价',
        'News & Magazines': '新闻杂志',
        'Video Players & Editors': '视频播放',
        'Sports': '体育运动',
        'Finance': '金融理财',
        'Weather': '天气',
        'Food & Drink': '美食佳饮',
        'Maps & Navigation': '地图导航',
        'Dating': '约会交友',
        'Auto & Vehicles': '汽车交通',
        'House & Home': '房屋家居',
        'Parenting': '育儿亲子',
        'Art & Design': '艺术设计',
        'Events': '活动票务',
        'Comics': '漫画',
        'Libraries & Demo': '演示程序',
        'Medical': '医疗健康'
    }

    result = []
    for row in data:
        english_category = row['Category']
        chinese_category = category_mapping.get(english_category, english_category)

        result.append({
            'category': chinese_category,
            'appName': row['App Name'],
            'installs': int(row['Installs']),
            'rank': int(row['rank'])
        })
    return result


def process_paid_app_pricing(data):
    """处理付费应用价格数据"""
    if not data:
        return []

    result = []
    for row in data:
        result.append({
            'price': float(row['Price']),
            'totalReviews': int(row['TotalReviews']),
            'totalInstalls': int(row['TotalInstalls'])
        })
    return result


def process_reviews_installs_relation(data):
    """处理评论数与安装量关系数据"""
    if not data:
        return []

    result = []
    for row in data:
        result.append({
            'ratingCount': int(row['ratingCount']),
            'totalInstalls': int(row['totalInstalls'])
        })
    return result


def process_rating_engagement(data):
    """处理评分与用户参与度数据"""
    if not data:
        return []

    result = []
    for row in data:
        result.append({
            'rating': float(row['Rating']),
            'totalReviews': int(row['TotalReviews']),
            'totalInstalls': int(row['TotalInstalls'])
        })
    return result

def generate_javascript_file(data):
    """生成JavaScript数据文件"""

    # 处理各种数据
    processed_data = {
        'summary': process_summary_data(data.get('summary', [])),
        'categoryData': process_category_data(data.get('category_count', [])),
        'ratingDistribution': process_rating_distribution(
            data.get('rating_distribution', [])),
        'freeVsPaid': process_free_vs_paid(data.get('free_vs_paid', [])),
        'topApps': process_top_apps(data.get('top_apps', [])),
        'categoryRatings': process_category_ratings(
            data.get('avg_rating_by_category', [])),
        'reviewsDistribution': process_reviews_distribution(
            data.get('reviews_distribution', [])),
        'installsDistribution': process_installs_distribution(
            data.get('installs_distribution', [])),
        'top5EachCategory': process_top_5_each_category(
            data.get('top_5_each_category', [])),
        'paidAppPricing': process_paid_app_pricing(
            data.get('paid_app_pricing', [])),
        'reviewsInstallsRelation': process_reviews_installs_relation(
            data.get('reviews_installs_relation', [])),
        'ratingEngagement': process_rating_engagement(
            data.get('rating_engagement', []))
    }

    # 添加类别总数
    if 'category_count' in data and data['category_count']:
        processed_data['summary']['categories'] = len(data['category_count'])
    
    # 生成JavaScript文件内容
    js_content = f"""// 自动生成的数据文件
// 生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
// 数据来源: results/processed/ 目录下的CSV文件

const realData = {json.dumps(processed_data, indent=2, ensure_ascii=False)};

// 工具函数
function formatInstalls(installs) {{
    if (typeof installs === 'number') {{
        if (installs >= 10000000000) return '10B+';
        if (installs >= 5000000000) return '5B+';
        if (installs >= 1000000000) return '1B+';
        if (installs >= 500000000) return '500M+';
        if (installs >= 100000000) return '100M+';
        if (installs >= 10000000) return '10M+';
        if (installs >= 1000000) return '1M+';
        if (installs >= 100000) return '100K+';
        if (installs >= 10000) return '10K+';
        if (installs >= 1000) return '1K+';
        return installs.toString();
    }}
    return installs;
}}

function formatNumber(num) {{
    if (num >= 1000000) {{
        return (num / 1000000).toFixed(1) + 'M';
    }}
    if (num >= 1000) {{
        return (num / 1000).toFixed(0) + 'K';
    }}
    return num.toLocaleString();
}}

function calculateProcessingTime() {{
    const analysisTime = new Date(realData.summary.analysisTime);
    const now = new Date();
    const diffMinutes = Math.floor((now - analysisTime) / (1000 * 60));
    
    if (diffMinutes < 60) {{
        return `${{diffMinutes}}分钟前`;
    }} else if (diffMinutes < 1440) {{
        return `${{Math.floor(diffMinutes / 60)}}小时前`;
    }} else {{
        return `${{Math.floor(diffMinutes / 1440)}}天前`;
    }}
}}

// 导出数据供HTML页面使用
if (typeof module !== 'undefined' && module.exports) {{
    module.exports = {{ realData, formatInstalls, formatNumber, calculateProcessingTime }};
}}

console.log('📊 数据加载完成:', {{
    '总记录数': realData.summary.totalRecords?.toLocaleString(),
    '清理后记录数': realData.summary.cleanedRecords?.toLocaleString(),
    '类别数量': realData.summary.categories,
    '热门应用数': realData.topApps?.length
}});
"""
    
    return js_content

def main():
    """主函数"""
    print("🚀 开始转换CSV数据为JavaScript格式...")
    print("=" * 50)
    
    # 读取CSV文件
    data = read_csv_files()
    
    if not data:
        print("❌ 没有找到任何CSV文件，请检查results/processed目录")
        return
    
    print("\n📊 处理数据...")
    
    # 生成JavaScript文件
    js_content = generate_javascript_file(data)
    
    # 写入文件
    output_file = "dashboard-data.js"
    with open(output_file, 'w', encoding='utf-8') as f:
        f.write(js_content)
    
    print(f"✅ 成功生成JavaScript数据文件: {output_file}")
    print(f"📁 文件大小: {len(js_content)} 字符")
    print("\n🎯 使用方法:")
    print(f"   在HTML文件中引入: <script src='{output_file}'></script>")
    print("   然后可以使用 realData 对象访问所有数据")

if __name__ == "__main__":
    main()
