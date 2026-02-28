# celery_app.py - Celery 配置
from celery import Celery
from celery.schedules import crontab
import time
import requests

# 创建 Celery 实例
app = Celery(
    "tasks", broker="redis://localhost:6379/0", backend="redis://localhost:6379/1"
)

# 配置
app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="Asia/Shanghai",
    enable_utc=True,
)


# ========== 示例 1: 发送邮件 ==========
@app.task(bind=True, max_retries=3)
def send_email(self, to_email, subject, content):
    """异步发送邮件"""
    try:
        # 模拟发送邮件
        print(f"发送邮件到 {to_email}")
        print(f"主题: {subject}")
        time.sleep(2)  # 模拟网络延迟

        # 实际项目中会使用 SMTP 或邮件服务 API
        # send_smtp_email(to_email, subject, content)

        return {"status": "success", "to": to_email}
    except Exception as exc:
        # 失败后重试，每次间隔递增
        raise self.retry(exc=exc, countdown=60 * (self.request.retries + 1))


# ========== 示例 2: 图片处理 ==========
@app.task
def process_image(image_path, operations):
    """处理上传的图片"""
    print(f"处理图片: {image_path}")

    # 模拟图片处理操作
    for op in operations:
        if op == "compress":
            print("压缩图片...")
            time.sleep(1)
        elif op == "thumbnail":
            print("生成缩略图...")
            time.sleep(1)
        elif op == "watermark":
            print("添加水印...")
            time.sleep(1)

    return {"status": "completed", "path": f"{image_path}_processed"}


# ========== 示例 3: 数据报表生成 ==========
@app.task
def generate_report(user_id, report_type, date_range):
    """生成用户报表"""
    print(f"为用户 {user_id} 生成 {report_type} 报表")

    # 模拟数据查询和报表生成
    time.sleep(5)

    report_data = {
        "user_id": user_id,
        "type": report_type,
        "date_range": date_range,
        "total_sales": 125000,
        "order_count": 350,
    }

    # 保存报表
    report_path = f"/reports/{user_id}_{report_type}_{date_range}.pdf"
    print(f"报表已保存: {report_path}")

    return report_data


# ========== 示例 4: 链式任务 ==========
@app.task
def download_data(url):
    """下载数据"""
    print(f"下载数据: {url}")
    time.sleep(2)
    return {"data": "raw_data", "size": 1024}


@app.task
def parse_data(download_result):
    """解析数据"""
    print(f"解析数据，大小: {download_result['size']}")
    time.sleep(1)
    return {"parsed": True, "records": 100}


@app.task
def save_to_db(parse_result):
    """保存到数据库"""
    print(f"保存 {parse_result['records']} 条记录到数据库")
    time.sleep(1)
    return {"saved": True}


@app.task
def aggregate_user_results(results):
    """汇总批量用户处理结果，用于 chord 回调。"""
    processed = 0
    user_ids = []
    for item in results:
        if item.get("processed"):
            processed += 1
        user_ids.append(item.get("user_id"))
    return {
        "processed_count": processed,
        "user_ids": user_ids,
    }


# ========== 示例 5: 批量任务 ==========
@app.task
def process_user_data(user_id):
    """处理单个用户数据"""
    print(f"处理用户 {user_id} 的数据")
    time.sleep(1)
    return {"user_id": user_id, "processed": True}


def batch_process_users(user_ids):
    """批量处理用户数据"""
    from celery import group

    # 创建任务组，并行执行
    job = group(process_user_data.s(uid) for uid in user_ids)
    result = job.apply_async()
    return result


# ========== 示例 6: 定时任务配置 ==========
app.conf.beat_schedule = {
    # 每天凌晨 2 点执行数据备份
    "backup-database-daily": {
        "task": "celery_app.backup_database",
        "schedule": crontab(hour=2, minute=0),
    },
    # 每小时执行一次数据同步
    "sync-data-hourly": {
        "task": "celery_app.sync_external_data",
        "schedule": crontab(minute=0),
    },
    # 每 5 分钟检查系统状态
    "health-check": {
        "task": "celery_app.system_health_check",
        "schedule": 300.0,  # 秒
    },
}


@app.task
def backup_database():
    """备份数据库"""
    print("开始备份数据库...")
    time.sleep(3)
    print("数据库备份完成")
    return {"status": "success", "time": time.time()}


@app.task
def sync_external_data():
    """同步外部数据"""
    print("同步外部数据...")
    time.sleep(2)
    return {"synced": True}


@app.task
def system_health_check():
    """系统健康检查"""
    print("执行健康检查...")
    return {"status": "healthy", "timestamp": time.time()}


# ========== 使用示例 ==========
if __name__ == "__main__":
    # 1. 异步发送邮件
    result = send_email.delay("user@example.com", "欢迎注册", "感谢您的注册！")
    print(f"任务 ID: {result.id}")

    # 2. 处理图片
    process_image.delay("/uploads/photo.jpg", ["compress", "thumbnail"])

    # 3. 生成报表
    generate_report.delay(user_id=123, report_type="sales", date_range="2024-01")

    # 4. 链式任务执行
    from celery import chain

    workflow = chain(
        download_data.s("http://api.example.com/data"), parse_data.s(), save_to_db.s()
    )
    workflow.apply_async()

    # 5. 批量处理
    user_ids = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    batch_result = batch_process_users(user_ids)

    # 获取任务结果
    # result.get(timeout=10)  # 等待任务完成并获取结果

    print("所有任务已提交到队列")
