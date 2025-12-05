# Đây là script chạy batch (giả lập việc retrain model)
import time
print("🤖 Bắt đầu quy trình Retrain Model định kỳ...")
print("📥 Đang kéo data từ MinIO Silver & Postgres...")
time.sleep(2)
print("🧠 Đang training model mới với thuật toán Random Forest...")
time.sleep(3)
print("✅ Model mới v2.0 đã được lưu tại MinIO: s3a://models/fraud_v2.pkl")