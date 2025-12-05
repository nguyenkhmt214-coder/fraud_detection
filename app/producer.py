import json
import time
import random
from confluent_kafka import Producer
from faker import Faker

fake = Faker()

def gen_dirty_data():
    # 80% là data sạch, 20% là data dơ
    is_dirty = random.random() < 0.2
    
    record = {
        "trans_id": fake.uuid4(),
        "cc_num": fake.credit_card_number(),
        "merchant": fake.company(),
        "event_ts": fake.date_time_this_year().isoformat(),
        "city": fake.city()
    }

    if is_dirty:
        # Case 1: Amount bị None
        if random.random() < 0.5:
            record["amount"] = None 
        # Case 2: Amount bị dính chữ (String)
        else:
            record["amount"] = "INVALID_AMT"
    else:
        # Data sạch
        record["amount"] = round(random.uniform(10, 5000), 2)

    return record

def run_producer():
    producer = Producer({'bootstrap.servers': 'kafka:9092'})
    print("🔥 Producer started (Sending DIRTY data)...")

    while True:
        data = gen_dirty_data()
        producer.produce("transactions", json.dumps(data).encode("utf-8"))
        producer.poll(0)
        time.sleep(1) # 1 giây 1 tin

if __name__ == "__main__":
    time.sleep(15) # Đợi Kafka khởi động
    run_producer()
