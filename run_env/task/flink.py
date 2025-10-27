# Cell 1: Imports
import os
import json
import math
import smtplib
from email.message import EmailMessage
from pyflink.common import WatermarkStrategy, Configuration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer, KafkaSource
)

def flink ():
    # Cell 2: Environment + JARs (use the JARs that exist in /jars)
    JARS_PATH = "/opt/airflow/jars"

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    env.add_jars(
        f"file://{JARS_PATH}/flink-connector-kafka-1.17.1.jar",
        f"file://{JARS_PATH}/kafka-clients-3.4.0.jar",
    )

    # Cell 3: KafkaSource and run
    BOOTSTRAP_SERVERS = "broker:29092"  # matches docker-compose advertised listeners
    TOPIC = "test.public.weather_data"
    GROUP_ID = "mygroup"

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(TOPIC)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())  # or latest()
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    ds = env.from_source(source, WatermarkStrategy.no_watermarks(), "Kafka Source")


    # Alerts via Email (thay cho Telegram)


    SMTP_HOST = "smtp.gmail.com"          # đổi nếu không dùng Gmail
    SMTP_PORT = 587
    SMTP_USER = "trungkienptit3010@gmail.com"    # email gửi
    SMTP_PASS = "jgbngfskjdncfmpi"       # app password (không dùng mật khẩu thường)

    FROM_EMAIL = SMTP_USER
    TO_EMAILS = ["ditchato1234567@gmail.com"]  # danh sách người nhận

    def send_email(subject: str, body: str, to_addrs=TO_EMAILS):
        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"] = FROM_EMAIL
        msg["To"] = ", ".join(to_addrs)
        msg.set_content(body)

        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as server:
            server.starttls()
            server.login(SMTP_USER, SMTP_PASS)
            server.send_message(msg)

    def process_event(event):
        try:
            temp = event.get("temperature_2m") or event.get("temperature")
            city = event.get("city", "unknown")
            if temp is not None and float(temp) >= 25:  # hạ ngưỡng để dễ test
                subj = "High temperature alert"
                body = f"High temperature at {city}: {temp}°C"
                try:
                    send_email(subj, body)
                    print(f"[EMAIL SENT] {city} temp={temp}")  # log confirm
                except Exception as e:
                    print("[EMAIL ERROR]", e)
        except Exception as e:
            print("[PROCESS ERROR]", e)
        return event


    # Cell: Extract Debezium payload.after -> record phẳng để xử lý

    parsed = ds.map(lambda s: json.loads(s))

    after_stream = (
        parsed
        .filter(lambda e: isinstance(e, dict) and 'payload' in e and e['payload'] and 'after' in e['payload'] and e['payload']['after'])
        .map(lambda e: e['payload']['after'])
        # Chuẩn hoá record: city, date, temperature_2m
        .map(lambda a: {
            "city": a.get("city") or "unknown",
            "date": a.get("date"),
            "temperature_2m": float(a["temperature_2m"]) if a.get("temperature_2m") is not None and not math.isnan(float(a["temperature_2m"])) else None
        })
        .filter(lambda r: r["temperature_2m"] is not None)
    )

    # In nhanh để kiểm tra
    after_stream.map(process_event).print()
    env.execute("Debezium after -> avg temp per city (30s)")