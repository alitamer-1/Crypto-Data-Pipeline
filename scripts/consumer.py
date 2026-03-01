import json
from kafka import KafkaConsumer
from sqlalchemy import create_engine, String, Float, DateTime, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from datetime import datetime
import os
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL not found in .env file!")

class Base(DeclarativeBase):
    pass

class BitcoinPrice(Base):
    __tablename__ = "bitcoin_prices"
    id: Mapped[int] = mapped_column(primary_key = True, autoincrement = True)
    symbol: Mapped[str] = mapped_column(String(20))
    price: Mapped[float] = mapped_column(Float)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=func.now())

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base.metadata.create_all(bind=engine)

consumer = KafkaConsumer("crypto_prices",
                         bootstrap_servers=["127.0.0.1:9092"],
                         auto_offset_reset="earliest",
                         group_id='my-group',
                         value_deserializer=lambda v: json.loads(v.decode("utf-8")))
print("Consumer (SQLAlchemy 2.0 Mapped) is active. Processing stream...")

try:
    with SessionLocal() as session:
        for message in consumer:
            data = message.value

            new_entry = BitcoinPrice(symbol=data["symbol"],
                                     price=data["price"],
                                     created_at=datetime.fromtimestamp(data["timestamp"]))
            session.add(new_entry)
            session.commit()
            print(f"Stored in Database: {data["symbol"]} - {data["price"]}")
except Exception as e:
    print(f"An error occured: {e}")
