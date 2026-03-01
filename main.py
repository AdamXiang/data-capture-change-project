import faker
import psycopg2
from datetime import datetime, timezone
import random


fake = faker.Faker()

from datetime import datetime
import random
# 假設上方已經 import fake 實例，例如: from faker import Faker; fake = Faker()

def generate_transaction() -> dict:
    """
    Generates a synthetic transaction record for testing and simulation purposes.

    This function creates a mock data payload representing a single financial or
    e-commerce transaction. It utilizes the `Faker` and `random` libraries to
    populate realistic randomized data, which is ideal for load testing, data
    pipeline development (e.g., Kafka/Debezium producers), or unit testing.

    Returns:
        dict: A dictionary representing the transaction payload with the following schema:
            - transactionId (str): A unique UUID version 4 string.
            - userId (str): A simulated alphanumeric username.
            - timestamp (datetime.datetime): The exact time of the transaction in UTC.
            - amount (float): The transaction value, uniformly distributed between
              10.00 and 1000.00 (rounded to 2 decimal places).
            - currency (str): The currency code ('USD' or 'GBP').
            - city (str): The simulated city of the transaction origin.
            - country (str): The simulated country of the transaction origin.
            - merchantName (str): The simulated company name of the merchant.
            - paymentMethod (str): The method used ('credit_card', 'debit_card',
              or 'online_transfer').
            - ipAddress (str): A simulated valid IPv4 address.
            - voucherCode (str): An applied promotional code (e.g., 'DISCOUNT10')
              or an empty string if no voucher was used.
            - affiliateId (str): A unique UUID version 4 string representing the affiliate.
    """
    user = fake.simple_profile()

    return {
        "transactionId": fake.uuid4(),
        "userId": user['username'],
        "timestamp": datetime.now(timezone.utc),
        "amount": round(random.uniform(10, 1000), 2),
        "currency": random.choice(['USD', 'GBP']),
        'city': fake.city(),
        "country": fake.country(),
        "merchantName": fake.company(),
        "paymentMethod": random.choice(['credit_card', 'debit_card', 'online_transfer']),
        "ipAddress": fake.ipv4(),
        "voucherCode": random.choice(['', 'DISCOUNT10', '']),
        'affiliateId': fake.uuid4()
    }