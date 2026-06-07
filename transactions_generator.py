import csv
import random
from datetime import date, timedelta


N = 500_000

currencies = ["USD", "EUR", "GBP", "UAH", "MXN"]

products = ["BOOKS", "FOOD", "GAMES", "ELECTRONICS", "CLOTHES"]

start = date(2023, 1, 1)

with open("lab_2/data/transactions/transactions.csv", "w", newline="") as f:
    writer = csv.writer(f)

    writer.writerow(["user_id", "amount", "currency", "date", "product_type"])

    for _ in range(N):
        writer.writerow(
            [
                random.randint(1, 100000),
                round(random.uniform(1, 1000), 2),
                random.choice(currencies),
                start + timedelta(days=random.randint(0, 1000)),
                random.choice(products),
            ]
        )
