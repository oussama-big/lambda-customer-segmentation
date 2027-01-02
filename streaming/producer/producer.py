import argparse
import csv
import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer


def parse_args():
    parser = argparse.ArgumentParser(description="Kafka Producer - Rejeu des événements e-commerce")
    parser.add_argument("--csv", required=True, help="Chemin vers le fichier CSV (ex: data/2019-Oct.csv)")
    parser.add_argument("--bootstrap-server", default="localhost:29092", help="Adresse du broker Kafka")
    parser.add_argument("--topic", default="events", help="Nom du topic Kafka")
    parser.add_argument("--rate", type=float, default=50.0, help="Nombre d'événements par seconde")
    parser.add_argument("--limit", type=int, default=0, help="Nombre max d'événements à envoyer (0 = illimité)")
    return parser.parse_args()


def main():
    args = parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_server,
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    delay = 1.0 / args.rate if args.rate > 0 else 0
    sent_count = 0
    start_time = time.time()

    print(f"Démarrage du producer vers {args.bootstrap_server} (topic='{args.topic}', cadence={args.rate} evt/s)...")

    try:
        with open(args.csv, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                user_id = row.get("user_id")
                if not user_id:
                    continue

                try:
                    price = max(0.0, float(row["price"])) if row.get("price") else 0.0
                except ValueError:
                    price = 0.0

                message = {
                    "event_time": row.get("event_time"),
                    "event_type": row.get("event_type"),
                    "product_id": row.get("product_id"),
                    "category_id": row.get("category_id"),
                    "category_code": row.get("category_code") or None,
                    "brand": row.get("brand") or None,
                    "price": price,
                    "user_id": str(user_id),
                    "user_session": row.get("user_session"),
                    "ingestion_time": datetime.now(timezone.utc).isoformat(),
                }

                # La clé 'user_id' garantit que tous les événements d'un même client vont dans la même partition
                producer.send(args.topic, key=user_id, value=message)
                sent_count += 1

                if sent_count % 100 == 0:
                    print(f"[{sent_count} événements envoyés]")

                if args.limit > 0 and sent_count >= args.limit:
                    break

                if delay > 0:
                    time.sleep(delay)

        producer.flush()
        elapsed = time.time() - start_time
        print(f"Terminé : {sent_count} événements envoyés en {elapsed:.2f}s.")

    except KeyboardInterrupt:
        print("\nArrêt manuel du producer.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()