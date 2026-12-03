import json
import os
import random
import time

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer


def main():
    load_dotenv()
    API_KEY = os.getenv("AVIATIONSTACK_API_KEY")
    if not API_KEY:
        raise SystemExit("Missing environment variable: AVIATIONSTACK_API_KEY")
    TOPIC = os.getenv("KAFKA_TOPIC", "aviation.flights")
    BASE_URL = "http://api.aviationstack.com/v1/flights"

    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    # US carriers only, so the limited API quota is spent on flights in scope.
    # The Spark consumer drops their international routes.
    airline_iata_list = os.getenv(
        "AVIATIONSTACK_AIRLINES", "AA,DL,UA,WN,B6,AS,NK,F9,HA,G4"
    ).split(",")

    # Each poll is one API request, so this sets how fast the quota is used up
    poll_seconds = int(os.getenv("AVIATIONSTACK_POLL_SECONDS") or 60)

    while True:
        try:
            # Define parameters
            params = {
                "access_key": API_KEY,
                "airline_iata": random.choice(airline_iata_list),
            }

            # Make the request
            response = requests.get(BASE_URL, params=params)

            # Parse and print the response
            if response.status_code == 200:
                data = response.json()

                if "data" in data:
                    for flight in data["data"]:
                        # Send each flight object as a separate message
                        producer.send(TOPIC, value=flight)

                print(f"Sent {len(data.get('data', []))} flights to Kafka.")
            else:
                print(f"Error: {response.status_code}, {response.text}")

            # Respect API limits (Aviationstack free tier is limited)
            time.sleep(poll_seconds)

        except Exception as e:
            print(f"Error: {e}")
            time.sleep(10)


if __name__ == "__main__":
    main()
