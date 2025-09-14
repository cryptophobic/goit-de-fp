from confluent_kafka.admin import AdminClient, NewTopic

conf = {
    "bootstrap.servers": "77.81.230.104:9092",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "sasl.username": "admin",
    "sasl.password": "VawEzo1ikLtrA8Ug8THa",
}
admin = AdminClient(conf)

topics = [
    NewTopic("cryptophobic_athlete_event_results", num_partitions=3, replication_factor=1,
             config={"retention.ms": "604800000"}),  # 7 днів
    NewTopic("cryptophobic_athlete_enriched_agg", num_partitions=3, replication_factor=1,
             config={"retention.ms": "1209600000"}), # 14 днів
]

fs = admin.create_topics(topics, request_timeout=30)
for t, f in fs.items():
    try:
        f.result()
        print(f"created: {t}")
    except Exception as e:
        print(f"{t}: {e}")   # "already exists" — теж ок
