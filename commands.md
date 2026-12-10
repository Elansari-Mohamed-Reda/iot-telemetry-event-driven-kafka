# Commandes Kafka utiles

```powershell
docker compose up -d
```

Lister les topics :

```powershell
docker exec -it telemetry-broker kafka-topics --bootstrap-server broker:9092 --list
```

Consommer les mesures brutes :

```powershell
docker exec -it telemetry-broker kafka-console-consumer --bootstrap-server broker:9092 ^
  --topic telemetry-in --property print.key=true --property print.value=true
```

Consommer les fenetres de temperature :

```powershell
docker exec -it telemetry-broker kafka-console-consumer --bootstrap-server broker:9092 ^
  --topic telemetry-analytics --property print.key=true --property print.value=true
```

Arreter l'infrastructure :

```powershell
docker compose down
```
