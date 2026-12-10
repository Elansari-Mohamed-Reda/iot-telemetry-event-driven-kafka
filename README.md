# AP03 - Architecture evenementielle : telemetrie IoT

## Objectif

Adaptation de l'activite pratique n3 (Event Driven Architecture) au domaine de la **telemetrie
IoT**. Le projet conserve la chaine technique du depot de reference :

1. un **supplier** publie des evenements dans Kafka ;
2. un **consumer** journalise et memorise les mesures ;
3. une **Kafka Streams** fonction calcule une moyenne glissante par fenetre de temps ;
4. un endpoint **SSE** diffuse les resultats en temps reel.

## Differences avec la reference (page events)

| Reference | Adaptation |
|---|---|
| `PageEvent` (nom de page, utilisateur, duree) | `SensorReading` (capteur, site, temperature, humidite) |
| Comptage de pages par fenetre de 5 s | Moyenne de temperature par site sur 10 s |
| Analytics via `InteractiveQueryService` | Diffusion par `Sinks.Many` + consumer dedie |
| Topics `T1`, `T6`, `T7` | `telemetry-in`, `telemetry-analytics` |
| Pas de REST de lecture | `/api/telemetry/latest` et `/api/telemetry/analytics` (SSE) |

## Architecture

```text
Supplier (700 ms)
      |
      v
 telemetry-in ──────────────> Consumer (logs + latest store)
      |
      v
Kafka Streams (window 10 s, group by location, average temperature)
      |
      v
 telemetry-analytics ───────> analyticsSink ──> SSE /api/telemetry/analytics
```

## Technologies

- Java 17, Spring Boot 3.5.16, Spring Cloud 2025.0.3
- Spring Cloud Stream, Kafka binder, Kafka Streams binder
- Kafka + Zookeeper (Docker Compose)
- Reactor (SSE)

## Demarrage

1. Lancer Kafka :

```powershell
docker compose up -d
```

2. Lancer l'application :

```powershell
mvn spring-boot:run
```

L'application ecoute sur **http://localhost:8083**.

## Verification

| Action | Requete |
|---|---|
| Etat de sante | `GET http://localhost:8083/actuator/health` |
| Generer une mesure | `GET http://localhost:8083/api/telemetry/generate?location=cold-room` |
| Publier une mesure | `POST http://localhost:8083/api/telemetry` |
| Dernieres mesures | `GET http://localhost:8083/api/telemetry/latest` |
| Flux analytique SSE | `GET http://localhost:8083/api/telemetry/analytics` |

Exemple de POST :

```json
{
  "sensorId": "sensor-7",
  "location": "cold-room",
  "temperature": 7.4,
  "humidity": 62.0,
  "timestamp": "2026-12-08T20:00:00Z"
}
```

Les moyennes apparaissent dans le flux SSE apres la fenetre de 10 secondes.

## Tests

```powershell
mvn test
```

Les 4 tests verifient l'agregation des temperatures, la validation des evenements et la topologie
Kafka Streams avec `TopologyTestDriver` (fenetre, cle de site, moyenne et nombre d'echantillons).
L'execution complete avec un broker reel necessite Kafka (docker compose).

## Limites

Le store d'agregation est materialise dans Kafka Streams ; l'endpoint SSE ne rejoue pas les
fenetres passees. Les topics sont crees automatiquement par le broker.
