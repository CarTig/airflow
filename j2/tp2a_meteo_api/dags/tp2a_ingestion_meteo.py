from datetime import datetime
import json
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

CITIES = [
    {"name": "Paris",     "latitude": 48.8566, "longitude": 2.3522},
    {"name": "Lyon",      "latitude": 45.7640, "longitude": 4.8357},
    {"name": "Marseille", "latitude": 43.2965, "longitude": 5.3698},
    {"name": "Bordeaux",  "latitude": 44.8378, "longitude": -0.5792},
]

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_raw_data(**context):
    """Appelle l'API Open-Meteo pour chaque ville et stocke les réponses brutes."""
    raw_responses = {}

    for city in CITIES:
        params = {
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "current_weather": True,
            "hourly": "temperature_2m,relativehumidity_2m,precipitation,apparent_temperature",
            "timezone": "Europe/Paris",
            "forecast_days": 1,
        }
        response = requests.get(OPEN_METEO_URL, params=params, timeout=10)
        response.raise_for_status()
        raw_responses[city["name"]] = response.json()
        print(f"[{city['name']}] Réponse reçue — status {response.status_code}")

    context["ti"].xcom_push(key="raw_meteo", value=raw_responses)
    print(f"Données brutes récupérées pour {len(raw_responses)} villes.")


def transform_data(**context):
    """
    Extrait les champs utiles depuis les réponses brutes.

    Champs retenus pour la table cible :
      - city_name         : identifiant métier de la ville
      - latitude/longitude: coordonnées (utiles pour jointures géographiques)
      - datetime_utc      : horodatage de la mesure courante (clé temporelle)
      - temperature_c     : température en °C (indicateur météo principal)
      - apparent_temp_c   : ressenti — plus parlant que la température sèche
      - windspeed_kmh     : vitesse du vent en km/h
      - wind_direction_deg: direction du vent (complète windspeed)
      - weathercode       : code WMO (permet de catégoriser le temps sans texte)
      - humidity_pct      : humidité relative — pertinente pour agriculture/énergie
      - precipitation_mm  : précipitations — même usage
    """
    raw_responses = context["ti"].xcom_pull(key="raw_meteo", task_ids="fetch_raw_data")
    records = []

    for city_name, data in raw_responses.items():
        current = data["current_weather"]
        current_time = current["time"]

        # L'API renvoie des séries horaires ; on récupère l'index de l'heure courante.
        hourly_times = data["hourly"]["time"]
        try:
            idx = hourly_times.index(current_time)
        except ValueError:
            idx = 0

        record = {
            "city_name": city_name,
            "latitude": data["latitude"],
            "longitude": data["longitude"],
            "datetime_utc": current_time,
            "temperature_c": current["temperature"],
            "apparent_temp_c": data["hourly"]["apparent_temperature"][idx],
            "windspeed_kmh": current["windspeed"],
            "wind_direction_deg": current["winddirection"],
            "weathercode": current["weathercode"],
            "humidity_pct": data["hourly"]["relativehumidity_2m"][idx],
            "precipitation_mm": data["hourly"]["precipitation"][idx],
        }
        records.append(record)

    context["ti"].xcom_push(key="meteo_records", value=records)
    print(f"{len(records)} enregistrements transformés.")


def preview_data(**context):
    """Affiche un aperçu des données prêtes pour le chargement."""
    records = context["ti"].xcom_pull(key="meteo_records", task_ids="transform_data")

    print("=" * 60)
    print("APERÇU DES DONNÉES PRÉPARÉES")
    print("=" * 60)
    for record in records:
        print(json.dumps(record, indent=2, ensure_ascii=False))
        print("-" * 40)

    print(f"\nTotal : {len(records)} lignes prêtes pour insertion.")
    print("Colonnes :", list(records[0].keys()) if records else [])


with DAG(
    dag_id="tp2a_ingestion_meteo_open_meteo",
    description="Ingestion API Open-Meteo : récupération et transformation météo pour 4 villes",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["tp2a", "meteo", "api", "etl"],
) as dag:

    fetch = PythonOperator(
        task_id="fetch_raw_data",
        python_callable=fetch_raw_data,
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    preview = PythonOperator(
        task_id="preview_data",
        python_callable=preview_data,
    )

    fetch >> transform >> preview
