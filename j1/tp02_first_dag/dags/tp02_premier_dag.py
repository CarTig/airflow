from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator


def extraire_donnees():
    """Simule l'extraction de données depuis une source."""
    print("Extraction des données en cours...")
    print("5 enregistrements récupérés.")


def transformer_donnees():
    """Nettoie et transforme les données extraites."""
    print("Transformation des données en cours...")
    print("Nettoyage des valeurs nulles et normalisation des colonnes.")


def charger_donnees():
    """Charge les données transformées vers la destination finale."""
    print("Chargement des données en cours...")
    print("Données insérées avec succès dans la table cible.")


with DAG(
    dag_id="tp02_pipeline_etl_simple",
    description="Pipeline ETL simple : extraction, transformation et chargement",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["tp02", "etl"],
) as dag:

    extraction = PythonOperator(
        task_id="extraire_donnees",
        python_callable=extraire_donnees,
    )

    transformation = PythonOperator(
        task_id="transformer_donnees",
        python_callable=transformer_donnees,
    )

    chargement = PythonOperator(
        task_id="charger_donnees",
        python_callable=charger_donnees,
    )

    extraction >> transformation >> chargement
