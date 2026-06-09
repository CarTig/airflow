# TP 2A - Ingestion API météo

## Objectif

Ce DAG récupère les données météo courantes depuis l'API Open-Meteo pour plusieurs villes françaises, puis transforme les réponses JSON en une structure exploitable pour une future table cible.

## Étapes du DAG

1. `fetch_raw_data` : appelle l'API Open-Meteo pour chaque ville et récupère les réponses JSON brutes.
2. `transform_data` : extrait uniquement les champs utiles pour le besoin métier.
3. `preview_data` : affiche dans les logs un aperçu des données préparées.

## Dépendances

```text
fetch_raw_data -> transform_data -> preview_data



## correction : 
- mieux nommer les task ex data meteo // fetch meteo response