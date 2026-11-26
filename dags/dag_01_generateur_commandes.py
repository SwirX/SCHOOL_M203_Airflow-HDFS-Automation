#!/usr/bin/env python3
"""
DAG Airflow 1 : Générateur de commandes clients
Planification : Toutes les 2 minutes ('*/2 * * * *')
Auteur : Ali Bouyakhsass
"""

import sys
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Assurer l'accès au module scripts
sys.path.append("/opt/airflow/scripts")
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "scripts")))

from generateur_commandes import generer_lot_commandes

default_args = {
    "owner": "ali_bouyakhsass",
    "depends_on_past": False,
    "email": ["ali.bouyakhsass@student.ma"],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

def executer_generation_commandes(**context):
    print("=== Démarrage de la tâche de génération de commandes (Intervalle : 2 min) ===")
    csv_file, count = generer_lot_commandes(nombre=10)
    print(f"=== Génération terminée : {count} commandes créées (Fichier : {csv_file}) ===")
    return {"fichier": csv_file, "nombre_commandes": count}

with DAG(
    dag_id="dag_01_generateur_commandes",
    default_args=default_args,
    description="Génération de commandes clients toutes les 2 minutes",
    schedule_interval="*/2 * * * *",
    start_date=datetime(2026, 11, 20),
    catchup=False,
    max_active_runs=1,
    tags=["tp_airflow", "bigdata", "commandes", "2min"]
) as dag:

    tache_generation = PythonOperator(
        task_id="generer_nouvelles_commandes",
        python_callable=executer_generation_commandes,
        provide_context=True
    )

    tache_generation
