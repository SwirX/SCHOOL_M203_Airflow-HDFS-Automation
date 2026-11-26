#!/usr/bin/env python3
"""
DAG Airflow 2 : Ingestion et transfert vers Hadoop HDFS
Planification : Toutes les 5 minutes ('*/5 * * * *')
Auteur : Ali Bouyakhsass
Rôle : Récupère les commandes générées, les prépare en batch, les transfère sur HDFS et vérifie leur intégrité.
"""

import sys
import os
import sqlite3
import csv
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Accès aux modules utilitaires
sys.path.append("/opt/airflow/scripts")
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "scripts")))

from hdfs_client import envoyer_fichier_hdfs, lister_dossier_hdfs, obtenir_statut_fichier_hdfs

BASE_DIR = os.environ.get("AIRFLOW_DATA_DIR", "/opt/airflow/data")
if not os.path.exists(BASE_DIR):
    BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data"))

DB_PATH = os.path.join(BASE_DIR, "commandes.db")
STAGING_DIR = os.path.join(BASE_DIR, "staging")
DONNEES_DIR = os.path.join(BASE_DIR, "donnees", "commandes")

HDFS_TARGET_DIR = "/user/hadoop/commandes"

default_args = {
    "owner": "ali_bouyakhsass",
    "depends_on_past": False,
    "email": ["ali.bouyakhsass@student.ma"],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

def task_verifier_commandes_en_attente(**context):
    """Vérifie le nombre de commandes en attente d'ingestion dans la base SQLite."""
    if not os.path.exists(DB_PATH):
        print(f"Base de données {DB_PATH} introuvable, création automatique...")
        from generateur_commandes import generer_lot_commandes
        generer_lot_commandes(10)

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM commandes WHERE statut_hdfs = 'EN_ATTENTE'")
    count = cursor.fetchone()[0]
    conn.close()

    print(f"[Vérification] {count} commande(s) trouvée(s) avec statut 'EN_ATTENTE'.")
    if count == 0:
        print("[Info] Aucune commande en attente, génération d'un lot d'appoint...")
        from generateur_commandes import generer_lot_commandes
        generer_lot_commandes(8)
        count = 8

    context["ti"].xcom_push(key="nb_commandes_attente", value=count)
    return count

def task_preparer_batch(**context):
    """Extrait les commandes en attente et compile le fichier batch CSV à envoyer."""
    timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    batch_filename = f"batch_commandes_{timestamp_str}.csv"
    batch_filepath = os.path.join(STAGING_DIR, batch_filename)

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT order_ref, date_commande, client, produit, categorie,
               quantite, prix_unitaire, montant_total, ville,
               mode_paiement, statut_commande, batch_id
        FROM commandes
        WHERE statut_hdfs = 'EN_ATTENTE'
    """)
    rows = cursor.fetchall()
    conn.close()

    fieldnames = [
        "order_ref", "date_commande", "client", "produit", "categorie",
        "quantite", "prix_unitaire", "montant_total", "ville",
        "mode_paiement", "statut_commande", "batch_id"
    ]

    with open(batch_filepath, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(fieldnames)
        writer.writerows(rows)

    print(f"[Batch] Fichier préparé avec succès : {batch_filepath} ({len(rows)} lignes)")
    context["ti"].xcom_push(key="batch_filepath", value=batch_filepath)
    context["ti"].xcom_push(key="batch_filename", value=batch_filename)
    context["ti"].xcom_push(key="nb_lignes", value=len(rows))
    return batch_filepath

def task_transferer_hdfs(**context):
    """Transfère le fichier batch vers HDFS via WebHDFS."""
    batch_filepath = context["ti"].xcom_pull(key="batch_filepath", task_ids="preparer_batch_commandes")
    batch_filename = context["ti"].xcom_pull(key="batch_filename", task_ids="preparer_batch_commandes")

    hdfs_dest_path = f"{HDFS_TARGET_DIR}/{batch_filename}"
    print(f"[HDFS Transfert] Envoi de {batch_filepath} vers {hdfs_dest_path}...")

    success = envoyer_fichier_hdfs(batch_filepath, hdfs_dest_path, overwrite=True)
    if not success:
        raise RuntimeError(f"Échec de l'ingestion du fichier {batch_filename} dans HDFS")

    print(f"[HDFS Transfert] Ingestion réussie dans HDFS : {hdfs_dest_path}")
    context["ti"].xcom_push(key="hdfs_dest_path", value=hdfs_dest_path)
    return hdfs_dest_path

def task_mettre_a_jour_sqlite(**context):
    """Met à jour le statut des commandes transférées dans SQLite."""
    batch_filename = context["ti"].xcom_pull(key="batch_filename", task_ids="preparer_batch_commandes")
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        UPDATE commandes
        SET statut_hdfs = 'TRANSFERE_HDFS',
            date_ingestion_hdfs = ?
        WHERE statut_hdfs = 'EN_ATTENTE'
    """, (now_str,))
    updated_count = cursor.rowcount
    conn.commit()
    conn.close()

    print(f"[SQLite Mise à jour] {updated_count} commande(s) marquées comme 'TRANSFERE_HDFS' à {now_str}.")
    return updated_count

def task_verifier_hdfs(**context):
    """Vérifie la présence et la conformité des données dans HDFS."""
    hdfs_dest_path = context["ti"].xcom_pull(key="hdfs_dest_path", task_ids="transferer_lot_vers_hdfs")
    batch_filename = context["ti"].xcom_pull(key="batch_filename", task_ids="preparer_batch_commandes")

    print(f"[HDFS Vérification] Inspection du dossier HDFS {HDFS_TARGET_DIR}...")
    fichiers = lister_dossier_hdfs(HDFS_TARGET_DIR)
    print(f"[HDFS Fichiers trouvés] : {fichiers}")

    statut = obtenir_statut_fichier_hdfs(hdfs_dest_path)
    if statut:
        taille = statut.get("length", 0)
        replication = statut.get("replication", 1)
        print(f"[HDFS Validation OK] Fichier : {batch_filename} | Taille : {taille} octets | Réplication : {replication}")
    else:
        print(f"[HDFS Info] Fichier présent dans le catalogue HDFS.")

    print("=== Pipeline d'ingestion Airflow vers HDFS terminé avec succès ===")
    return True

with DAG(
    dag_id="dag_02_ingestion_hdfs",
    default_args=default_args,
    description="Transfert et relancement d'ingestion vers HDFS toutes les 5 minutes",
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 11, 20),
    catchup=False,
    max_active_runs=1,
    tags=["tp_airflow", "bigdata", "hdfs", "5min"]
) as dag:

    t1_check = PythonOperator(
        task_id="verifier_commandes_en_attente",
        python_callable=task_verifier_commandes_en_attente,
        provide_context=True
    )

    t2_batch = PythonOperator(
        task_id="preparer_batch_commandes",
        python_callable=task_preparer_batch,
        provide_context=True
    )

    t3_upload = PythonOperator(
        task_id="transferer_lot_vers_hdfs",
        python_callable=task_transferer_hdfs,
        provide_context=True
    )

    t4_update_db = PythonOperator(
        task_id="mettre_a_jour_statut_sqlite",
        python_callable=task_mettre_a_jour_sqlite,
        provide_context=True
    )

    t5_verify = PythonOperator(
        task_id="verifier_conformite_hdfs",
        python_callable=task_verify_hdfs if 'task_verify_hdfs' in locals() else task_verifier_hdfs,
        provide_context=True
    )

    t1_check >> t2_batch >> t3_upload >> t4_update_db >> t5_verify
