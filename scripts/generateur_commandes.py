#!/usr/bin/env python3
"""
Générateur de commandes pour le TP/Projet Airflow - IAOABD201
Auteur : Ali Bouyakhsass
Rôle : Génère des commandes clients réalistes et les enregistre dans SQLite + zone de staging CSV.
Fréquence : Appelé toutes les 2 minutes par Airflow ou en script autonome.
"""

import os
import sys
import sqlite3
import random
import csv
from datetime import datetime

# Détermination du dossier de base des données
BASE_DIR = os.environ.get("AIRFLOW_DATA_DIR", "/opt/airflow/data")
if not os.path.exists(BASE_DIR):
    BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data"))

DB_PATH = os.path.join(BASE_DIR, "commandes.db")
STAGING_DIR = os.path.join(BASE_DIR, "staging")
DONNEES_DIR = os.path.join(BASE_DIR, "donnees", "commandes")

os.makedirs(STAGING_DIR, exist_ok=True)
os.makedirs(DONNEES_DIR, exist_ok=True)

CLIENTS = [
    ("Amine El Mansouri", "Casablanca"),
    ("Sarah Alami", "Rabat"),
    ("Karim Bennani", "Marrakech"),
    ("Yasmine Chraibi", "Tanger"),
    ("Omar Tazi", "Fès"),
    ("Salma Berrada", "Agadir"),
    ("Mehdi Sqalli", "Rabat"),
    ("Fatima Zahra Idrissi", "Casablanca"),
    ("Hamza Benjelloun", "Meknès"),
    ("Zineb Naciri", "Tanger"),
    ("Anas Filali", "Oujda"),
    ("Meryem Kabbaj", "Marrakech"),
    ("Reda Tahiri", "Casablanca"),
    ("Hajar El Fassi", "Fès"),
    ("Younes Bennis", "Rabat")
]

PRODUITS = [
    ("PC Portable Dell XPS 15", "Informatique", 14500.0),
    ("MacBook Pro M3", "Informatique", 19200.0),
    ("iPhone 15 Pro Max", "Téléphonie", 13800.0),
    ("Samsung Galaxy S24 Ultra", "Téléphonie", 12500.0),
    ("Écran Dell UltraSharp 27 4K", "Périphérique", 4800.0),
    ("Clavier Mécanique Logitech MX", "Périphérique", 1200.0),
    ("Souris Sans Fil Master 3S", "Périphérique", 850.0),
    ("Casque Sony WH-1000XM5", "Audio", 3200.0),
    ("Disque SSD NVMe Samsung 2To", "Stockage", 1650.0),
    ("Chaise Ergonomique Herman Miller", "Mobilier", 7900.0),
    ("Routeur Wi-Fi 6 Mesh Asus", "Réseau", 2100.0),
    ("Tablette iPad Air 256Go", "Tablette", 7400.0)
]

MODES_PAIEMENT = ["Carte Bancaire", "Virement Bancaire", "Paiement à la livraison"]
STATUTS_COMMANDE = ["VALIDEE", "EN_PREPARATION", "EXPEDIEE"]

def init_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS commandes (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_ref VARCHAR(30) UNIQUE NOT NULL,
        date_commande TIMESTAMP NOT NULL,
        client VARCHAR(100) NOT NULL,
        produit VARCHAR(100) NOT NULL,
        categorie VARCHAR(50) NOT NULL,
        quantite INTEGER NOT NULL,
        prix_unitaire REAL NOT NULL,
        montant_total REAL NOT NULL,
        ville VARCHAR(50) NOT NULL,
        mode_paiement VARCHAR(50) NOT NULL,
        statut_commande VARCHAR(30) NOT NULL,
        statut_hdfs VARCHAR(30) DEFAULT 'EN_ATTENTE',
        batch_id VARCHAR(50),
        date_ingestion_hdfs TIMESTAMP
    );
    """)
    conn.commit()
    conn.close()

def generer_lot_commandes(nombre=10):
    init_db()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    timestamp_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    batch_ref = f"BATCH_{timestamp_id}"

    commandes_generees = []
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    for i in range(nombre):
        client, ville = random.choice(CLIENTS)
        produit, categorie, prix_unitaire = random.choice(PRODUITS)
        quantite = random.randint(1, 4)
        montant_total = round(quantite * prix_unitaire, 2)
        mode_paiement = random.choice(MODES_PAIEMENT)
        statut_cmd = random.choice(STATUTS_COMMANDE)
        order_ref = f"CMD-{timestamp_id}-{i+1:03d}"

        cursor.execute("""
        INSERT INTO commandes (
            order_ref, date_commande, client, produit, categorie,
            quantite, prix_unitaire, montant_total, ville,
            mode_paiement, statut_commande, statut_hdfs, batch_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'EN_ATTENTE', ?)
        """, (
            order_ref, now_str, client, produit, categorie,
            quantite, prix_unitaire, montant_total, ville,
            mode_paiement, statut_cmd, batch_ref
        ))

        commandes_generees.append({
            "order_ref": order_ref,
            "date_commande": now_str,
            "client": client,
            "produit": produit,
            "categorie": categorie,
            "quantite": quantite,
            "prix_unitaire": prix_unitaire,
            "montant_total": montant_total,
            "ville": ville,
            "mode_paiement": mode_paiement,
            "statut_commande": statut_cmd,
            "batch_id": batch_ref
        })

    conn.commit()
    conn.close()

    # Enregistrement dans le fichier de staging CSV
    csv_file = os.path.join(STAGING_DIR, f"commandes_{timestamp_id}.csv")
    fieldnames = [
        "order_ref", "date_commande", "client", "produit", "categorie",
        "quantite", "prix_unitaire", "montant_total", "ville",
        "mode_paiement", "statut_commande", "batch_id"
    ]

    with open(csv_file, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(commandes_generees)

    print(f"[{now_str}] Succès : {nombre} nouvelles commandes générées dans {DB_PATH}")
    print(f"[{now_str}] Fichier de staging généré : {csv_file}")
    return csv_file, len(commandes_generees)

if __name__ == "__main__":
    nb = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    generer_lot_commandes(nb)
