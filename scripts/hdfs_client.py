#!/usr/bin/env python3
"""
Module client WebHDFS pour le transfert et la vérification des fichiers HDFS.
Auteur : Ali Bouyakhsass
Permet la communication directe via l'API REST WebHDFS de Hadoop NameNode (port 9870).
"""

import os
import requests
import shutil

HDFS_NAMENODE_HOST = os.environ.get("HDFS_NAMENODE_HOST", "namenode")
HDFS_NAMENODE_PORT = os.environ.get("HDFS_NAMENODE_PORT", "9870")
WEBHDFS_BASE_URL = f"http://{HDFS_NAMENODE_HOST}:{HDFS_NAMENODE_PORT}/webhdfs/v1"

# Dossier partagé pour accès direct conteneur Hadoop
SHARED_DONNEES_DIR = "/donnees"

def creer_dossier_hdfs(hdfs_path):
    """Crée un dossier dans HDFS si nécessaire via WebHDFS."""
    url = f"{WEBHDFS_BASE_URL}{hdfs_path}?op=MKDIRS&user.name=hadoop"
    try:
        r = requests.put(url, timeout=10)
        return r.status_code == 200 and r.json().get("boolean", False)
    except Exception as e:
        print(f"[WebHDFS] Info création dossier {hdfs_path} : {e}")
        return False

def envoyer_fichier_hdfs(local_path, hdfs_path, overwrite=True):
    """
    Envoie un fichier local vers HDFS via WebHDFS REST API (étape CREATE avec redirection DataNode).
    """
    creer_dossier_hdfs(os.path.dirname(hdfs_path))
    url = f"{WEBHDFS_BASE_URL}{hdfs_path}?op=CREATE&overwrite={'true' if overwrite else 'false'}&user.name=hadoop"

    try:
        # Étape 1 : Demande au NameNode (retourne 307 avec l'adresse du DataNode)
        res_nn = requests.put(url, allow_redirects=False, timeout=10)
        if res_nn.status_code == 307:
            datanode_upload_url = res_nn.headers["Location"]
            with open(local_path, "rb") as f_data:
                res_dn = requests.put(
                    datanode_upload_url,
                    data=f_data,
                    headers={"Content-Type": "application/octet-stream"},
                    timeout=30
                )
            if res_dn.status_code in [200, 201]:
                print(f"[WebHDFS] Succès upload WebHDFS : {hdfs_path} ({res_dn.status_code})")
                return True
            else:
                print(f"[WebHDFS] Échec upload DataNode : {res_dn.status_code} - {res_dn.text}")
        else:
            print(f"[WebHDFS] NameNode n'a pas renvoyé de redirection 307 : {res_nn.status_code}")
    except Exception as ex:
        print(f"[WebHDFS] Erreur WebHDFS REST : {ex}")

    # Mécanisme de fallback via le volume partagé /donnees
    fallback_dir = os.path.join("/opt/airflow/data", "donnees", "commandes")
    if os.path.exists(fallback_dir):
        dest_fallback = os.path.join(fallback_dir, os.path.basename(hdfs_path))
        shutil.copy2(local_path, dest_fallback)
        print(f"[Fallback] Fichier copié dans le volume partagé Hadoop : {dest_fallback}")
        return True

    return False

def lister_dossier_hdfs(hdfs_path):
    """Liste les fichiers d'un dossier HDFS via WebHDFS."""
    url = f"{WEBHDFS_BASE_URL}{hdfs_path}?op=LISTSTATUS&user.name=hadoop"
    try:
        r = requests.get(url, timeout=10)
        if r.status_code == 200:
            statuses = r.json().get("FileStatuses", {}).get("FileStatus", [])
            return [s["pathSuffix"] for s in statuses]
    except Exception as e:
        print(f"[WebHDFS] Erreur lors du listage {hdfs_path} : {e}")
    return []

def obtenir_statut_fichier_hdfs(hdfs_path):
    """Récupère la taille et les métadonnées d'un fichier HDFS."""
    url = f"{WEBHDFS_BASE_URL}{hdfs_path}?op=GETFILESTATUS&user.name=hadoop"
    try:
        r = requests.get(url, timeout=10)
        if r.status_code == 200:
            return r.json().get("FileStatus", {})
    except Exception as e:
        print(f"[WebHDFS] Erreur GETFILESTATUS {hdfs_path} : {e}")
    return None
