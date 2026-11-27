# Projet : Automatisation et Ingestion de Commandes avec Airflow et HDFS

**Filière :** Intelligence Artificielle, Option Big Data  
**Réalisé par :** Ali Bouyakhsass  
**Date :** 27/11/2026  
**Environnement :** Linux, Docker, Apache Airflow 2.8.1, Apache Hadoop 3.5.0 (HDFS), SQLite  
**Dossier de travail :** `projet_airflow_commandes_hdfs`

Ce projet met en place une chaîne d'ingestion automatisée : un script Python simule et ajoute des commandes clients toutes les 2 minutes, un DAG Apache Airflow orchestre le relancement toutes les 5 minutes pour transférer les lots vers le système de fichiers distribué Hadoop HDFS, et la vérification confirme le stockage des données sur HDFS.

---

## Étape 1 : Architecture du cluster et démarrage des services Docker

Le cluster s'appuie sur trois conteneurs orchestrés par Docker Compose : un NameNode Hadoop pour la gestion du système de fichiers HDFS et son interface WebHDFS, un DataNode pour le stockage physique des blocs, et un service Apache Airflow autonome intégrant le planificateur, l'interface web et une base SQLite locale.

![cmd_01](screenshots/cmds/cmd_01.png)

![cmd_02](screenshots/cmds/cmd_02.png)

---

## Étape 2 : Développement du script de génération de commandes (intervalle 2 min)

Le script Python `generateur_commandes.py` simule des commandes commerciales réalistes (référence unique, client, produit, quantité, montant total, ville, mode de paiement, statut de commande). Il consigne chaque lot dans la table SQLite `commandes` avec le statut initial `EN_ATTENTE` et génère un fichier de staging CSV horodaté.

![cmd_03](screenshots/cmds/cmd_03.png)

![cmd_04](screenshots/cmds/cmd_04.png)

---

## Étape 3 : Ordonnancement Airflow (DAG générateur 2 min)

Le premier DAG `dag_01_generateur_commandes` est configuré avec l'expression cron `*/2 * * * *` afin d'ajouter automatiquement de nouvelles commandes toutes les 2 minutes. L'interface Web d'Airflow permet de suivre l'inventaire des DAGs et l'historique des exécutions.

![cmd_05](screenshots/cmds/cmd_05.png)

![ui_airflow_home](screenshots/ui/ui_airflow_home.png)

![ui_airflow_dag01_graph](screenshots/ui/ui_airflow_dag01_graph.png)

![ui_airflow_dag01_grid](screenshots/ui/ui_airflow_dag01_grid.png)

![cmd_06](screenshots/cmds/cmd_06.png)

---

## Étape 4 : Pipeline de transfert et relancement vers HDFS (intervalle 5 min)

Le second DAG `dag_02_ingestion_hdfs` est programmé avec l'expression cron `*/5 * * * *` pour relancer le traitement toutes les 5 minutes. Il enchaîne cinq tâches modulaires : vérification des commandes en attente, préparation du fichier batch CSV consolidé, transfert vers HDFS via WebHDFS, bascule des statuts SQLite à `TRANSFERE_HDFS`, et vérification de la présence du fichier sur le cluster Hadoop.

![ui_airflow_dag02_graph](screenshots/ui/ui_airflow_dag02_graph.png)

![ui_airflow_dag02_grid](screenshots/ui/ui_airflow_dag02_grid.png)

![cmd_07](screenshots/cmds/cmd_07.png)

---

## Étape 5 : Vérification et conformité des données dans Hadoop HDFS

La phase finale valide le stockage HDFS demandé par l'enseignant. On vérifie l'arborescence `/user/hadoop/commandes` sur le NameNode, la structure des fichiers CSV stockés, la mise à jour des commandes dans la base SQLite, ainsi que les métriques d'espace et l'interface Web NameNode sur le port 9870.

![cmd_08](screenshots/cmds/cmd_08.png)

![cmd_09](screenshots/cmds/cmd_09.png)

![cmd_10](screenshots/cmds/cmd_10.png)

![cmd_11](screenshots/cmds/cmd_11.png)

![ui_hdfs_overview](screenshots/ui/ui_hdfs_overview.png)

![ui_hdfs_explorer](screenshots/ui/ui_hdfs_explorer.png)
