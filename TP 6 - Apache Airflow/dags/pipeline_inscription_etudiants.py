"""
Mini-projet : pipeline d'inscription des etudiants.

Une administration souhaite automatiser un petit pipeline Big Data pour traiter
les inscriptions des etudiants. Le pipeline simule les etapes suivantes :

    reception_fichier -> stockage_zone_brute -> validation_fichier -> nettoyage_donnees
    nettoyage_donnees -> [affectation_groupes, generation_statistiques]
    [affectation_groupes, generation_statistiques] -> rapport_final

Toutes les taches utilisent uniquement PythonOperator et affichent un message
avec print() (visible dans les logs Airflow).
"""

import csv
import json
import os
import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator


DATA_DIR = "/opt/airflow/data"
RAW_FILE = f"{DATA_DIR}/etudiants_raw.csv"
CLEAN_FILE = f"{DATA_DIR}/etudiants_clean.csv"
GROUPES_FILE = f"{DATA_DIR}/etudiants_groupes.csv"
STATS_FILE = f"{DATA_DIR}/statistiques_etudiants.json"
REPORT_FILE = f"{DATA_DIR}/rapport_inscription.txt"

COLONNES_ATTENDUES = ["id_etudiant", "nom", "filiere", "moyenne"]

# Capacite maximale d'un groupe : sert a calculer le nombre de groupes par filiere.
TAILLE_GROUPE = 2


def reception_fichier():
    """
    Simule la reception du fichier des etudiants depuis une source externe
    (formulaire d'inscription, application, export d'une base, etc.).
    """
    os.makedirs(DATA_DIR, exist_ok=True)

    etudiants = [
        ["id_etudiant", "nom", "filiere", "moyenne"],
        [1, "  Alaoui ", "IBDCC", "15.5"],
        [2, "Bennani", "IBDCC", "12.0"],
        [3, " Cherkaoui", "GLSID", "14.2"],
        [4, "Daoudi ", "GLSID", "9.8"],
        [5, "El Fassi", "IBDCC", "17.1"],
        [6, "Fadili", "GLSID", "11.4"],
        [7, "Guerraoui", "IRIC", "13.6"],
        [8, "Hadri", "IRIC", "16.3"],
    ]

    with open(RAW_FILE, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerows(etudiants)

    print("Reception du fichier des etudiants terminee.")
    print(f"Fichier cree : {RAW_FILE} ({len(etudiants) - 1} etudiants)")


def stockage_zone_brute():
    """
    Simule le stockage du fichier dans une zone brute du Data Lake
    (HDFS, MinIO, Amazon S3...).
    """
    if not os.path.exists(RAW_FILE):
        raise FileNotFoundError("Le fichier brut des etudiants n'existe pas.")

    taille = os.path.getsize(RAW_FILE)
    print("Stockage du fichier dans la zone brute termine.")
    print(f"Fichier brut : {RAW_FILE}")
    print(f"Taille du fichier : {taille} octets")


def validation_fichier():
    """
    Verifie l'existence du fichier et la coherence du schema (colonnes attendues).
    """
    if not os.path.exists(RAW_FILE):
        raise FileNotFoundError("Le fichier des etudiants est introuvable.")

    with open(RAW_FILE, mode="r", encoding="utf-8") as file:
        reader = csv.reader(file)
        header = next(reader)
        nb_lignes = sum(1 for _ in reader)

    if header != COLONNES_ATTENDUES:
        raise ValueError(f"Schema incorrect. Attendu {COLONNES_ATTENDUES}, recu {header}")

    if nb_lignes == 0:
        raise ValueError("Le fichier ne contient aucun etudiant.")

    print("Validation du fichier des etudiants reussie.")
    print(f"Colonnes detectees : {header}")
    print(f"Nombre d'etudiants : {nb_lignes}")


def nettoyage_donnees():
    """
    Nettoie les donnees : suppression des espaces superflus, normalisation
    de la casse du nom, conversion de la moyenne en nombre.
    """
    lignes_nettoyees = []

    with open(RAW_FILE, mode="r", encoding="utf-8") as input_file:
        reader = csv.DictReader(input_file)

        for row in reader:
            lignes_nettoyees.append({
                "id_etudiant": row["id_etudiant"].strip(),
                "nom": row["nom"].strip().title(),
                "filiere": row["filiere"].strip().upper(),
                "moyenne": round(float(row["moyenne"]), 2),
            })

    with open(CLEAN_FILE, mode="w", newline="", encoding="utf-8") as output_file:
        fieldnames = ["id_etudiant", "nom", "filiere", "moyenne"]
        writer = csv.DictWriter(output_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(lignes_nettoyees)

    print("Nettoyage des donnees termine.")
    print(f"Fichier nettoye genere : {CLEAN_FILE}")


def affectation_groupes():
    """
    Affecte les etudiants a des groupes par filiere. Au sein de chaque filiere,
    les etudiants sont tries par moyenne decroissante puis repartis en groupes
    de TAILLE_GROUPE (G1, G2, ...).
    """
    par_filiere = {}

    with open(CLEAN_FILE, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        for row in reader:
            par_filiere.setdefault(row["filiere"], []).append(row)

    lignes = []
    for filiere, etudiants in par_filiere.items():
        etudiants.sort(key=lambda e: float(e["moyenne"]), reverse=True)
        for index, etu in enumerate(etudiants):
            numero_groupe = index // TAILLE_GROUPE + 1
            groupe = f"{filiere}-G{numero_groupe}"
            lignes.append({**etu, "groupe": groupe})
            print(f"Etudiant {etu['nom']} ({filiere}, {etu['moyenne']}) -> {groupe}")

    lignes.sort(key=lambda e: int(e["id_etudiant"]))
    with open(GROUPES_FILE, mode="w", newline="", encoding="utf-8") as out:
        fieldnames = ["id_etudiant", "nom", "filiere", "moyenne", "groupe"]
        writer = csv.DictWriter(out, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(lignes)

    print("Affectation des etudiants aux groupes terminee.")
    print(f"Fichier des groupes genere : {GROUPES_FILE}")


def generation_statistiques():
    """
    Calcule des statistiques par filiere : effectif, moyenne de la filiere,
    moyenne min et max.
    """
    par_filiere = {}

    with open(CLEAN_FILE, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        for row in reader:
            note = float(row["moyenne"])
            par_filiere.setdefault(row["filiere"], []).append(note)

    statistiques = {}
    for filiere, notes in par_filiere.items():
        statistiques[filiere] = {
            "effectif": len(notes),
            "moyenne_filiere": round(sum(notes) / len(notes), 2),
            "moyenne_min": min(notes),
            "moyenne_max": max(notes),
        }

    with open(STATS_FILE, mode="w", encoding="utf-8") as file:
        json.dump(statistiques, file, indent=4, ensure_ascii=False)

    print("Generation des statistiques terminee.")
    print(f"Statistiques par filiere : {statistiques}")


def rapport_final():
    """
    Genere le rapport final du pipeline a partir des groupes et des statistiques.
    """
    with open(STATS_FILE, mode="r", encoding="utf-8") as file:
        statistiques = json.load(file)

    groupes = {}
    with open(GROUPES_FILE, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        for row in reader:
            groupes.setdefault(row["groupe"], []).append(row["nom"])

    with open(REPORT_FILE, mode="w", encoding="utf-8") as report:
        report.write("Rapport d'inscription des etudiants\n")
        report.write("===================================\n\n")

        report.write("1. Statistiques par filiere\n")
        report.write("---------------------------\n")
        for filiere, stat in statistiques.items():
            report.write(
                f"{filiere} : {stat['effectif']} etudiants, "
                f"moyenne = {stat['moyenne_filiere']} "
                f"(min {stat['moyenne_min']}, max {stat['moyenne_max']})\n"
            )

        report.write("\n2. Repartition par groupe\n")
        report.write("-------------------------\n")
        for groupe, noms in sorted(groupes.items()):
            report.write(f"{groupe} : {', '.join(noms)}\n")

    print("Generation du rapport final terminee.")
    print(f"Fichier rapport : {REPORT_FILE}")


with DAG(
    dag_id="pipeline_inscription_etudiants",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["mini-projet", "python-operator"],
) as dag:

    reception = PythonOperator(
        task_id="reception_fichier",
        python_callable=reception_fichier,
    )

    stockage = PythonOperator(
        task_id="stockage_zone_brute",
        python_callable=stockage_zone_brute,
    )

    validation = PythonOperator(
        task_id="validation_fichier",
        python_callable=validation_fichier,
    )

    nettoyage = PythonOperator(
        task_id="nettoyage_donnees",
        python_callable=nettoyage_donnees,
    )

    affectation = PythonOperator(
        task_id="affectation_groupes",
        python_callable=affectation_groupes,
    )

    statistiques = PythonOperator(
        task_id="generation_statistiques",
        python_callable=generation_statistiques,
    )

    rapport = PythonOperator(
        task_id="rapport_final",
        python_callable=rapport_final,
    )

    reception >> stockage >> validation >> nettoyage
    nettoyage >> [affectation, statistiques]
    [affectation, statistiques] >> rapport
