# Databricks notebook source
# MAGIC %md
# MAGIC # VoltaNord · 11_S4 · Delta ou Iceberg, mesuré (atelier S4)
# MAGIC
# MAGIC Ce notebook réalise l'atelier de la séance 4 et produit **les preuves de l'ADR 0001** :
# MAGIC
# MAGIC | Étape | Ce qu'on fait | Ce que ça produit pour l'ADR |
# MAGIC |---|---|---|
# MAGIC | 0 | Paramètres, schéma `perf`, volume `perf.iceberg` | – |
# MAGIC | 1 | Source commune : `silver.telemetry_deduplicated` recopiée 5 fois (≈ 7 M lignes) | Taille des données du protocole |
# MAGIC | 2 | La même table en Delta et en Iceberg managé (`CLUSTER BY (meter_id, ts_utc)`) | Temps de création, refus éventuel |
# MAGIC | 3 | Trois lectures types × 3 essais | Médianes de lecture |
# MAGIC | 4 | Trois écritures types (INSERT, MERGE, DELETE) × 3 essais | Médianes d'écriture, commandes refusées |
# MAGIC | 5 | Delta + UniForm, mesuré comme les deux autres | Coût d'UniForm (sans deletion vectors) |
# MAGIC | 6 | PyIceberg : partitionnement caché et évolution de partition | Ce que le format permet et que Databricks ne permet pas |
# MAGIC | 7 | Tableau des médianes en Markdown, prêt à coller dans l'ADR | Section « Critères et mesures » |
# MAGIC
# MAGIC Toutes les durées vont dans **`workspace.perf.mesures`**, tous les constats (refus, propriétés, nombre de fichiers)
# MAGIC dans **`workspace.perf.constats`**. Calcul : **Serverless**. Prérequis : `workspace.silver.telemetry_deduplicated` existe (notebook `06_S3_silver_telemetry` du projet).
# MAGIC
# MAGIC > Notre silver nomme les colonnes `event_timestamp` et `active_power_w` : on les renomme ici en `ts_utc` et `power_w`
# MAGIC > pour garder les requêtes du cours. Les notebooks du projet travaillent en `Europe/Paris` ; ici la session est en **UTC**
# MAGIC > (comme dans le cours) : les dates des filtres (`'2026-03-05'`) sont donc des jours UTC.
# MAGIC
# MAGIC > Différence avec les slides : l'installation de PyIceberg est faite **ici, en tout premier**, parce que
# MAGIC > `restartPython()` efface toutes les variables. En la faisant au début, on peut exécuter tout le notebook
# MAGIC > d'une traite (« Run all ») sans perdre les mesures.

# COMMAND ----------

# MAGIC %pip install --quiet "pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md ## Étape 0 · Paramètres

# COMMAND ----------

import time, os, json
from pyspark.sql import functions as F

CAT = "workspace"
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.perf")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.perf.iceberg")   # entrepôt PyIceberg (étape 6)
S, P = f"{CAT}.silver", f"{CAT}.perf"
SRC_TELE = f"{S}.telemetry_deduplicated"   # silver télémétrie du projet (06_S3_silver_telemetry)
assert spark.catalog.tableExists(SRC_TELE), f"{SRC_TELE} introuvable : exécuter d'abord 06_S3_silver_telemetry"


def telemetrie():
    """La silver télémétrie du projet, avec les noms de colonnes utilisés dans le cours."""
    return (spark.table(SRC_TELE)
            .select("meter_id", F.col("event_timestamp").alias("ts_utc"),
                    "index_kwh", F.col("active_power_w").alias("power_w")))
FACTEUR = 5      # télémétrie recopiée 5 fois ≈ 7 millions de lignes. Ne pas dépasser 10 (quota Free Edition).
ESSAIS = 3       # nombre d'essais par opération : on retient la médiane

mesures = []     # (format, operation, essai, secondes)
constats = []    # (format, sujet, resultat) : refus, propriétés, nombre de fichiers…


def mesurer(format_, operation, fn, essais=1, premier_essai=1):
    """Exécute fn `essais` fois, chronomètre chaque essai et l'ajoute à `mesures`."""
    resultat = None
    for i in range(premier_essai, premier_essai + essais):
        t0 = time.perf_counter()
        resultat = fn()
        duree = round(time.perf_counter() - t0, 2)
        mesures.append((format_, operation, i, duree))
        print(f"{format_:<9}{operation:<24}essai {i} : {duree} s")
    return resultat


def noter(format_, sujet, resultat):
    """Garde une trace écrite d'un fait utile à l'ADR (refus, propriété, taille…)."""
    constats.append((format_, sujet, str(resultat)[:1000]))
    print(f"[constat] {format_} · {sujet} : {str(resultat)[:300]}")


def premiere_ligne_erreur(e):
    return str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__

# COMMAND ----------

# MAGIC %md ## Étape 1 · La source commune, grossie cinq fois

# COMMAND ----------

source = (telemetrie()
          .withColumn("copie", F.explode(F.sequence(F.lit(1), F.lit(FACTEUR))))
          .withColumn("meter_id", F.concat("meter_id", F.lit("-"), F.col("copie")))
          .select("meter_id", "ts_utc", "index_kwh", "power_w"))
source.createOrReplaceTempView("source_perf")

N_SILVER = telemetrie().count()
N_SOURCE = source.count()
print(f"silver.telemetry_deduplicated : {N_SILVER:,} lignes · source_perf (x{FACTEUR}) : {N_SOURCE:,} lignes")
assert N_SOURCE == N_SILVER * FACTEUR
noter("source", "lignes silver.telemetry_deduplicated", N_SILVER)
noter("source", f"lignes source_perf (FACTEUR={FACTEUR})", N_SOURCE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Étape 2 · La même table, deux formats, chronométrés
# MAGIC
# MAGIC Seul le mot après `USING` change. Si `USING ICEBERG` est refusé, le message exact est noté dans
# MAGIC `perf.constats` et la suite continue avec Delta seul : **c'est une ligne de l'ADR, pas un échec**.

# COMMAND ----------

FORMATS = []     # formats réellement disponibles pour les étapes 3 et 4

for fmt in ["delta", "iceberg"]:
    spark.sql(f"DROP TABLE IF EXISTS {P}.tele_{fmt}")
    try:
        mesurer(fmt, "creation (CTAS)", lambda: spark.sql(f"""
            CREATE TABLE {P}.tele_{fmt} USING {fmt.upper()} CLUSTER BY (meter_id, ts_utc)
            AS SELECT * FROM source_perf"""))
        FORMATS.append(fmt)
        noter(fmt, "CREATE TABLE … USING " + fmt.upper() + " CLUSTER BY", "accepté")
    except Exception as e:
        noter(fmt, "CREATE TABLE … USING " + fmt.upper() + " CLUSTER BY", "REFUSÉ : " + premiere_ligne_erreur(e))
        if fmt == "delta":
            # Delta est la référence : sans elle, rien à comparer. On montre la vraie cause tout de suite.
            raise RuntimeError(f"Création de {P}.tele_delta impossible, cause réelle ci-dessous :\n{e}") from e

print("Formats mesurés :", FORMATS)
assert spark.catalog.tableExists(f"{P}.tele_delta"), f"{P}.tele_delta n'existe pas après sa création"


# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 bis · Ce que Databricks refuse sur une table Iceberg managée
# MAGIC
# MAGIC Le partitionnement caché est l'argument central d'Iceberg. On vérifie s'il est disponible ici
# MAGIC (la documentation dit que non). Table minuscule, coût négligeable.

# COMMAND ----------

essais_limites = {
    "PARTITIONED BY (days(ts_utc))":
        f"CREATE OR REPLACE TABLE {P}.essai_partition USING ICEBERG PARTITIONED BY (days(ts_utc)) "
        f"AS SELECT * FROM source_perf LIMIT 10",
    "PARTITIONED BY (bucket(8, meter_id))":
        f"CREATE OR REPLACE TABLE {P}.essai_partition USING ICEBERG PARTITIONED BY (bucket(8, meter_id)) "
        f"AS SELECT * FROM source_perf LIMIT 10",
    "CHECK constraint":
        f"ALTER TABLE {P}.tele_iceberg ADD CONSTRAINT power_positive CHECK (power_w >= 0)",
}
if "iceberg" in FORMATS:
    for sujet, sql in essais_limites.items():
        try:
            spark.sql(sql)
            noter("iceberg", sujet, "accepté")
        except Exception as e:
            noter("iceberg", sujet, "REFUSÉ : " + premiere_ligne_erreur(e))
    spark.sql(f"DROP TABLE IF EXISTS {P}.essai_partition")
    try:
        spark.sql(f"ALTER TABLE {P}.tele_iceberg DROP CONSTRAINT IF EXISTS power_positive")
    except Exception:
        pass

# Même contrainte côté Delta, pour comparer
try:
    spark.sql(f"ALTER TABLE {P}.tele_delta ADD CONSTRAINT power_positive CHECK (power_w >= 0)")
    noter("delta", "CHECK constraint", "accepté")
    spark.sql(f"ALTER TABLE {P}.tele_delta DROP CONSTRAINT power_positive")
except Exception as e:
    noter("delta", "CHECK constraint", "REFUSÉ : " + premiere_ligne_erreur(e))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Étape 3 · Trois lectures types, trois essais chacune
# MAGIC
# MAGIC | Lecture | Usage VoltaNord | Profite du clustering ? |
# MAGIC |---|---|---|
# MAGIC | un compteur | facturation | oui, sur `meter_id` |
# MAGIC | une journée | suivi quotidien | oui, sur `ts_utc` |
# MAGIC | toute la table | études | non |
# MAGIC
# MAGIC `collect()` force l'exécution (Spark est paresseux). Le 1er essai paie souvent le cache froid : on retient la médiane.

# COMMAND ----------

un_compteur = spark.table("source_perf").select("meter_id").first()[0]
print("Compteur testé :", un_compteur)

lectures = {
    "un compteur":    f"SELECT sum(index_kwh) FROM {{t}} WHERE meter_id = '{un_compteur}'",
    "une journee":    "SELECT count(*), avg(power_w) FROM {t} WHERE ts_utc >= '2026-03-05' AND ts_utc < '2026-03-06'",
    "toute la table": "SELECT max(index_kwh) - min(index_kwh) FROM {t}",
}

for fmt in FORMATS:
    for nom, sql in lectures.items():
        mesurer(fmt, nom, lambda: spark.sql(sql.format(t=f"{P}.tele_{fmt}")).collect(), essais=ESSAIS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Étape 4 · Trois écritures types : ajouter, fusionner, supprimer
# MAGIC
# MAGIC Un « tour » = INSERT d'un faux jour (5 mars + 150 jours = 2 août), MERGE sur le 5 mars, DELETE du 2 août.
# MAGIC Après chaque tour la table revient à son état initial : on peut donc faire **3 tours = 3 essais** par opération.
# MAGIC Une commande refusée est notée dans `perf.constats` (critère « fonctionnalités » de l'ADR).

# COMMAND ----------

def ecritures(t):
    return {
        "INSERT un jour": f"""
            INSERT INTO {t} SELECT meter_id, ts_utc + INTERVAL 150 DAYS, index_kwh, power_w
            FROM {t} WHERE ts_utc >= '2026-03-05' AND ts_utc < '2026-03-06'""",
        "MERGE un jour": f"""
            MERGE INTO {t} AS s
            USING (SELECT * FROM {t} WHERE ts_utc >= '2026-03-05' AND ts_utc < '2026-03-06') AS n
            ON s.meter_id = n.meter_id AND s.ts_utc = n.ts_utc
            WHEN MATCHED THEN UPDATE SET s.power_w = n.power_w""",
        "DELETE un jour": f"""
            DELETE FROM {t} WHERE ts_utc >= '2026-08-02' AND ts_utc < '2026-08-03'""",
    }


def mesurer_ecritures(fmt):
    t = f"{P}.tele_{fmt}"
    avant = spark.table(t).count()
    refusees = set()
    for tour in range(1, ESSAIS + 1):
        for op, sql in ecritures(t).items():
            if op in refusees:
                continue
            try:
                mesurer(fmt, op, lambda: spark.sql(sql).collect(), premier_essai=tour)
            except Exception as e:
                refusees.add(op)
                noter(fmt, op, "REFUSÉ : " + premiere_ligne_erreur(e))
    apres = spark.table(t).count()
    noter(fmt, "lignes avant / après les écritures", f"{avant} / {apres}")
    assert avant == apres, f"{t} : la table n'est pas revenue à son état initial"


for fmt in FORMATS:
    mesurer_ecritures(fmt)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Étape 5 · UniForm : une table Delta lisible en Iceberg
# MAGIC
# MAGIC Quatre propriétés : pas de deletion vectors, column mapping par nom, compatibilité Iceberg v2, format Iceberg activé.
# MAGIC On la mesure **avec les mêmes lectures et écritures** : c'est ce qui répond à la question
# MAGIC « que coûte UniForm sur les MERGE sans deletion vectors ? ».

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {P}.tele_uniform")
try:
    mesurer("uniform", "creation (CTAS)", lambda: spark.sql(f"""
        CREATE TABLE {P}.tele_uniform CLUSTER BY (meter_id, ts_utc)
        TBLPROPERTIES (
          'delta.enableDeletionVectors' = 'false',
          'delta.columnMapping.mode' = 'name',
          'delta.enableIcebergCompatV2' = 'true',
          'delta.universalFormat.enabledFormats' = 'iceberg')
        AS SELECT * FROM source_perf"""))
    noter("uniform", "CREATE TABLE avec UniForm", "accepté")
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {P}.tele_uniform").collect()}
    for k in ["delta.enableIcebergCompatV2", "delta.universalFormat.enabledFormats",
              "delta.enableDeletionVectors", "delta.columnMapping.mode"]:
        noter("uniform", k, props.get(k, "absente"))
    display(spark.sql(f"SHOW TBLPROPERTIES {P}.tele_uniform"))

    for nom, sql in lectures.items():
        mesurer("uniform", nom, lambda: spark.sql(sql.format(t=f"{P}.tele_uniform")).collect(), essais=ESSAIS)
    mesurer_ecritures("uniform")
except Exception as e:
    noter("uniform", "CREATE TABLE avec UniForm", "REFUSÉ : " + premiere_ligne_erreur(e))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enregistrer les mesures et les constats (preuves de l'ADR)
# MAGIC
# MAGIC Mode `append` : relancer le notebook accumule des essais, la médiane se calcule sur tous.

# COMMAND ----------

(spark.createDataFrame(mesures, "format STRING, operation STRING, essai INT, secondes DOUBLE")
    .withColumn("mesure_le", F.current_timestamp())
    .write.mode("append").saveAsTable(f"{P}.mesures"))


def enregistrer_constats():
    if constats:
        (spark.createDataFrame(constats, "format STRING, sujet STRING, resultat STRING")
            .withColumn("note_le", F.current_timestamp())
            .write.mode("append").saveAsTable(f"{P}.constats"))
        constats.clear()


# Organisation physique : DESCRIBE DETAIL (nombre de fichiers, taille, clustering)
for fmt in FORMATS + ["uniform"]:
    try:
        d = spark.sql(f"DESCRIBE DETAIL {P}.tele_{fmt}").first().asDict()
        noter(fmt, "DESCRIBE DETAIL",
              f"format={d.get('format')} numFiles={d.get('numFiles')} "
              f"sizeInBytes={d.get('sizeInBytes')} clusteringColumns={d.get('clusteringColumns')}")
    except Exception as e:
        noter(fmt, "DESCRIBE DETAIL", "REFUSÉ : " + premiere_ligne_erreur(e))
    try:
        n = spark.sql(f"DESCRIBE HISTORY {P}.tele_{fmt}").count()
        noter(fmt, "DESCRIBE HISTORY", f"accepté, {n} versions")
    except Exception as e:
        noter(fmt, "DESCRIBE HISTORY", "REFUSÉ : " + premiere_ligne_erreur(e))

enregistrer_constats()

display(spark.sql(f"""
    SELECT operation, format, round(percentile(secondes, 0.5), 2) AS mediane_s, count(*) AS essais
    FROM {P}.mesures GROUP BY operation, format ORDER BY operation, format"""))

# COMMAND ----------

# Les trois DESCRIBE de la slide 37, sans faire échouer « Run all » si une table manque
for sql in [f"DESCRIBE DETAIL {P}.tele_delta", f"DESCRIBE EXTENDED {P}.tele_iceberg", f"DESCRIBE HISTORY {P}.tele_iceberg"]:
    print(sql)
    try:
        display(spark.sql(sql))
    except Exception as e:
        print("  →", premiere_ligne_erreur(e))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Étape 6 · Iceberg en vrai, avec PyIceberg
# MAGIC
# MAGIC Une **autre** table Iceberg (`vn.tele`), dans un catalogue SQLite local : Unity Catalog ne la connaît pas.
# MAGIC Ses fichiers sont visibles dans `Catalog › workspace › perf › Volumes › iceberg › entrepot`.
# MAGIC Elle sert à montrer ce que Databricks refuse sur ses tables managées : le partitionnement caché et son évolution.
# MAGIC
# MAGIC ### 6a · Catalogue local et extraits Arrow

# COMMAND ----------

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import MonthTransform, DayTransform

WH = "/Volumes/workspace/perf/iceberg/entrepot"   # si l'écriture échoue : WH = "/tmp/iceberg_wh"
os.makedirs(WH, exist_ok=True)
cat = SqlCatalog("local", uri="sqlite:////tmp/iceberg_catalog.db", warehouse=f"file://{WH}")
cat.create_namespace_if_not_exists("vn")

SCHEMA = pa.schema([("meter_id", pa.string()), ("ts_utc", pa.timestamp("us")),
                    ("index_kwh", pa.float64()), ("power_w", pa.float64())])


def vers_arrow(debut, fin):
    """Un dixième des compteurs (PRM finissant par 7), entre deux dates, en table Arrow."""
    pdf = (telemetrie()
           .where(F.col("meter_id").endswith("7"))
           .where((F.col("ts_utc") >= debut) & (F.col("ts_utc") < fin))
           .select("meter_id", "ts_utc", "index_kwh", "power_w").toPandas())
    return pa.Table.from_pandas(pdf, schema=SCHEMA, preserve_index=False)


jan_fev = vers_arrow("2026-01-01", "2026-03-01")
mar_avr = vers_arrow("2026-03-01", "2026-05-01")
print("lignes jan-fév :", jan_fev.num_rows, "· lignes mar-avr :", mar_avr.num_rows)

# COMMAND ----------

# MAGIC %md ### 6b · Le partitionnement caché : spec 1 = `month(ts_utc)`

# COMMAND ----------

if cat.table_exists("vn.tele"):
    cat.drop_table("vn.tele")
tbl = cat.create_table("vn.tele", schema=SCHEMA)
with tbl.update_spec() as u:
    u.add_field("ts_utc", MonthTransform(), "mois")

tbl.append(jan_fev)
print(tbl.spec())


def fichiers_lus(jour_debut, jour_fin):
    """Planning seul (aucune donnée lue) : fichiers et lignes qu'une requête sur ts_utc devrait lire."""
    filtre = f"ts_utc >= '{jour_debut}T00:00:00' and ts_utc < '{jour_fin}T00:00:00'"
    taches = list(tbl.scan(row_filter=filtre).plan_files())
    return len(taches), sum(t.file.record_count for t in taches)


n_fichiers_6b = len(tbl.inspect.files())
lus_15jan_6b = fichiers_lus("2026-01-15", "2026-01-16")
print("fichiers en tout       :", n_fichiers_6b)
print("lus pour le 15 janvier :", lus_15jan_6b, "(fichiers, lignes)")
noter("pyiceberg", "spec 1 month(ts_utc) : fichiers", n_fichiers_6b)
noter("pyiceberg", "spec 1 : lus pour le 15 janvier (fichiers, lignes)", lus_15jan_6b)

# COMMAND ----------

# MAGIC %md ### 6c · Évolution de partition : spec 2 = `day(ts_utc)`, sans réécrire janvier-février

# COMMAND ----------

with tbl.update_spec() as u:
    u.remove_field("mois")
    u.add_field("ts_utc", DayTransform(), "jour")

tbl.append(mar_avr)
print(tbl.spec())

lus_15jan = fichiers_lus("2026-01-15", "2026-01-16")
lus_15mar = fichiers_lus("2026-03-15", "2026-03-16")
print("lus pour le 15 janvier :", lus_15jan)
print("lus pour le 15 mars    :", lus_15mar)
noter("pyiceberg", "après évolution : lus pour le 15 janvier (fichiers, lignes)", lus_15jan)
noter("pyiceberg", "après évolution : lus pour le 15 mars (fichiers, lignes)", lus_15mar)

par_spec = (tbl.inspect.files().select(["spec_id", "record_count", "file_path"]).to_pandas()
            .groupby("spec_id").agg(fichiers=("file_path", "count"), lignes=("record_count", "sum")))
display(par_spec.reset_index())
for spec_id, r in par_spec.iterrows():
    noter("pyiceberg", f"spec {spec_id} : fichiers / lignes", f"{r['fichiers']} / {r['lignes']}")

# COMMAND ----------

# MAGIC %md ### 6d · Snapshots et voyage dans le temps

# COMMAND ----------

snaps = tbl.inspect.snapshots().to_pandas()[["committed_at", "snapshot_id", "operation"]]
display(snaps)
premier = int(snaps.iloc[0]["snapshot_id"])
n_premier = tbl.scan(snapshot_id=premier).to_arrow().num_rows
n_courant = tbl.scan().to_arrow().num_rows
print("lignes au premier snapshot :", n_premier)
print("lignes aujourd'hui         :", n_courant)
assert n_premier == jan_fev.num_rows and n_courant == jan_fev.num_rows + mar_avr.num_rows
noter("pyiceberg", "snapshots / lignes au 1er snapshot / lignes courantes", f"{len(snaps)} / {n_premier} / {n_courant}")

# COMMAND ----------

# MAGIC %md ### 6e · Les fichiers de métadonnées (l'arbre de la slide 8, avec ses vrais noms)

# COMMAND ----------

meta = tbl.metadata_location.replace("file://", "")
dossier = os.path.dirname(meta)
for f in sorted(os.listdir(dossier)):
    print(f)
m = json.load(open(meta))
print(list(m.keys()))
print(json.dumps(m["partition-specs"], indent=1))
noter("pyiceberg", "partition-specs", json.dumps(m["partition-specs"]))
enregistrer_constats()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Étape 7 · Le tableau des mesures, prêt à coller dans l'ADR
# MAGIC
# MAGIC Copier la sortie de la cellule ci-dessous dans la section « Critères et mesures » de
# MAGIC `docs/adr/0001-format-de-table.md`, à la place du tableau à compléter.

# COMMAND ----------

med = spark.sql(f"""
    SELECT operation, format, percentile(secondes, 0.5) AS mediane, count(*) AS essais
    FROM {P}.mesures GROUP BY operation, format""").toPandas()
pivot = med.pivot(index="operation", columns="format", values="mediane")
essais = med.pivot(index="operation", columns="format", values="essais")
ordre = ["creation (CTAS)", "un compteur", "une journee", "toute la table",
         "INSERT un jour", "MERGE un jour", "DELETE un jour"]
fmts = [f for f in ["delta", "iceberg", "uniform"] if f in pivot.columns]


def cellule(op, f):
    v = pivot.loc[op, f] if op in pivot.index else None
    return "refusé / non mesuré" if v is None or v != v else f"{v:.2f} s ({int(essais.loc[op, f])})"


print(f"Protocole : {N_SOURCE:,} lignes (silver.telemetry_deduplicated x{FACTEUR}), CLUSTER BY (meter_id, ts_utc), "
      f"calcul serverless Free Edition, médiane de {ESSAIS} essais ou plus (nombre entre parenthèses), "
      f"table {P}.mesures, notebook Atelier/11_S4_delta_iceberg_benchmark.\n".replace(",", " "))
print("| Opération | " + " | ".join(f.capitalize() if f != "iceberg" else "Iceberg managé" for f in fmts)
      + (" | Iceberg / Delta" if "iceberg" in fmts else "") + " |")
print("|---" * (len(fmts) + 1 + ("iceberg" in fmts)) + "|")
for op in ordre:
    ligne = f"| {op} | " + " | ".join(cellule(op, f) for f in fmts)
    if "iceberg" in fmts:
        try:
            ligne += f" | x{pivot.loc[op, 'iceberg'] / pivot.loc[op, 'delta']:.2f}"
        except Exception:
            ligne += " | –"
    print(ligne + " |")

print("\nConstats :")
for r in spark.sql(f"""SELECT format, sujet, max_by(resultat, note_le) AS resultat
                       FROM {P}.constats GROUP BY format, sujet ORDER BY format, sujet""").collect():
    print(f"- {r['format']} · {r['sujet']} : {r['resultat']}")
