# ADR 0001 · Format de table pour VoltaNord

**Statut :** proposé
**Date :** 2026-12-16
**Auteurs :** Aissatou GUEYE, Amsata FALL, Yi XU, Kevin DISSANG
**Preuves :** notebook `Atelier/11_S4_delta_iceberg_benchmark`, tables `workspace.default.mesures` et `workspace.default.constats` (exécution du 2026-12-16)

## Contexte

VoltaNord est un fournisseur d'électricité qui centralise la télémétrie de ses compteurs communicants, ses contrats (CDC Debezium), ses factures, ses paiements, la météo et les tickets CRM dans un lakehouse en médaillon. Depuis la séance 2, toutes nos tables sont en Delta Lake dans le catalogue `workspace`, par défaut et sans décision écrite : en bronze `telemetry_raw`, `contracts_cdc_raw`, `invoices_files_raw`, `payments_files_raw`, `weather_files_raw`, `crm_files_raw` et les tables relationnelles ; en silver `telemetry_deduplicated`, `contracts_scd2`, `invoices`, `invoice_lines`, `payments`, `weather_daily`, `crm_tickets`, `customers`, `sites`, `meters`, `tariffs`. Avant de construire la couche gold, il faut choisir explicitement le format de table, car il sera difficile à changer une fois que d'autres outils liront les données.

Besoins et contraintes :

- **Volumes.** `silver.telemetry_deduplicated` contient 1 379 808 relevés (500 compteurs, un relevé toutes les 30 minutes, janvier à avril 2026). À l'échelle d'un vrai distributeur (des dizaines de millions de compteurs), ce serait plus d'un milliard de lignes par jour.
- **Écritures.** Aujourd'hui, nos notebooks 01 à 10 réécrivent les tables en entier (`mode("overwrite")`). Avec l'orchestration Airflow (séance 5), ils passeront à des chargements incrémentaux par `MERGE` (réingestion idempotente, historique SCD2 de `contracts_scd2`). Le coût et la concurrence des mises à jour compteront autant que les lectures.
- **Lectures.** Trois usages : la facturation (un compteur), le suivi quotidien (une journée), les études (toute la table).
- **Évolution.** Le schéma bouge déjà : le firmware v2 a renommé `meterId` en `meter_id`, passé l'index en Wh et ajouté `reactive_power_var`, `quality.flags` et `fw`.
- **Lecteurs.** Aujourd'hui, seul Databricks lit et écrit. Demain, le tableau de bord de la séance 9 lira la couche gold, et un partenaire sous Snowflake ou Trino pourrait vouloir lire certaines tables gold.
- **Plateforme.** Cible : Azure Databricks avec Unity Catalog. Le projet est construit sur Databricks Free Edition (serverless, stockage géré par Databricks, aucun accès temporaire au stockage pour un moteur externe).

## Options étudiées

1. **Delta Lake** (tables managées Unity Catalog, liquid clustering) : la situation actuelle.
2. **Iceberg managé** dans Unity Catalog (`CREATE TABLE … USING ICEBERG`), lisible et inscriptible par tout moteur Iceberg via l'API Iceberg REST d'Unity Catalog.
3. **Delta + UniForm** : la table reste en Delta, Databricks génère en plus des métadonnées Iceberg à chaque commit. Les moteurs Iceberg peuvent la lire, pas l'écrire.

## Critères et mesures

Critères fixés avant la décision, du plus au moins important pour VoltaNord :

| # | Critère | Question pour VoltaNord | Source |
|---|---|---|---|
| 1 | Fonctionnalités | `MERGE` concurrents, contraintes, deletion vectors, clustering ? | Commandes acceptées ou refusées, `default.constats` |
| 2 | Performance | Les lectures et écritures types sont-elles plus rapides ? | Médianes, `default.mesures` |
| 3 | Interopérabilité | D'autres moteurs pourront-ils lire, voire écrire ? | UniForm et documentation Databricks |
| 4 | Évolution | Changer de rangement ou de schéma sans tout réécrire ? | PyIceberg et documentation |
| 5 | Exploitation | Qui compacte, expire les versions, surveille ? | Documentation de la plateforme |
| 6 | Dépendance | Que coûterait un changement de plateforme ? | Argument, pas mesure |

### Protocole

- **Données :** `silver.telemetry_deduplicated` (`meter_id`, `event_timestamp` renommé `ts_utc`, `index_kwh`, `active_power_w` renommé `power_w`) recopiée 5 fois avec un suffixe sur `meter_id`, soit **6 899 040 lignes**. Source identique pour toutes les tables (vue `source_perf`).
- **Organisation :** `CLUSTER BY (meter_id, ts_utc)` partout, pour comparer les formats et non deux rangements.
- **Calcul :** serverless, Databricks Free Edition, le 2026-12-16.
- **Mesure :** `time.perf_counter()` autour de chaque commande, `collect()` pour forcer l'exécution ; 3 essais par lecture et par écriture, **médiane** retenue (le 1er essai paie le cache froid) ; 1 essai pour la création. Les écritures se font par tours (INSERT d'un faux jour, MERGE sur le 5 mars, DELETE du faux jour) : la table revient à son état initial, vérifié (6 899 040 lignes avant et après).
- **Reproduire :** exécuter le notebook en entier (après `06_S3_silver_telemetry`), puis :

```sql
SELECT operation, format, round(percentile(secondes, 0.5), 2) AS mediane_s, count(*) AS essais
FROM workspace.default.mesures GROUP BY operation, format ORDER BY operation, format;
```

### Résultats : temps médians (nombre d'essais entre parenthèses)

| Opération | Delta | Iceberg managé | Delta + UniForm | UniForm / Delta |
|---|---|---|---|---|
| Création (CTAS) | 5,88 s (1) | refusée | 8,83 s (1) | × 1,50 |
| Un compteur | 0,58 s (3) | – | 0,60 s (3) | × 1,03 |
| Une journée | 0,54 s (3) | – | 0,53 s (3) | × 0,98 |
| Toute la table | 0,43 s (3) | – | 0,43 s (3) | × 1,00 |
| INSERT un jour | 1,71 s (3) | – | 1,73 s (3) | × 1,01 |
| MERGE un jour | 2,51 s (3) | – | 2,46 s (3) | × 0,98 |
| DELETE un jour | 1,17 s (3) | – | 1,40 s (3) | × 1,20 |

Organisation physique de la table Delta (`DESCRIBE DETAIL`) : 2 fichiers, 67,3 Mo, `clusteringColumns = [meter_id, ts_utc]` ; 12 versions dans `DESCRIBE HISTORY` après les écritures.

### Résultats : fonctionnalités et évolution

| Constat | Delta | Iceberg managé | Delta + UniForm | Source |
|---|---|---|---|---|
| Création avec `CLUSTER BY` | acceptée | **refusée** (message ci-dessous) | acceptée | `default.constats` |
| Contrainte `CHECK (power_w >= 0)` | acceptée | non testée (table non créée) | – | `default.constats` |
| Deletion vectors, row tracking | oui, par défaut | **non supportés** | non (désactivés, exigé par UniForm) | message d'erreur, propriétés |
| Partition cachée `days()`, `bucket()` | non (pas dans le format) | non sur Databricks | non | documentation Databricks |
| Lecture par un moteur Iceberg externe | non | oui en production, pas sur la Free Edition | oui en production, pas sur la Free Edition | documentation Databricks |
| Écriture par un moteur externe | non | oui | **non** | documentation Databricks |
| Changer le rangement sans réécrire | `ALTER TABLE … CLUSTER BY` | `ALTER TABLE … CLUSTER BY` | `ALTER TABLE … CLUSTER BY` | séance 3 |

Message exact du refus Iceberg : `[MANAGED_ICEBERG_ATTEMPTED_TO_ENABLE_CLUSTERING_WITHOUT_DISABLING_DVS_OR_ROW_TRACKING] … Deletion vectors and row tracking are not supported for Managed Iceberg tables, but are required for row-level concurrency with Liquid tables. To enable Liquid clustering on a Managed Iceberg table with reduced concurrency control, deletion vectors and row tracking must be disabled for this table.`

**Évolution de partition, avec PyIceberg (hors Unity Catalog).** Sur un dixième des compteurs, nous avons partitionné une table par `month(ts_utc)` pour janvier-février, puis par `day(ts_utc)` pour mars-avril : les fichiers de janvier-février n'ont pas été réécrits. Filtrée uniquement sur `ts_utc`, une requête sur le 15 janvier lit **1 fichier et 41 031 lignes**, c'est-à-dire tout janvier. Sur un jour de mars, la même requête ne lit qu'un fichier journalier. Le format Iceberg sait donc faire ce que Delta ne sait pas faire. Mais les tables Iceberg managées de Databricks ne le permettent pas : elles se rangent par liquid clustering, comme Delta.

## Décision

**Nous retenons Delta Lake pour bronze et silver, et Delta + UniForm pour les tables gold destinées à être lues hors de Databricks.** Nous n'adoptons pas Iceberg managé.

1. **Fonctionnalités.** Sur notre plateforme, une table Iceberg managée ne supporte ni les deletion vectors ni le row tracking. Databricks refuse donc de lui appliquer le liquid clustering, sauf avec un « contrôle de concurrence réduit » (message ci-dessus). Or nos pipelines vont passer au `MERGE` incrémental orchestré par Airflow, où des écritures concurrentes sont possibles. Delta offre le clustering, la concurrence au niveau de la ligne, les deletion vectors et les contraintes `CHECK` (acceptée sur `tele_delta`).
2. **Performance.** Sur 6,9 millions de lignes, Delta et Delta + UniForm sont à égalité en lecture, avec des écarts de 0 à 3 %, sous le bruit de mesure. Ils le sont aussi sur l'INSERT et le MERGE (± 2 %). UniForm coûte 20 % sur le DELETE (1,40 s contre 1,17 s) et 50 % sur la création (un seul essai). À notre volume, la performance ne départage pas les options. Elle confirme que UniForm ne pénalise pas les lectures.
3. **Interopérabilité.** Aucun moteur externe n'écrit dans nos tables, et aucun n'est prévu. Le seul besoin crédible est la **lecture** de la couche gold (tableau de bord, partenaire sous Snowflake ou Trino). UniForm la couvre, sans seconde copie des données.
4. **Évolution.** Le partitionnement caché et son évolution existent bien (démontrés avec PyIceberg), mais ils sont indisponibles sur les tables Iceberg managées de Databricks. Sur notre plateforme, toutes les options se rangent par liquid clustering, dont on change les clés sans réécriture. En Delta, le column mapping permet de renommer une colonne.
5. **Exploitation.** L'optimisation prédictive de Unity Catalog compacte et nettoie dans tous les cas. Rester en Delta n'ajoute aucune charge.

## Conséquences

**Ce que ça permet**

- Aucune migration : bronze et silver restent tels quels, les notebooks 00 à 10 et le futur DAG Airflow ne changent pas.
- Les `MERGE` gardent les deletion vectors et la concurrence au niveau de la ligne sur les tables les plus écrites.
- La couche gold reste lisible en Iceberg par Snowflake, Trino ou DuckDB via le catalogue REST d'Unity Catalog, sur Azure Databricks.

**Ce que ça coûte (inconvénients assumés)**

- **Dépendance à Databricks.** Le rangement (liquid clustering, optimisation prédictive) et l'écriture restent dans Databricks. Un moteur externe qui lit le gold profite des statistiques des fichiers, pas de cette optimisation.
- **UniForm ralentit certaines écritures du gold.** Sans deletion vectors, le DELETE est ici 20 % plus lent, et l'écart grandira sur des tables plus grosses. De plus, Databricks génère les métadonnées Iceberg après le commit Delta : un lecteur externe peut voir la table avec un léger retard.
- **Lecture seule côté Iceberg** : un partenaire ne pourra pas écrire dans nos tables gold.
- **Non vérifié de bout en bout** : la Free Edition empêche un moteur externe de lire nos tables. La lecture UniForm par Snowflake ou Trino devra être testée sur Azure Databricks avant la mise en production.

**Risques**

- Le support Iceberg de Databricks évolue vite (version 3 du format, deletion vectors) : le refus constaté le 2026-12-16 peut disparaître.
- Nous n'avons pas mesuré Iceberg managé sans clustering, ni avec deletion vectors et row tracking désactivés : la comparaison de performance ne porte que sur Delta et UniForm.
- Mesures faites sur 6,9 millions de lignes : non extrapolables telles quelles à des milliards de lignes.

**Ce qui nous ferait changer d'avis** (un nouvel ADR remplacerait alors celui-ci)

- Un partenaire ou un outil qui doit **écrire** dans nos tables avec un autre moteur que Databricks.
- Des tables Iceberg managées qui acceptent clustering, deletion vectors et row tracking sur Databricks, avec des performances équivalentes à Delta.
- Une stratégie multi-plateforme (Snowflake ou BigQuery comme moteur principal pour une partie des équipes).
