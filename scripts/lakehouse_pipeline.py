"""
Pipeline Lakehouse Synthea : Bronze (MinIO) -> Silver (Parquet) -> Iceberg -> Gold -> validation.

Usage (via spark-submit) :
    spark-submit --packages <PACKAGES> lakehouse_pipeline.py <etape>
Etapes : inspect | check | silver | iceberg | gold | validate | all

Config par variables d'environnement (valeurs par defaut entre parentheses) :
    MINIO_ENDPOINT      (http://localhost:63020)  -> dans Docker : http://data-eng-lab-minio:9000 (a verifier)
    MINIO_ACCESS_KEY / MINIO_SECRET_KEY           -> voir infra/.env (ne pas commiter)
    BRONZE_PATH         (s3a://landing/synthea/)
    SILVER_PATH         (s3a://lakehouse/silver/)
    ICEBERG_CATALOG     (lakehouse)
    ICEBERG_CATALOG_TYPE (hadoop)  | rest
    ICEBERG_REST_URI    (http://localhost:8181)   -> si type=rest
    ICEBERG_WAREHOUSE   (s3a://lakehouse/warehouse)
    SILVER_TABLES       (patients,encounters,conditions)
"""
import os
import sys

from pyspark.sql import SparkSession, functions as F


def env(key, default=None):
    return os.environ.get(key, default)


CAT = env("ICEBERG_CATALOG", "lakehouse")
BRONZE = env("BRONZE_PATH", "s3a://landing/synthea/").rstrip("/") + "/"
SILVER = env("SILVER_PATH", "s3a://lakehouse/silver/").rstrip("/") + "/"
TABLES = [t.strip() for t in env("SILVER_TABLES", "patients,encounters,conditions").split(",") if t.strip()]


def build_spark(app="synthea-lakehouse"):
    b = (
        SparkSession.builder.appName(app)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # --- acces MinIO via S3A ---
        .config("spark.hadoop.fs.s3a.endpoint", env("MINIO_ENDPOINT", "http://localhost:63020"))
        .config("spark.hadoop.fs.s3a.access.key", env("MINIO_ACCESS_KEY", ""))
        .config("spark.hadoop.fs.s3a.secret.key", env("MINIO_SECRET_KEY", ""))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # --- catalogue Iceberg ---
        .config(f"spark.sql.catalog.{CAT}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CAT}.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    )
    if env("ICEBERG_CATALOG_TYPE", "hadoop") == "rest":
        b = b.config(f"spark.sql.catalog.{CAT}.type", "rest").config(
            f"spark.sql.catalog.{CAT}.uri", env("ICEBERG_REST_URI", "http://localhost:8181")
        )
    else:
        b = b.config(f"spark.sql.catalog.{CAT}.type", "hadoop")
    b = b.config(f"spark.sql.catalog.{CAT}.warehouse", env("ICEBERG_WAREHOUSE", "s3a://lakehouse/warehouse"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------- utilitaires ----------
def list_csv(spark):
    """Liste recursive des CSV sous BRONZE via l'API Hadoop FS."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(BRONZE)
    fs = path.getFileSystem(hconf)
    it = fs.listFiles(path, True)
    out = []
    while it.hasNext():
        p = it.next().getPath().toString()
        if p.lower().endswith(".csv"):
            out.append(p)
    return sorted(out)


def find_csv(spark, table):
    """Trouve le CSV <table>.csv (insensible a la casse) sous BRONZE."""
    for p in list_csv(spark):
        if p.rsplit("/", 1)[-1].lower() == f"{table.lower()}.csv":
            return p
    return None


def pick(cols, *candidates):
    low = {c.lower(): c for c in cols}
    for c in candidates:
        if c.lower() in low:
            return low[c.lower()]
    return None


# ---------- etapes ----------
def step_inspect(spark):
    files = list_csv(spark)
    print(f"{len(files)} CSV trouves sous {BRONZE}")
    for p in files:
        df = spark.read.option("header", True).csv(p)
        print(f"\n== {p}\n   colonnes: {df.columns}")


def step_check(spark):
    files = list_csv(spark)
    print(f"{len(files)} CSV sous {BRONZE} (attendu : 16)")
    if len(files) < 16:
        print("ATTENTION : moins de 16 CSV (ne bloque pas si les tables utiles existent)")
    missing = [t for t in TABLES if not find_csv(spark, t)]
    if missing:
        raise SystemExit(f"CSV introuvables pour : {missing}. Lance l'etape 'inspect' et ajuste SILVER_TABLES.")
    print("Bronze OK :", TABLES)


def step_silver(spark):
    for t in TABLES:
        src = find_csv(spark, t)
        df = spark.read.option("header", True).option("inferSchema", True).option("multiLine", False).csv(src)
        # noms de colonnes propres
        for c in df.columns:
            df = df.withColumnRenamed(c, c.strip().lower())
        # types dates / timestamps si colonnes presentes
        for c in df.columns:
            if c in ("birthdate", "deathdate"):
                df = df.withColumn(c, F.to_date(F.col(c)))
            elif c in ("start", "stop", "date"):
                df = df.withColumn(c, F.to_timestamp(F.col(c)))
        # dedoublonnage sur id si present
        if "id" in df.columns:
            df = df.dropDuplicates(["id"])
        df = df.dropna(how="all")
        out = f"{SILVER}{t}/"
        df.write.mode("overwrite").parquet(out)
        print(f"[silver] {t}: {df.count()} lignes -> {out}")


def step_iceberg(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.silver")
    for t in TABLES:
        df = spark.read.parquet(f"{SILVER}{t}/")
        df.writeTo(f"{CAT}.silver.{t}").using("iceberg").createOrReplace()
        print(f"[iceberg] {CAT}.silver.{t} cree ({df.count()} lignes)")
    spark.sql(f"SHOW TABLES IN {CAT}.silver").show(truncate=False)


def step_gold(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.gold")
    made = 0

    # 1) patients par genre / etat
    if "patients" in TABLES:
        p = spark.table(f"{CAT}.silver.patients")
        keys = [c for c in (pick(p.columns, "gender"), pick(p.columns, "state")) if c]
        if keys:
            g = p.groupBy(*keys).agg(F.count("*").alias("nb_patients"))
            g.writeTo(f"{CAT}.gold.patients_par_genre_etat").using("iceberg").createOrReplace()
            made += 1
        else:
            print("[gold] patients: pas de colonne gender/state, table ignoree")

    # 2) consultations par annee/mois
    if "encounters" in TABLES:
        e = spark.table(f"{CAT}.silver.encounters")
        dc = pick(e.columns, "start", "date")
        if dc:
            g = (e.withColumn("annee", F.year(dc)).withColumn("mois", F.month(dc))
                  .groupBy("annee", "mois").agg(F.count("*").alias("nb_consultations"))
                  .orderBy("annee", "mois"))
            g.writeTo(f"{CAT}.gold.consultations_par_periode").using("iceberg").createOrReplace()
            made += 1
        else:
            print("[gold] encounters: pas de colonne start/date, table ignoree")

    # 3) repartition des diagnostics
    if "conditions" in TABLES:
        c = spark.table(f"{CAT}.silver.conditions")
        dcol = pick(c.columns, "description", "code")
        if dcol:
            g = c.groupBy(dcol).agg(F.count("*").alias("nb_diagnostics")).orderBy(F.desc("nb_diagnostics"))
            g.writeTo(f"{CAT}.gold.repartition_diagnostics").using("iceberg").createOrReplace()
            made += 1
        else:
            print("[gold] conditions: pas de colonne description/code, table ignoree")

    if made == 0:
        raise SystemExit("Aucune table Gold creee : verifie les colonnes avec l'etape 'inspect'.")
    spark.sql(f"SHOW TABLES IN {CAT}.gold").show(truncate=False)


def step_validate(spark):
    for ns in ("silver", "gold"):
        for row in spark.sql(f"SHOW TABLES IN {CAT}.{ns}").collect():
            name = f"{CAT}.{ns}.{row['tableName']}"
            n = spark.sql(f"SELECT COUNT(*) AS n FROM {name}").first()["n"]
            print(f"[validate] {name}: {n} lignes")
            if n == 0:
                raise SystemExit(f"Table vide : {name}")
    for row in spark.sql(f"SHOW TABLES IN {CAT}.gold").collect():
        name = f"{CAT}.gold.{row['tableName']}"
        print(f"\n--- apercu {name}")
        spark.sql(f"SELECT * FROM {name} LIMIT 10").show(truncate=False)


STEPS = {
    "inspect": step_inspect, "check": step_check, "silver": step_silver,
    "iceberg": step_iceberg, "gold": step_gold, "validate": step_validate,
}

if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    spark = build_spark(f"synthea-{step}")
    try:
        if step == "all":
            for s in ("check", "silver", "iceberg", "gold", "validate"):
                STEPS[s](spark)
        elif step in STEPS:
            STEPS[step](spark)
        else:
            raise SystemExit(f"Etape inconnue: {step}. Choix: {list(STEPS)} ou all")
    finally:
        spark.stop()
