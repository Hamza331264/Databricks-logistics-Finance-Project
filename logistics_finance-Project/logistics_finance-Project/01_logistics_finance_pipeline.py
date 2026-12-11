# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Logistics & Finance Intelligence — SBU Industrie lourde
# MAGIC Bronze (75 000 expéditions) → Silver (nettoyé + KPI) → Gold (tables prêtes pour Genie & App)

# COMMAND ----------

# DBTITLE 1,1. Génération des données (Bronze)
import numpy as np
import pandas as pd

np.random.seed(42)
N = 75_000

sites = ["OPAR", "SUVAD", "RODIP"]
suppliers = [f"SUP_{i:02d}" for i in range(1, 31)]
carriers = [f"CAR_{i:02d}" for i in range(1, 13)]
modes = ["Road", "Rail", "Sea"]

# Prix d'achat réaliste par matière (MAD/tonne) : (min, max)
material_price = {
    "Phosphate": (700, 1200), "Sulfur": (1200, 2500), "Ammonia": (3000, 6000),
    "Limestone": (80, 250),   "Fuel": (4000, 6000),   "Acid": (1500, 3000),
    "Reagents": (3000, 6000), "Coal": (1000, 2000),   "Coke": (2000, 3500),
    "Packaging": (2500, 5000),"Spare_Parts": (4000, 6000), "Steel": (4000, 6000),
    "Lubricants": (4000, 6000),"Chemicals": (2000, 5000), "Other": (700, 3000),
}
materials = list(material_price)

dates = pd.to_datetime(np.random.choice(pd.date_range("2024-01-01", "2026-12-09"), N))

df = pd.DataFrame({
    "shipment_id": np.arange(1, N + 1),
    "shipment_date": dates,
    "site": np.random.choice(sites, N, p=[0.40, 0.35, 0.25]),
    "supplier": np.random.choice(suppliers, N),
    "material_category": np.random.choice(materials, N),
    "carrier": np.random.choice(carriers, N),
    "transport_mode": np.random.choice(modes, N, p=[0.65, 0.25, 0.10]),
})

site_distance = {"OPAR": 180, "SUVAD": 280, "RODIP": 220}
df["distance_km"] = np.clip(np.random.normal(df["site"].map(site_distance), 100), 30, 1200).round(1)
df["quantity_tons"] = np.clip(np.random.lognormal(4.0, 0.8, N), 5, 1500).round(2)

# Indice carburant : tendance + saisonnalité + bruit
m, y = df["shipment_date"].dt.month, df["shipment_date"].dt.year
df["fuel_price_index"] = (100 + (y - 2024) * 5 + 8 * np.sin(2 * np.pi * m / 12)
                          + np.random.normal(0, 3, N)).clip(75, 145).round(2)

# Fiabilité fournisseur x transporteur -> retards
sq = {s: np.random.uniform(0.78, 0.99) for s in suppliers}
cq = {c: np.random.uniform(0.80, 0.99) for c in carriers}
reliability = df["supplier"].map(sq) * df["carrier"].map(cq)

p_delay = np.clip(0.05 + 0.30 * (1 - reliability) + df["distance_km"] / 5000, 0.03, 0.35)
has_delay = np.random.binomial(1, p_delay)
df["delivery_delay_days"] = (has_delay * np.random.gamma(2.0, 2.0, N)).round(1)
df["lead_time_days"] = (2 + df["distance_km"] / 180 + np.random.gamma(2, 1.5, N)
                        + df["delivery_delay_days"]).round(1)
# CORRECTION : on_time basé sur has_delay (et non delay<=0, qui comptait les retards arrondis à 0.0 comme retard)
df["on_time_delivery"] = ((has_delay == 0) | (df["delivery_delay_days"] <= 0)).astype(int)

# Coûts logistiques (MAD)
mode_rate = {"Road": 0.85, "Rail": 0.58, "Sea": 0.42}
rate = df["transport_mode"].map(mode_rate)
std_cost = df["quantity_tons"] * (rate * df["distance_km"] + 35) + 2500   # coût standard (indice carburant = 100, sans retard)

df["transport_cost_mad"] = (
    df["quantity_tons"] * (rate * df["distance_km"] * df["fuel_price_index"] / 100 + 35)
    + 2500 + df["delivery_delay_days"] * 180 + np.random.normal(0, 1500, N)
).clip(lower=100).round(2)

lo = df["material_category"].map(lambda k: material_price[k][0])
hi = df["material_category"].map(lambda k: material_price[k][1])
df["purchase_cost_mad"] = (df["quantity_tons"] * np.random.uniform(lo, hi)).round(2)

# CORRECTION : budget = coût standard (hypothèse de planification), indépendant du réel
# -> l'écart budgétaire s'explique par carburant + retards (histoire métier lisible)
df["budget_cost_mad"] = (std_cost * 1.02).round(2)

# Rupture de stock
p_stock = np.clip(0.02 + 0.025 * df["delivery_delay_days"] + 0.08 * (1 - reliability), 0.01, 0.50)
df["stockout_flag"] = np.random.binomial(1, p_stock)

print("Shape:", df.shape, "| Nulls:", df.isnull().sum().sum(), "| Doublons:", df["shipment_id"].duplicated().sum())
print("On-time %:", round(df["on_time_delivery"].mean() * 100, 1))
print("Écart budget % par année:\n",
      (df.groupby(y)["transport_cost_mad"].sum() / df.groupby(y)["budget_cost_mad"].sum() - 1).mul(100).round(1))

# COMMAND ----------

# DBTITLE 1,2. Sauvegarde Delta (Bronze)
catalog = spark.sql("SELECT current_catalog()").first()[0]
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.logistics_finance")
spark.sql(f"USE CATALOG `{catalog}`")

(spark.createDataFrame(df).write.format("delta").mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable(f"`{catalog}`.logistics_finance.shipments"))

print("OK ->", catalog, "| lignes:", spark.table("logistics_finance.shipments").count())

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3. SILVER : nettoyage + indicateurs financiers par expédition
# MAGIC CREATE OR REPLACE TABLE logistics_finance.silver_shipments AS
# MAGIC SELECT
# MAGIC   shipment_id, CAST(shipment_date AS DATE) AS shipment_date,
# MAGIC   DATE_TRUNC('MONTH', shipment_date) AS month_start,
# MAGIC   YEAR(shipment_date) AS shipment_year, MONTH(shipment_date) AS shipment_month,
# MAGIC   site, supplier, material_category, carrier, transport_mode,
# MAGIC   distance_km, quantity_tons, fuel_price_index,
# MAGIC   delivery_delay_days, lead_time_days, on_time_delivery, stockout_flag,
# MAGIC   purchase_cost_mad, transport_cost_mad, budget_cost_mad,
# MAGIC   ROUND(transport_cost_mad - budget_cost_mad, 2) AS cost_variance_mad,
# MAGIC   ROUND(100 * (transport_cost_mad - budget_cost_mad) / budget_cost_mad, 2) AS variance_pct,
# MAGIC   ROUND(transport_cost_mad / quantity_tons, 2) AS cost_per_ton_mad,
# MAGIC   ROUND(delivery_delay_days * 180, 2) AS delay_penalty_mad,
# MAGIC   ROUND(100 * transport_cost_mad / purchase_cost_mad, 2) AS logistics_pct_of_purchase
# MAGIC FROM logistics_finance.shipments
# MAGIC WHERE quantity_tons > 0 AND distance_km > 0 AND transport_cost_mad > 0
# MAGIC   AND budget_cost_mad > 0 AND purchase_cost_mad > 0
# MAGIC   AND lead_time_days >= 0 AND delivery_delay_days >= 0;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Contrôle qualité : lignes Bronze vs Silver (doit être ~75 000)
# MAGIC SELECT (SELECT COUNT(*) FROM logistics_finance.shipments) AS bronze,
# MAGIC        COUNT(*) AS silver, COUNT(DISTINCT shipment_id) AS uniques
# MAGIC FROM logistics_finance.silver_shipments;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4. GOLD 1 : KPI mensuels (mesures ADDITIVES + ratios pré-calculés)
# MAGIC -- CORRECTION : l'ancienne version moyennait des moyennes (faux) -> on stocke des sommes, les ratios se recalculent exactement
# MAGIC CREATE OR REPLACE TABLE logistics_finance.gold_logistics_kpis AS
# MAGIC SELECT
# MAGIC   month_start, shipment_year, shipment_month, site, material_category, transport_mode,
# MAGIC   COUNT(*) AS shipments,
# MAGIC   ROUND(SUM(quantity_tons), 2) AS volume_tons,
# MAGIC   ROUND(SUM(purchase_cost_mad), 2) AS purchase_cost_mad,
# MAGIC   ROUND(SUM(transport_cost_mad), 2) AS transport_cost_mad,
# MAGIC   ROUND(SUM(budget_cost_mad), 2) AS budget_cost_mad,
# MAGIC   ROUND(SUM(transport_cost_mad) - SUM(budget_cost_mad), 2) AS variance_mad,
# MAGIC   ROUND(SUM(delay_penalty_mad), 2) AS delay_penalty_mad,
# MAGIC   SUM(1 - on_time_delivery) AS late_shipments,
# MAGIC   ROUND(SUM(delivery_delay_days), 1) AS total_delay_days,
# MAGIC   SUM(stockout_flag) AS stockout_shipments,
# MAGIC   ROUND(100 * (SUM(transport_cost_mad) - SUM(budget_cost_mad)) / SUM(budget_cost_mad), 2) AS variance_pct,
# MAGIC   ROUND(SUM(transport_cost_mad) / SUM(quantity_tons), 2) AS cost_per_ton_mad,
# MAGIC   ROUND(100 * SUM(on_time_delivery) / COUNT(*), 2) AS on_time_pct,
# MAGIC   ROUND(100 * SUM(stockout_flag) / COUNT(*), 2) AS stockout_rate_pct
# MAGIC FROM logistics_finance.silver_shipments
# MAGIC GROUP BY month_start, shipment_year, shipment_month, site, material_category, transport_mode;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- GOLD 2 : scorecard fournisseurs (par année et site)
# MAGIC CREATE OR REPLACE TABLE logistics_finance.gold_supplier_scorecard AS
# MAGIC SELECT
# MAGIC   shipment_year, site, supplier,
# MAGIC   COUNT(*) AS shipments,
# MAGIC   ROUND(SUM(quantity_tons), 2) AS volume_tons,
# MAGIC   ROUND(SUM(transport_cost_mad), 2) AS transport_cost_mad,
# MAGIC   ROUND(SUM(delay_penalty_mad), 2) AS delay_penalty_mad,
# MAGIC   ROUND(AVG(delivery_delay_days), 2) AS avg_delay_days,
# MAGIC   ROUND(100 * SUM(on_time_delivery) / COUNT(*), 2) AS on_time_pct,
# MAGIC   ROUND(100 * SUM(stockout_flag) / COUNT(*), 2) AS stockout_rate_pct,
# MAGIC   ROUND(SUM(transport_cost_mad) / SUM(quantity_tons), 2) AS cost_per_ton_mad
# MAGIC FROM logistics_finance.silver_shipments
# MAGIC GROUP BY shipment_year, site, supplier;

# COMMAND ----------

# DBTITLE 1,5. Descriptions pour Genie (améliore beaucoup la qualité des réponses)
comments = {
 "gold_logistics_kpis": ("KPI logistiques et financiers mensuels par site, matière et mode de transport. Montants en MAD.", {
   "month_start": "Premier jour du mois", "site": "Site industriel (OPAR, SUVAD, RODIP)",
   "material_category": "Catégorie de matière achetée", "transport_mode": "Road, Rail ou Sea",
   "shipments": "Nombre d'expéditions", "volume_tons": "Tonnage livré",
   "purchase_cost_mad": "Coût d'achat matière (MAD)", "transport_cost_mad": "Coût de transport réel (MAD)",
   "budget_cost_mad": "Budget transport (MAD)", "variance_mad": "Réel - Budget (MAD). Positif = dépassement",
   "delay_penalty_mad": "Coût des retards (MAD)", "late_shipments": "Nombre d'expéditions en retard",
   "total_delay_days": "Somme des jours de retard", "stockout_shipments": "Expéditions ayant causé une rupture de stock",
   "variance_pct": "Écart budget en % (ligne uniquement)", "cost_per_ton_mad": "MAD par tonne (ligne uniquement)",
   "on_time_pct": "% livraisons à l'heure (ligne uniquement)", "stockout_rate_pct": "% ruptures (ligne uniquement)"}),
 "gold_supplier_scorecard": ("Performance annuelle des fournisseurs par site : ponctualité, retards, ruptures, coût/tonne.", {
   "supplier": "Code fournisseur", "on_time_pct": "% livraisons à l'heure",
   "avg_delay_days": "Retard moyen en jours", "stockout_rate_pct": "% ruptures de stock",
   "delay_penalty_mad": "Coût des retards (MAD)", "cost_per_ton_mad": "Coût transport MAD/tonne"}),
}
for t, (tdesc, cols) in comments.items():
    spark.sql(f"COMMENT ON TABLE logistics_finance.{t} IS '{tdesc}'")
    for c, d in cols.items():
        spark.sql(f"ALTER TABLE logistics_finance.{t} ALTER COLUMN {c} COMMENT '{d}'")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 6. Vérification métier : écart budgétaire par site et par année (calcul exact depuis sommes)
# MAGIC SELECT shipment_year, site,
# MAGIC        SUM(shipments) AS shipments,
# MAGIC        ROUND(SUM(transport_cost_mad)/1e6, 2) AS reel_MMAD,
# MAGIC        ROUND(SUM(budget_cost_mad)/1e6, 2) AS budget_MMAD,
# MAGIC        ROUND(100*SUM(variance_mad)/SUM(budget_cost_mad), 2) AS ecart_pct,
# MAGIC        ROUND(100*(1 - SUM(late_shipments)/SUM(shipments)), 2) AS on_time_pct
# MAGIC FROM logistics_finance.gold_logistics_kpis
# MAGIC GROUP BY shipment_year, site ORDER BY shipment_year, site;