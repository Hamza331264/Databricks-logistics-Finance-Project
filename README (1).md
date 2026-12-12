# Logistics & Finance Intelligence — SBU Industrie lourde

Projet Databricks (Free Edition) de pilotage **coûts logistiques vs budget** et **performance fournisseurs**,
avec reporting, assistant IA **Genie** et **Databricks App**.

## Objectif métier
Permettre à une SBU et à son management de :
- suivre le coût de transport réel contre le budget (écart en MAD et en %) ;
- identifier les sites, matières et modes de transport qui dépassent le budget ;
- mesurer la ponctualité, les ruptures de stock et le coût des retards ;
- repérer les fournisseurs à risque ;
- poser des questions en langage naturel (Genie).

## Architecture
```
shipments (Bronze, 75 000) → silver_shipments → gold_logistics_kpis
                                              → gold_supplier_scorecard
                                                   ├─ Genie Space
                                                   └─ Databricks App (4 onglets)
```

## Contenu
| Fichier | Rôle |
|---|---|
| `01_logistics_finance_pipeline.py` | Notebook : génération des 75 000 expéditions, Bronze → Silver → Gold, descriptions pour Genie |
| `logistics_app/app.py` | Application Streamlit : Synthèse, Coûts & Budget, Service & Fournisseurs, Assistant Genie |
| `logistics_app/app.yaml` | Commande de lancement et variables (warehouse, Genie, catalogue) |
| `logistics_app/requirements.txt` | Dépendances Python |
| `guide_projet.tex` | Guide court (LaTeX, à compiler sur Overleaf) |

## Mise en place (résumé)
1. **Notebook** : importer `01_logistics_finance_pipeline.py` dans le Workspace, connecter au calcul Serverless, *Run all*.
   Résultat : 4 tables dans `workspace.logistics_finance`.
2. **Genie** : créer un Genie Space sur `gold_logistics_kpis` et `gold_supplier_scorecard`, ajouter les instructions (montants en MAD, ratios recalculés à partir des sommes).
3. **App** : créer une app personnalisée, ajouter les ressources `sql-warehouse` (Can use) et `genie-space` (Can run), puis déployer le dossier `logistics_app`.
4. **Droits** : donner au service principal de l'app `USE CATALOG`, `USE SCHEMA` et `SELECT` sur le schéma, et `Can run` sur le Genie Space.

## Points d'attention
- Les données sont **synthétiques** (générées par le notebook) mais calibrées pour un cas réaliste : le budget est un coût standard, l'écart s'explique par le carburant et les retards (-1,4 % en 2024, +2,0 % en 2025, +5,7 % en 2026).
- Les tables Gold stockent des **sommes** : les ratios se recalculent toujours à partir des sommes, jamais en moyennant des moyennes.
- Dans `app.yaml`, `UC_CATALOG` vaut `workspace` (catalogue par défaut de la Free Edition).
