"""
ETL de Felicidad Mundial — v0: TODAS LAS VIOLACIONES

Contexto: Lee los archivos CSV del World Happiness Report (2015-2019),
normaliza los esquemas (cada año tiene columnas distintas), transforma
los datos y genera un reporte consolidado.

Este archivo viola deliberadamente YAGNI, KISS, DRY y SOLID.

Ejecución: python etl_v0_all_violations.py
"""

import csv
import json
import os
import xml.etree.ElementTree as ET
from datetime import datetime


class HappinessETL:

    def __init__(self):
        self.data = []
        self.errors = []
        self.input_dir = "dataset"
        self.output_file = "output/output_v0.csv"

        # YAGNI: Se agregan atributos para funcionalidades que nadie ha solicitado ni son requeridas actualmente.
        # Ejemplos: predicciones de ML, integración con Slack, exportar a PowerPoint, blockchain, streaming en Kafka, modo tiempo real, etc.
        # Esto complica el código y anticipa necesidades que podrían nunca existir.
        self.enable_ml_predictions = False  # ¿Se usará ML para predecir felicidad?
        self.ml_model_type = "xgboost"     # ¿Qué modelo ML usar?
        self.alert_threshold = 0.5         # ¿Alertas automáticas?
        self.slack_webhook_url = None      # ¿Notificaciones a Slack?
        self.powerpoint_template = None    # ¿Exportar reportes a PowerPoint?
        self.blockchain_enabled = False    # ¿Auditoría en blockchain?
        self.kafka_topic = "happiness-stream"  # ¿Streaming de datos en Kafka?
        self.real_time_mode = False        # ¿Modo de procesamiento en tiempo real?


    def run(self):
        self.extract()
        self.transform()
        self.load()

    def extract(self):
        years = [2015, 2016, 2017, 2018, 2019]
        for year in years:
            filepath = os.path.join(self.input_dir, f"{year}.csv")
            with open(filepath, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    # KISS: anidamiento de 7 niveles para extraer columnas
                    # que varían por año
                    if year == 2015:
                        if row.get("Country"):
                            if row.get("Happiness Score"):
                                try:
                                    score = float(row["Happiness Score"])
                                    if score > 0:
                                        if row.get("Happiness Rank"):
                                            try:
                                                rank = int(row["Happiness Rank"])
                                                if rank > 0:
                                                    self.data.append({
                                                        "year": year,
                                                        "country": row["Country"],
                                                        "region": row.get("Region", "Unknown"),
                                                        "rank": rank,
                                                        "happiness_score": score,
                                                        "gdp_per_capita": float(row.get("Economy (GDP per Capita)", 0) or 0),
                                                        "social_support": float(row.get("Family", 0) or 0),
                                                        "health": float(row.get("Health (Life Expectancy)", 0) or 0),
                                                        "freedom": float(row.get("Freedom", 0) or 0),
                                                        "generosity": float(row.get("Generosity", 0) or 0),
                                                        "corruption": float(row.get("Trust (Government Corruption)", 0) or 0),
                                                    })
                                                else:
                                                    self.errors.append(f"{year}: Rank inválido para {row['Country']}")
                                            except ValueError:
                                                self.errors.append(f"{year}: Rank no numérico para {row['Country']}")
                                        else:
                                            self.errors.append(f"{year}: Rank faltante para {row['Country']}")
                                    else:
                                        self.errors.append(f"{year}: Score inválido para {row['Country']}: {score}")
                                except ValueError:
                                    self.errors.append(f"{year}: Score no numérico para {row['Country']}")
                            else:
                                self.errors.append(f"{year}: Score faltante para {row.get('Country', 'desconocido')}")
                        else:
                            self.errors.append(f"{year}: País faltante en una fila")

                    elif year == 2016:
                        # KISS: mismo anidamiento repetido con columnas casi iguales a 2015
                        if row.get("Country"):
                            if row.get("Happiness Score"):
                                try:
                                    score = float(row["Happiness Score"])
                                    if score > 0:
                                        if row.get("Happiness Rank"):
                                            try:
                                                rank = int(row["Happiness Rank"])
                                                if rank > 0:
                                                    self.data.append({
                                                        "year": year,
                                                        "country": row["Country"],
                                                        "region": row.get("Region", "Unknown"),
                                                        "rank": rank,
                                                        "happiness_score": score,
                                                        "gdp_per_capita": float(row.get("Economy (GDP per Capita)", 0) or 0),
                                                        "social_support": float(row.get("Family", 0) or 0),
                                                        "health": float(row.get("Health (Life Expectancy)", 0) or 0),
                                                        "freedom": float(row.get("Freedom", 0) or 0),
                                                        "generosity": float(row.get("Generosity", 0) or 0),
                                                        "corruption": float(row.get("Trust (Government Corruption)", 0) or 0),
                                                    })
                                                else:
                                                    self.errors.append(f"{year}: Rank inválido para {row['Country']}")
                                            except ValueError:
                                                self.errors.append(f"{year}: Rank no numérico para {row['Country']}")
                                        else:
                                            self.errors.append(f"{year}: Rank faltante para {row['Country']}")
                                    else:
                                        self.errors.append(f"{year}: Score inválido para {row['Country']}: {score}")
                                except ValueError:
                                    self.errors.append(f"{year}: Score no numérico para {row['Country']}")
                            else:
                                self.errors.append(f"{year}: Score faltante para {row.get('Country', 'desconocido')}")
                        else:
                            self.errors.append(f"{year}: País faltante en una fila")

                    elif year == 2017:
                        # Columnas con puntos en el nombre
                        if row.get("Country"):
                            if row.get("Happiness.Score"):
                                try:
                                    score = float(row["Happiness.Score"])
                                    if score > 0:
                                        if row.get("Happiness.Rank"):
                                            try:
                                                rank = int(float(row["Happiness.Rank"]))
                                                if rank > 0:
                                                    self.data.append({
                                                        "year": year,
                                                        "country": row["Country"],
                                                        "region": "Unknown",
                                                        "rank": rank,
                                                        "happiness_score": score,
                                                        "gdp_per_capita": float(row.get("Economy..GDP.per.Capita.", 0) or 0),
                                                        "social_support": float(row.get("Family", 0) or 0),
                                                        "health": float(row.get("Health..Life.Expectancy.", 0) or 0),
                                                        "freedom": float(row.get("Freedom", 0) or 0),
                                                        "generosity": float(row.get("Generosity", 0) or 0),
                                                        "corruption": float(row.get("Trust..Government.Corruption.", 0) or 0),
                                                    })
                                                else:
                                                    self.errors.append(f"{year}: Rank inválido para {row['Country']}")
                                            except ValueError:
                                                self.errors.append(f"{year}: Rank no numérico para {row['Country']}")
                                        else:
                                            self.errors.append(f"{year}: Rank faltante para {row['Country']}")
                                    else:
                                        self.errors.append(f"{year}: Score inválido para {row['Country']}: {score}")
                                except ValueError:
                                    self.errors.append(f"{year}: Score no numérico para {row['Country']}")
                            else:
                                self.errors.append(f"{year}: Score faltante para {row.get('Country', 'desconocido')}")
                        else:
                            self.errors.append(f"{year}: País faltante en una fila")

                    elif year == 2018:
                        if row.get("Country or region"):
                            if row.get("Score"):
                                try:
                                    score = float(row["Score"])
                                    if score > 0:
                                        if row.get("Overall rank"):
                                            try:
                                                rank = int(row["Overall rank"])
                                                if rank > 0:
                                                    self.data.append({
                                                        "year": year,
                                                        "country": row["Country or region"],
                                                        "region": "Unknown",
                                                        "rank": rank,
                                                        "happiness_score": score,
                                                        "gdp_per_capita": float(row.get("GDP per capita", 0) or 0),
                                                        "social_support": float(row.get("Social support", 0) or 0),
                                                        "health": float(row.get("Healthy life expectancy", 0) or 0),
                                                        "freedom": float(row.get("Freedom to make life choices", 0) or 0),
                                                        "generosity": float(row.get("Generosity", 0) or 0),
                                                        "corruption": float(row.get("Perceptions of corruption", 0) or 0),
                                                    })
                                                else:
                                                    self.errors.append(f"{year}: Rank inválido para {row['Country or region']}")
                                            except ValueError:
                                                self.errors.append(f"{year}: Rank no numérico para {row['Country or region']}")
                                        else:
                                            self.errors.append(f"{year}: Rank faltante para {row['Country or region']}")
                                    else:
                                        self.errors.append(f"{year}: Score inválido para {row['Country or region']}: {score}")
                                except ValueError:
                                    self.errors.append(f"{year}: Score no numérico para {row['Country or region']}")
                            else:
                                self.errors.append(f"{year}: Score faltante para {row.get('Country or region', 'desconocido')}")
                        else:
                            self.errors.append(f"{year}: País faltante en una fila")

                    elif year == 2019:
                        # DRY: bloque idéntico al de 2018
                        if row.get("Country or region"):
                            if row.get("Score"):
                                try:
                                    score = float(row["Score"])
                                    if score > 0:
                                        if row.get("Overall rank"):
                                            try:
                                                rank = int(row["Overall rank"])
                                                if rank > 0:
                                                    self.data.append({
                                                        "year": year,
                                                        "country": row["Country or region"],
                                                        "region": "Unknown",
                                                        "rank": rank,
                                                        "happiness_score": score,
                                                        "gdp_per_capita": float(row.get("GDP per capita", 0) or 0),
                                                        "social_support": float(row.get("Social support", 0) or 0),
                                                        "health": float(row.get("Healthy life expectancy", 0) or 0),
                                                        "freedom": float(row.get("Freedom to make life choices", 0) or 0),
                                                        "generosity": float(row.get("Generosity", 0) or 0),
                                                        "corruption": float(row.get("Perceptions of corruption", 0) or 0),
                                                    })
                                                else:
                                                    self.errors.append(f"{year}: Rank inválido para {row['Country or region']}")
                                            except ValueError:
                                                self.errors.append(f"{year}: Rank no numérico para {row['Country or region']}")
                                        else:
                                            self.errors.append(f"{year}: Rank faltante para {row['Country or region']}")
                                    else:
                                        self.errors.append(f"{year}: Score inválido para {row['Country or region']}: {score}")
                                except ValueError:
                                    self.errors.append(f"{year}: Score no numérico para {row['Country or region']}")
                            else:
                                self.errors.append(f"{year}: Score faltante para {row.get('Country or region', 'desconocido')}")
                        else:
                            self.errors.append(f"{year}: País faltante en una fila")

    def transform(self):
        for record in self.data:
            # DRY: validación duplicada — ya se hizo en extract
            if record["happiness_score"] <= 0:
                self.errors.append(f"Score inválido (transform): {record['country']} {record['year']}")
            if record["rank"] <= 0:
                self.errors.append(f"Rank inválido (transform): {record['country']} {record['year']}")

            # DRY: clasificación de tier inline — se repite en el reporte también
            if record["happiness_score"] >= 6.0:
                record["score_tier"] = "Alto"
            elif record["happiness_score"] >= 4.0:
                record["score_tier"] = "Medio"
            else:
                record["score_tier"] = "Bajo"

    def load(self):
        # SRP: load + reporte + logging todo mezclado
        os.makedirs("output", exist_ok=True)
        with open(self.output_file, "w", newline="", encoding="utf-8") as f:
            fieldnames = [
                "year", "country", "region", "rank", "happiness_score",
                "gdp_per_capita", "social_support", "health",
                "freedom", "generosity", "corruption", "score_tier",
            ]
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for record in self.data:
                writer.writerow(record)

        print(f"[ETL] Registros cargados: {len(self.data)}")
        print(f"[ETL] Errores: {len(self.errors)}")

        # SRP: lógica de reporte mezclada con la carga
        avg_score = sum(r["happiness_score"] for r in self.data) / len(self.data)
        print(f"[ETL] Score promedio global: {avg_score:.3f}")

        # DRY: clasificación de tier de nuevo inline
        altos = [r for r in self.data if r["happiness_score"] >= 6.0]
        medios = [r for r in self.data if 4.0 <= r["happiness_score"] < 6.0]
        bajos = [r for r in self.data if r["happiness_score"] < 4.0]
        print(f"[ETL] Países Alto: {len(altos)} | Medio: {len(medios)} | Bajo: {len(bajos)}")

        top5 = sorted(self.data, key=lambda r: r["happiness_score"], reverse=True)[:5]
        print("[ETL] Top 5 registros por score:")
        for r in top5:
            print(f"  {r['year']} {r['country']}: {r['happiness_score']}")

        # SRP: escritura de JSON también aquí
        report = {
            "timestamp": datetime.now().isoformat(),
            "total_records": len(self.data),
            "total_errors": len(self.errors),
            "avg_happiness_score": round(avg_score, 3),
            "tier_distribution": {"Alto": len(altos), "Medio": len(medios), "Bajo": len(bajos)},
        }
        with open("output/report_v0.json", "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print("[ETL] Reporte guardado en output/report_v0.json")

    # YAGNI: nadie pidió predicciones ML
    def predict_happiness_trend(self, model_type="xgboost", n_future_years=5,
                                 include_gdp_forecast=True, confidence=0.95):
        pass

    # YAGNI: nadie pidió exportar a PowerPoint
    def export_to_powerpoint(self, template=None, include_charts=True, logo_path=None):
        pass

    # YAGNI: nadie pidió alertas en Slack
    def send_happiness_alert(self, country, old_score, new_score, webhook_url=None):
        pass

    # YAGNI: nadie pidió auditoría blockchain
    def register_audit_on_blockchain(self, chain_id="ethereum", wallet=None):
        pass

    # YAGNI: nadie pidió XML
    def export_to_xml(self):
        root = ET.Element("happiness_data")
        for record in self.data:
            item = ET.SubElement(root, "record")
            for k, v in record.items():
                ET.SubElement(item, k).text = str(v)
        return ET.tostring(root, encoding="unicode")


if __name__ == "__main__":
    etl = HappinessETL()
    etl.run()
