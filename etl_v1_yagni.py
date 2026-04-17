"""
ETL de Felicidad Mundial — v1: YAGNI corregido

Cambios respecto a v0:
  ✅ YAGNI: eliminados predict_happiness_trend(), export_to_powerpoint(),
             send_happiness_alert(), register_audit_on_blockchain(), export_to_xml()
  ✅ YAGNI: eliminados atributos enable_ml_predictions, ml_model_type,
             alert_threshold, slack_webhook_url, powerpoint_template,
             blockchain_enabled, kafka_topic, real_time_mode

Violaciones pendientes: KISS, DRY, SOLID
"""

import csv
import json
import os
from datetime import datetime


class HappinessETL:

    def __init__(self):
        self.data = []
        self.errors = []
        self.input_dir = "dataset"
        self.output_file = "output/output_v1.csv"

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
                    # KISS pendiente: anidamiento de 7 niveles por año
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
                                        self.errors.append(f"{year}: Score inválido: {score}")
                                except ValueError:
                                    self.errors.append(f"{year}: Score no numérico para {row['Country or region']}")
                            else:
                                self.errors.append(f"{year}: Score faltante para {row.get('Country or region', 'desconocido')}")
                        else:
                            self.errors.append(f"{year}: País faltante en una fila")

                    elif year == 2019:
                        # DRY pendiente: bloque idéntico al de 2018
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
                                        self.errors.append(f"{year}: Score inválido: {score}")
                                except ValueError:
                                    self.errors.append(f"{year}: Score no numérico para {row['Country or region']}")
                            else:
                                self.errors.append(f"{year}: Score faltante para {row.get('Country or region', 'desconocido')}")
                        else:
                            self.errors.append(f"{year}: País faltante en una fila")

    def transform(self):
        for record in self.data:
            # DRY pendiente: validación duplicada
            if record["happiness_score"] <= 0:
                self.errors.append(f"Score inválido (transform): {record['country']} {record['year']}")
            if record["rank"] <= 0:
                self.errors.append(f"Rank inválido (transform): {record['country']} {record['year']}")

            # DRY pendiente: clasificación inline
            if record["happiness_score"] >= 6.0:
                record["score_tier"] = "Alto"
            elif record["happiness_score"] >= 4.0:
                record["score_tier"] = "Medio"
            else:
                record["score_tier"] = "Bajo"

    def load(self):
        # SRP pendiente: load + reporte mezclados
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

        avg_score = sum(r["happiness_score"] for r in self.data) / len(self.data)
        print(f"[ETL] Score promedio global: {avg_score:.3f}")

        altos = [r for r in self.data if r["happiness_score"] >= 6.0]
        medios = [r for r in self.data if 4.0 <= r["happiness_score"] < 6.0]
        bajos = [r for r in self.data if r["happiness_score"] < 4.0]
        print(f"[ETL] Alto: {len(altos)} | Medio: {len(medios)} | Bajo: {len(bajos)}")

        top5 = sorted(self.data, key=lambda r: r["happiness_score"], reverse=True)[:5]
        print("[ETL] Top 5 registros por score:")
        for r in top5:
            print(f"  {r['year']} {r['country']}: {r['happiness_score']}")

        report = {
            "timestamp": datetime.now().isoformat(),
            "total_records": len(self.data),
            "total_errors": len(self.errors),
            "avg_happiness_score": round(avg_score, 3),
            "tier_distribution": {"Alto": len(altos), "Medio": len(medios), "Bajo": len(bajos)},
        }
        with open("output/report_v1.json", "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print("[ETL] Reporte guardado en output/report_v1.json")


if __name__ == "__main__":
    etl = HappinessETL()
    etl.run()
