"""
ETL de Felicidad Mundial — v3: YAGNI + KISS + DRY corregidos

Cambios respecto a v2:
  ✅ DRY: SCHEMA_BY_YEAR centraliza el mapeo de columnas — un solo lugar
           para todos los años; agregar 2020 es una sola línea
  ✅ DRY: _classify_tier() reemplaza la expresión if/elif duplicada
           en transform() Y en load()
  ✅ DRY: validación eliminada de transform() — ya ocurre en extract()
           via _parse_row(); no se repite

Violaciones pendientes: SOLID (SRP, OCP, DIP)
"""

import csv
import json
import os
from datetime import datetime

# DRY: esquema por año en un único diccionario
SCHEMA_BY_YEAR = {
    2015: {
        "country": "Country", "region": "Region",
        "rank": "Happiness Rank", "score": "Happiness Score",
        "gdp": "Economy (GDP per Capita)", "social": "Family",
        "health": "Health (Life Expectancy)", "freedom": "Freedom",
        "generosity": "Generosity", "corruption": "Trust (Government Corruption)",
    },
    2016: {
        "country": "Country", "region": "Region",
        "rank": "Happiness Rank", "score": "Happiness Score",
        "gdp": "Economy (GDP per Capita)", "social": "Family",
        "health": "Health (Life Expectancy)", "freedom": "Freedom",
        "generosity": "Generosity", "corruption": "Trust (Government Corruption)",
    },
    2017: {
        "country": "Country", "region": None,
        "rank": "Happiness.Rank", "score": "Happiness.Score",
        "gdp": "Economy..GDP.per.Capita.", "social": "Family",
        "health": "Health..Life.Expectancy.", "freedom": "Freedom",
        "generosity": "Generosity", "corruption": "Trust..Government.Corruption.",
    },
    2018: {
        "country": "Country or region", "region": None,
        "rank": "Overall rank", "score": "Score",
        "gdp": "GDP per capita", "social": "Social support",
        "health": "Healthy life expectancy", "freedom": "Freedom to make life choices",
        "generosity": "Generosity", "corruption": "Perceptions of corruption",
    },
    2019: {
        "country": "Country or region", "region": None,
        "rank": "Overall rank", "score": "Score",
        "gdp": "GDP per capita", "social": "Social support",
        "health": "Healthy life expectancy", "freedom": "Freedom to make life choices",
        "generosity": "Generosity", "corruption": "Perceptions of corruption",
    },
}


def _to_float(value) -> float:
    try:
        return float(value) if value and str(value).strip() not in ("", "N/A") else 0.0
    except (ValueError, TypeError):
        return 0.0


def _classify_tier(score: float) -> str:
    """DRY: lógica de clasificación en un solo lugar."""
    if score >= 6.0:
        return "Alto"
    if score >= 4.0:
        return "Medio"
    return "Bajo"


class HappinessETL:

    def __init__(self):
        self.data = []
        self.errors = []
        self.input_dir = "dataset"
        self.output_file = "output/output_v3.csv"

    def run(self):
        self.extract()
        self.transform()
        self.load()

    def _parse_row(self, row, year, fields):
        country_val = row.get(fields["country"], "").strip()
        if not country_val:
            return None, f"{year}: País faltante en una fila"

        score_raw = row.get(fields["score"], "").strip()
        if not score_raw:
            return None, f"{year}: Score faltante para '{country_val}'"
        try:
            score = float(score_raw)
        except ValueError:
            return None, f"{year}: Score no numérico para '{country_val}': {score_raw}"
        if score <= 0:
            return None, f"{year}: Score inválido para '{country_val}': {score}"

        rank_raw = row.get(fields["rank"], "").strip()
        if not rank_raw:
            return None, f"{year}: Rank faltante para '{country_val}'"
        try:
            rank = int(float(rank_raw))
        except ValueError:
            return None, f"{year}: Rank no numérico para '{country_val}': {rank_raw}"
        if rank <= 0:
            return None, f"{year}: Rank inválido para '{country_val}': {rank}"

        region_key = fields.get("region")
        region = row.get(region_key, "Unknown").strip() if region_key else "Unknown"

        return {
            "year": year,
            "country": country_val,
            "region": region or "Unknown",
            "rank": rank,
            "happiness_score": score,
            "gdp_per_capita": _to_float(row.get(fields["gdp"])),
            "social_support": _to_float(row.get(fields["social"])),
            "health": _to_float(row.get(fields["health"])),
            "freedom": _to_float(row.get(fields["freedom"])),
            "generosity": _to_float(row.get(fields["generosity"])),
            "corruption": _to_float(row.get(fields["corruption"])),
        }, None

    def extract(self):
        for year, fields in SCHEMA_BY_YEAR.items():
            filepath = os.path.join(self.input_dir, f"{year}.csv")
            with open(filepath, "r", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    record, error = self._parse_row(row, year, fields)
                    if error:
                        self.errors.append(error)
                    else:
                        self.data.append(record)

    def transform(self):
        # DRY: _classify_tier() centralizado — no hay if/elif inline
        for record in self.data:
            record["score_tier"] = _classify_tier(record["happiness_score"])

    def load(self):
        # SRP pendiente: load + reporte todavía mezclados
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

        # DRY: _classify_tier reutilizada para el conteo
        tiers = [_classify_tier(r["happiness_score"]) for r in self.data]
        print(f"[ETL] Alto: {tiers.count('Alto')} | Medio: {tiers.count('Medio')} | Bajo: {tiers.count('Bajo')}")

        top5 = sorted(self.data, key=lambda r: r["happiness_score"], reverse=True)[:5]
        print("[ETL] Top 5 registros por score:")
        for r in top5:
            print(f"  {r['year']} {r['country']}: {r['happiness_score']}")

        report = {
            "timestamp": datetime.now().isoformat(),
            "total_records": len(self.data),
            "total_errors": len(self.errors),
            "avg_happiness_score": round(avg_score, 3),
            "tier_distribution": {
                "Alto": tiers.count("Alto"),
                "Medio": tiers.count("Medio"),
                "Bajo": tiers.count("Bajo"),
            },
        }
        with open("output/report_v3.json", "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print("[ETL] Reporte guardado en output/report_v3.json")


if __name__ == "__main__":
    etl = HappinessETL()
    etl.run()
