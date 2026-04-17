"""
ETL de Felicidad Mundial — v2: YAGNI + KISS corregidos

Cambios respecto a v1:
  ✅ KISS: el mapeo de columnas por año se hace en un método _get_raw_fields(year)
           que retorna un dict de nombres — sin anidamiento
  ✅ KISS: la extracción de cada fila usa cláusulas guarda (early continue)
           en lugar de 7 niveles de if anidados
  ✅ KISS: _parse_row() aplana toda la lógica de parseo en pasos lineales

Violaciones pendientes: DRY, SOLID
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
        self.output_file = "output/output_v2.csv"

    def run(self):
        self.extract()
        self.transform()
        self.load()

    def _get_raw_fields(self, year):
        # KISS: mapeo centralizado por año, pero DRY pendiente —
        # la lógica de qué campos existen por año sigue duplicada aquí vs transform
        if year in (2015, 2016):
            return {
                "country": "Country", "region": "Region",
                "rank": "Happiness Rank", "score": "Happiness Score",
                "gdp": "Economy (GDP per Capita)", "social": "Family",
                "health": "Health (Life Expectancy)", "freedom": "Freedom",
                "generosity": "Generosity", "corruption": "Trust (Government Corruption)",
            }
        elif year == 2017:
            return {
                "country": "Country", "region": None,
                "rank": "Happiness.Rank", "score": "Happiness.Score",
                "gdp": "Economy..GDP.per.Capita.", "social": "Family",
                "health": "Health..Life.Expectancy.", "freedom": "Freedom",
                "generosity": "Generosity", "corruption": "Trust..Government.Corruption.",
            }
        elif year in (2018, 2019):
            return {
                "country": "Country or region", "region": None,
                "rank": "Overall rank", "score": "Score",
                "gdp": "GDP per capita", "social": "Social support",
                "health": "Healthy life expectancy", "freedom": "Freedom to make life choices",
                "generosity": "Generosity", "corruption": "Perceptions of corruption",
            }

    @staticmethod
    def _to_float(value) -> float:
        try:
            return float(value) if value and str(value).strip() not in ("", "N/A") else 0.0
        except (ValueError, TypeError):
            return 0.0

    def _parse_row(self, row, year, fields):
        """KISS: extracción plana con cláusulas guarda, sin anidamiento."""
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
            "gdp_per_capita": self._to_float(row.get(fields["gdp"])),
            "social_support": self._to_float(row.get(fields["social"])),
            "health": self._to_float(row.get(fields["health"])),
            "freedom": self._to_float(row.get(fields["freedom"])),
            "generosity": self._to_float(row.get(fields["generosity"])),
            "corruption": self._to_float(row.get(fields["corruption"])),
        }, None

    def extract(self):
        for year in [2015, 2016, 2017, 2018, 2019]:
            fields = self._get_raw_fields(year)
            filepath = os.path.join(self.input_dir, f"{year}.csv")
            with open(filepath, "r", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    record, error = self._parse_row(row, year, fields)
                    if error:
                        self.errors.append(error)
                    else:
                        self.data.append(record)

    def transform(self):
        for record in self.data:
            # DRY pendiente: validación duplicada del extract
            if record["happiness_score"] <= 0:
                self.errors.append(f"Score inválido (transform): {record['country']} {record['year']}")
            if record["rank"] <= 0:
                self.errors.append(f"Rank inválido (transform): {record['country']} {record['year']}")

            # DRY pendiente: clasificación inline repetida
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

        # DRY pendiente: clasificación de tier duplicada aquí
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
        with open("output/report_v2.json", "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print("[ETL] Reporte guardado en output/report_v2.json")


if __name__ == "__main__":
    etl = HappinessETL()
    etl.run()
