"""
ETL de Felicidad Mundial — v4: TODOS LOS PRINCIPIOS CORREGIDOS

Cambios respecto a v3:
  ✅ SRP: cada clase tiene una sola razón para cambiar
          - HappinessReader    → leer filas crudas de un CSV por año
          - HappinessValidator → validar y parsear una fila
          - HappinessTransformer → clasificar score_tier
          - HappinessWriter    → persistir registros normalizados
          - ReportGenerator    → calcular métricas y guardar JSON
          - HappinessETL       → orquestar el pipeline
  ✅ OCP: SCHEMA_BY_YEAR es configuración externa; agregar un nuevo año
          no requiere modificar ninguna clase del pipeline
  ✅ DIP: HappinessETL recibe todas sus dependencias por constructor;
          no instancia nada concreto internamente

Ejecución: python etl_v4_solid.py
"""

import csv
import json
import os
from datetime import datetime
from typing import Optional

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

OUTPUT_FIELDS = [
    "year", "country", "region", "rank", "happiness_score",
    "gdp_per_capita", "social_support", "health",
    "freedom", "generosity", "corruption", "score_tier",
]


def _to_float(value) -> float:
    try:
        return float(value) if value and str(value).strip() not in ("", "N/A") else 0.0
    except (ValueError, TypeError):
        return 0.0


def _classify_tier(score: float) -> str:
    if score >= 6.0:
        return "Alto"
    if score >= 4.0:
        return "Medio"
    return "Bajo"


class HappinessReader:
    """SRP: leer filas crudas de un CSV dado un año y su ruta."""

    def __init__(self, input_dir: str, schema: dict):
        self._input_dir = input_dir
        self._schema = schema

    def read_all(self) -> list[tuple[int, dict]]:
        """Devuelve pares (year, raw_row) para todos los años configurados."""
        rows = []
        for year in self._schema:
            filepath = os.path.join(self._input_dir, f"{year}.csv")
            with open(filepath, "r", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    rows.append((year, row))
        return rows


class HappinessValidator:
    """SRP: validar y normalizar una fila cruda según el esquema del año."""

    def __init__(self, schema: dict):
        self._schema = schema

    def parse(self, year: int, row: dict) -> tuple[Optional[dict], Optional[str]]:
        fields = self._schema[year]

        country = row.get(fields["country"], "").strip()
        if not country:
            return None, f"{year}: País faltante en una fila"

        score_raw = row.get(fields["score"], "").strip()
        if not score_raw:
            return None, f"{year}: Score faltante para '{country}'"
        try:
            score = float(score_raw)
        except ValueError:
            return None, f"{year}: Score no numérico para '{country}': {score_raw}"
        if score <= 0:
            return None, f"{year}: Score inválido para '{country}': {score}"

        rank_raw = row.get(fields["rank"], "").strip()
        if not rank_raw:
            return None, f"{year}: Rank faltante para '{country}'"
        try:
            rank = int(float(rank_raw))
        except ValueError:
            return None, f"{year}: Rank no numérico para '{country}': {rank_raw}"
        if rank <= 0:
            return None, f"{year}: Rank inválido para '{country}': {rank}"

        region_key = fields.get("region")
        region = row.get(region_key, "Unknown").strip() if region_key else "Unknown"

        return {
            "year": year,
            "country": country,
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


class HappinessTransformer:
    """SRP: aplicar reglas de negocio (clasificación de tier) a un registro."""

    def transform(self, record: dict) -> dict:
        record["score_tier"] = _classify_tier(record["happiness_score"])
        return record


class HappinessWriter:
    """SRP: persistir los registros normalizados en un CSV de salida."""

    def __init__(self, filepath: str, fields: list[str]):
        self._filepath = filepath
        self._fields = fields

    def write(self, records: list[dict]) -> None:
        os.makedirs(os.path.dirname(self._filepath), exist_ok=True)
        with open(self._filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=self._fields)
            writer.writeheader()
            for record in records:
                writer.writerow(record)


class ReportGenerator:
    """SRP: calcular métricas del dataset y guardar el reporte JSON."""

    def __init__(self, report_path: str):
        self._report_path = report_path

    def generate(self, records: list[dict], errors: list[str]) -> None:
        avg_score = sum(r["happiness_score"] for r in records) / len(records)
        tiers = [r["score_tier"] for r in records]
        top5 = sorted(records, key=lambda r: r["happiness_score"], reverse=True)[:5]

        print(f"[ETL] Registros cargados: {len(records)}")
        print(f"[ETL] Errores: {len(errors)}")
        print(f"[ETL] Score promedio global: {avg_score:.3f}")
        print(f"[ETL] Alto: {tiers.count('Alto')} | Medio: {tiers.count('Medio')} | Bajo: {tiers.count('Bajo')}")
        print("[ETL] Top 5 registros por score:")
        for r in top5:
            print(f"  {r['year']} {r['country']}: {r['happiness_score']}")

        report = {
            "timestamp": datetime.now().isoformat(),
            "total_records": len(records),
            "total_errors": len(errors),
            "avg_happiness_score": round(avg_score, 3),
            "tier_distribution": {
                "Alto": tiers.count("Alto"),
                "Medio": tiers.count("Medio"),
                "Bajo": tiers.count("Bajo"),
            },
        }
        os.makedirs(os.path.dirname(self._report_path), exist_ok=True)
        with open(self._report_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
        print(f"[ETL] Reporte guardado en {self._report_path}")


class HappinessETL:
    """SRP: orquestar el pipeline.
    DIP: recibe todas las dependencias inyectadas por constructor."""

    def __init__(
        self,
        reader: HappinessReader,
        validator: HappinessValidator,
        transformer: HappinessTransformer,
        writer: HappinessWriter,
        reporter: ReportGenerator,
    ):
        self._reader = reader
        self._validator = validator
        self._transformer = transformer
        self._writer = writer
        self._reporter = reporter

    def run(self) -> None:
        raw_rows = self._reader.read_all()

        valid_records, errors = [], []
        for year, row in raw_rows:
            record, error = self._validator.parse(year, row)
            if error:
                errors.append(error)
            else:
                valid_records.append(record)

        transformed = [self._transformer.transform(r) for r in valid_records]

        self._writer.write(transformed)
        self._reporter.generate(transformed, errors)


if __name__ == "__main__":
    etl = HappinessETL(
        reader=HappinessReader("dataset", SCHEMA_BY_YEAR),
        validator=HappinessValidator(SCHEMA_BY_YEAR),
        transformer=HappinessTransformer(),
        writer=HappinessWriter("output/output_v4.csv", OUTPUT_FIELDS),
        reporter=ReportGenerator("output/report_v4.json"),
    )
    etl.run()
