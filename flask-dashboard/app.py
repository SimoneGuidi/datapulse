import os
import json
from pathlib import Path
from flask import Flask, render_template, jsonify

app = Flask(__name__)

OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", "/app/data/output"))


def load_json_lines(filepath: Path) -> list:
    # Spark scrive ogni record su una riga separata (JSONL), non come array
    records = []
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/data")
def api_data():
    summary_path = OUTPUT_DIR / "summary.json"
    if not summary_path.exists():
        return jsonify({
            "pipeline_ready": False,
            "message": (
                "Pipeline non ancora eseguita — avvia il processore Spark. "
                "Esegui: docker-compose up spark-processor"
            )
        })

    try:
        revenue_by_category = load_json_lines(OUTPUT_DIR / "revenue_by_category.json")
        revenue_by_month    = load_json_lines(OUTPUT_DIR / "revenue_by_month.json")
        revenue_by_region   = load_json_lines(OUTPUT_DIR / "revenue_by_region.json")
        top_products        = load_json_lines(OUTPUT_DIR / "top_products.json")
        summary_list        = load_json_lines(summary_path)

        summary = summary_list[0] if summary_list else {}

        return jsonify({
            "pipeline_ready":      True,
            "revenue_by_category": revenue_by_category,
            "revenue_by_month":    revenue_by_month,
            "revenue_by_region":   revenue_by_region,
            "top_products":        top_products,
            "summary":             summary,
        })

    except Exception as e:
        return jsonify({
            "pipeline_ready": False,
            "message": f"Errore lettura dati: {str(e)}"
        }), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, debug=False)
