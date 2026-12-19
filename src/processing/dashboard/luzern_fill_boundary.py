import json

from . import luzern_pilot_silver as pilot


def main():
    pilot.LEDGER = pilot.WORK / 'luzern_boundary_s3_ledger.json'
    pilot.PAYLOAD_LIMIT = 99 * 1024**2  # Reserve 1 MiB for listing responses.
    pilot.START, pilot.END = 8 * 3600, 8 * 3600 + 6 * 60
    budget = pilot.PilotBudget()
    budget.get_limit, budget.list_limit = 110, 4
    client = pilot.new_client(budget)
    items, checkpoint = pilot.published_history(client, budget)
    rows = pilot.extract(client, budget, items, 'luzern_boundary_silver')
    report = {'checkpoint': checkpoint, 'scope_date': pilot.DATE, 'scope_hour_utc': pilot.HOUR,
              'parquet_objects': len(items), 's3_budget_used': budget.counts, 'prediction_history_rows': rows}
    (pilot.WORK / 'luzern_boundary_silver_report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()
